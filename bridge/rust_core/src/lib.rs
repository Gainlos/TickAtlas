//! TickAtlas Native Rust L3 Order Book Engine
//!
//! Same-engine core powering BOTH:
//!   1. High-throughput single-pass A-share historical batch replay (5M+ events/s):
//!      - Flat Arena + intrusive doubly-linked FIFO queues per price level
//!      - Dual-tier checkpoints (L2 full-depth every 256 events, L3 FIFO every 4096 events)
//!      - 1s mergeable time-price pyramid (TW-Avg / Peak+ts / Last / Add-Fill-Cancel)
//!      - 1s AND 100ms Level-1 microstructure primitives + quote-shift filtered >10 far cancels
//!      - Limit-up / limit-down seal-order cancel acceleration tracking
//!   2. Real-time streaming L3 state machine (v0.6 live monitor & alert bus):
//!      - Exact same `L3OrderBook` state transitions & live iceberg/spoof/far-pull/seal-pull detection

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::slice;

const SECOND: i64 = 1_000_000;
const HUNDRED_MS: i64 = 100_000;
const OPEN_AUCTION_END_US: i64 = 600 * SECOND;
const CONTINUOUS_START_US: i64 = 900 * SECOND;
const CLOSE_AUCTION_START_US: i64 = 15120 * SECOND;
const DAY_BUFFER_END_S: usize = 15305;
const N_100MS_BARS: usize = DAY_BUFFER_END_S * 10;

const KIND_ADD: u8 = 0;
const KIND_FILL: u8 = 1;
const KIND_CANCEL: u8 = 2;

const BID: i8 = 1;
const ASK: i8 = -1;
const UNKNOWN_SIDE: i8 = 0;

const ORD_MARKET: u8 = 1;
const ORD_BEST_OWN: u8 = 2;

const PHASE_OPEN_AUCTION: u8 = 0;
const PHASE_PRE_OPEN: u8 = 1;
const PHASE_CONTINUOUS: u8 = 2;
const PHASE_CLOSE_AUCTION: u8 = 3;

const DEPTH: usize = 10;
const L2_STRIDE: usize = 256;
const L3_STRIDE: usize = 4096;
const QUOTE_SHIFT_WINDOW_US: i64 = 50_000;
const QUOTE_SHIFT_TICKS: i32 = 3;
const NONE_SLOT: u32 = u32::MAX;

// Live alert bitflags
const ALERT_ICEBERG: u32 = 1 << 0;
const ALERT_SPOOF: u32 = 1 << 1;
const ALERT_FAR_PULL: u32 = 1 << 2;
const ALERT_SEAL_PULL: u32 = 1 << 3;

#[inline]
fn session_phase(t_us: i64) -> u8 {
    if t_us < OPEN_AUCTION_END_US {
        PHASE_OPEN_AUCTION
    } else if t_us < CONTINUOUS_START_US {
        PHASE_PRE_OPEN
    } else if t_us < CLOSE_AUCTION_START_US {
        PHASE_CONTINUOUS
    } else {
        PHASE_CLOSE_AUCTION
    }
}

#[derive(Clone, Copy)]
struct OrderNode {
    oid: i64,
    side: i8,
    tick: i32,
    rem_qty: i64,
    enter_seq: i32,
    prev: u32,
    next: u32,
    active: bool,
}

#[derive(Clone, Copy, Default)]
struct LevelQueue {
    head: u32,
    tail: u32,
    total_qty: i64,
    count: u32,
}

impl LevelQueue {
    fn new_empty() -> Self {
        Self {
            head: NONE_SLOT,
            tail: NONE_SLOT,
            total_qty: 0,
            count: 0,
        }
    }
}

#[derive(Clone, Copy, Default)]
struct SecCell {
    area: f64,
    dur: i32,
    last_t: i64,
    peak_q: i64,
    peak_t: i64,
    last_q: i64,
    add_q: i64,
    fill_q: i64,
    cancel_q: i64,
}

/// Core L3 Order Book built on a Flat Arena + intrusive doubly-linked FIFO queues.
pub struct L3OrderBook {
    arena: Vec<OrderNode>,
    free_slots: Vec<u32>,
    oid_map: HashMap<i64, u32>,
    bids: BTreeMap<i32, LevelQueue>,
    asks: BTreeMap<i32, LevelQueue>,
    far_adds_bid: VecDeque<(i64, i32, i64)>,
    far_adds_ask: VecDeque<(i64, i32, i64)>,
    limit_up_tick: i32,
    limit_down_tick: i32,
    // Live counters & stats
    pub seq_counter: i32,
    pub open_tick: i32,
    pub close_tick: i32,
    pub high_tick: i32,
    pub low_tick: i32,
    pub total_vol: i64,
    pub buy_vol: i64,
    pub sell_vol: i64,
    pub cvd: i64,
    pub fills: i64,
    pub pv_sum: f64,
    pub far_cancel_ask_recent: VecDeque<(i64, i64)>,
    pub far_cancel_bid_recent: VecDeque<(i64, i64)>,
    pub price_fill_recent: HashMap<i32, (i64, i64)>, // tick -> (last_ts, cum_vol_in_5s)
    pub last_ts_us: i64,
}

impl L3OrderBook {
    pub fn new(limit_up_tick: i32, limit_down_tick: i32) -> Self {
        Self {
            arena: Vec::with_capacity(4096),
            free_slots: Vec::with_capacity(1024),
            oid_map: HashMap::with_capacity(4096),
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            far_adds_bid: VecDeque::with_capacity(64),
            far_adds_ask: VecDeque::with_capacity(64),
            limit_up_tick,
            limit_down_tick,
            seq_counter: 0,
            open_tick: 0,
            close_tick: 0,
            high_tick: 0,
            low_tick: 0,
            total_vol: 0,
            buy_vol: 0,
            sell_vol: 0,
            cvd: 0,
            fills: 0,
            pv_sum: 0.0,
            far_cancel_ask_recent: VecDeque::with_capacity(32),
            far_cancel_bid_recent: VecDeque::with_capacity(32),
            price_fill_recent: HashMap::with_capacity(32),
            last_ts_us: 0,
        }
    }

    #[inline]
    pub fn best_bid(&self) -> (i32, i64) {
        self.bids
            .iter()
            .next_back()
            .map(|(&p, q)| (p, q.total_qty))
            .unwrap_or((0, 0))
    }

    #[inline]
    pub fn best_ask(&self) -> (i32, i64) {
        self.asks
            .iter()
            .next()
            .map(|(&p, q)| (p, q.total_qty))
            .unwrap_or((0, 0))
    }

    #[inline]
    fn level_qty(&self, sd: i8, tk: i32) -> i64 {
        let map = if sd == BID { &self.bids } else { &self.asks };
        map.get(&tk).map(|l| l.total_qty).unwrap_or(0)
    }

    #[inline]
    fn rank_0based(&self, sd: i8, tk: i32) -> usize {
        if sd == BID {
            // Count strictly higher bid prices
            let mut r = 0usize;
            for (&p, _) in self.bids.iter().rev() {
                if p > tk {
                    r += 1;
                    if r >= DEPTH {
                        return r;
                    }
                } else {
                    break;
                }
            }
            r
        } else {
            let mut r = 0usize;
            for (&p, _) in self.asks.iter() {
                if p < tk {
                    r += 1;
                    if r >= DEPTH {
                        return r;
                    }
                } else {
                    break;
                }
            }
            r
        }
    }

    #[inline]
    fn insert_order(&mut self, oid: i64, sd: i8, tk: i32, qty: i64, enter_seq: i32) -> (i64, i64) {
        let map = if sd == BID { &mut self.bids } else { &mut self.asks };
        let lvl = map.entry(tk).or_insert_with(LevelQueue::new_empty);
        let old_q = lvl.total_qty;

        let slot = if let Some(s) = self.free_slots.pop() {
            s
        } else {
            let s = self.arena.len() as u32;
            self.arena.push(OrderNode {
                oid: 0,
                side: 0,
                tick: 0,
                rem_qty: 0,
                enter_seq: 0,
                prev: NONE_SLOT,
                next: NONE_SLOT,
                active: false,
            });
            s
        };

        let old_tail = lvl.tail;
        self.arena[slot as usize] = OrderNode {
            oid,
            side: sd,
            tick: tk,
            rem_qty: qty,
            enter_seq,
            prev: old_tail,
            next: NONE_SLOT,
            active: true,
        };
        if old_tail != NONE_SLOT {
            self.arena[old_tail as usize].next = slot;
        } else {
            lvl.head = slot;
        }
        lvl.tail = slot;
        lvl.total_qty += qty;
        lvl.count += 1;
        let new_q = lvl.total_qty;
        self.oid_map.insert(oid, slot);
        (old_q, new_q)
    }

    /// Reduce an active order by `qty`. Returns Some((side, tick, actual_reduced, rem_after, old_lvl_q, new_lvl_q, over_reduced)).
    #[inline]
    fn reduce_order(&mut self, oid: i64, qty: i64) -> Option<(i8, i32, i64, i64, i64, i64, bool)> {
        let slot = *self.oid_map.get(&oid)?;
        let node = &mut self.arena[slot as usize];
        if !node.active {
            return None;
        }
        let sd = node.side;
        let tk = node.tick;
        let over = qty > node.rem_qty;
        let actual = qty.min(node.rem_qty);
        node.rem_qty -= actual;
        let rem_after = node.rem_qty;
        let prev = node.prev;
        let next = node.next;
        let remove = rem_after <= 0;
        if remove {
            node.active = false;
            self.oid_map.remove(&oid);
            self.free_slots.push(slot);
        }

        let map = if sd == BID { &mut self.bids } else { &mut self.asks };
        let old_q = map.get(&tk).map(|l| l.total_qty).unwrap_or(0);
        let new_q;
        if let Some(lvl) = map.get_mut(&tk) {
            lvl.total_qty = (lvl.total_qty - actual).max(0);
            if remove {
                if prev != NONE_SLOT {
                    self.arena[prev as usize].next = next;
                } else {
                    lvl.head = next;
                }
                if next != NONE_SLOT {
                    self.arena[next as usize].prev = prev;
                } else {
                    lvl.tail = prev;
                }
                lvl.count = lvl.count.saturating_sub(1);
            }
            new_q = lvl.total_qty;
            if new_q <= 0 || lvl.count == 0 {
                map.remove(&tk);
            }
        } else {
            new_q = 0;
        }
        Some((sd, tk, actual, rem_after.max(0), old_q, new_q, over))
    }

    #[inline]
    fn record_far_add(&mut self, sd: i8, tk: i32, t: i64, q: i64) {
        let buf = if sd == BID { &mut self.far_adds_bid } else { &mut self.far_adds_ask };
        let cutoff = t - QUOTE_SHIFT_WINDOW_US;
        while let Some(&(at_t, _, _)) = buf.front() {
            if at_t < cutoff {
                buf.pop_front();
            } else {
                break;
            }
        }
        buf.push_back((t, tk, q));
    }

    #[inline]
    fn filter_quote_shift(&mut self, sd: i8, tk: i32, t: i64, q: i64) -> i64 {
        let buf = if sd == BID { &mut self.far_adds_bid } else { &mut self.far_adds_ask };
        let cutoff = t - QUOTE_SHIFT_WINDOW_US;
        while let Some(&(at_t, _, _)) = buf.front() {
            if at_t < cutoff {
                buf.pop_front();
            } else {
                break;
            }
        }
        let mut rem = q;
        for entry in buf.iter_mut() {
            if entry.2 > 0 && (entry.1 - tk).abs() <= QUOTE_SHIFT_TICKS {
                let used = rem.min(entry.2);
                rem -= used;
                entry.2 -= used;
                if rem == 0 {
                    break;
                }
            }
        }
        rem
    }

    fn sum_top_k(&self, sd: i8, k: usize) -> i64 {
        if sd == BID {
            self.bids.iter().rev().take(k).map(|(_, q)| q.total_qty).sum()
        } else {
            self.asks.iter().take(k).map(|(_, q)| q.total_qty).sum()
        }
    }

    /// Snapshot active L3 orders in FIFO order across all levels.
    fn write_l3_checkpoint(
        &self,
        oids: &mut Vec<i64>,
        sides: &mut Vec<i8>,
        ticks: &mut Vec<i32>,
        qtys: &mut Vec<i64>,
        seqs: &mut Vec<i32>,
    ) {
        for (&tk, lvl) in self.bids.iter() {
            let mut cur = lvl.head;
            while cur != NONE_SLOT {
                let nd = &self.arena[cur as usize];
                if nd.active && nd.rem_qty > 0 {
                    oids.push(nd.oid);
                    sides.push(BID);
                    ticks.push(tk);
                    qtys.push(nd.rem_qty);
                    seqs.push(nd.enter_seq);
                }
                cur = nd.next;
            }
        }
        for (&tk, lvl) in self.asks.iter() {
            let mut cur = lvl.head;
            while cur != NONE_SLOT {
                let nd = &self.arena[cur as usize];
                if nd.active && nd.rem_qty > 0 {
                    oids.push(nd.oid);
                    sides.push(ASK);
                    ticks.push(tk);
                    qtys.push(nd.rem_qty);
                    seqs.push(nd.enter_seq);
                }
                cur = nd.next;
            }
        }
    }
}

/// Heap-owned dynamic results from `ta_replay_batch` (read via FFI accessors then freed).
pub struct BatchResult {
    // Audit counters
    pub open_auction_events: i64,
    pub continuous_events: i64,
    pub close_auction_events: i64,
    pub inferred_aggressor_fills: i64,
    pub missing_aggressor_orders: i64,
    pub unmatched_passive_fills: i64,
    pub unmatched_cancels: i64,
    pub over_reduced_events: i64,
    // Stats
    pub open_tick: i32,
    pub close_tick: i32,
    pub high_tick: i32,
    pub low_tick: i32,
    pub total_vol: i64,
    pub buy_vol: i64,
    pub sell_vol: i64,
    pub cvd: i64,
    pub fills: i64,
    pub max_peak_qty: i64,
    // L2 checkpoints CSR
    pub l2_offsets: Vec<i32>,
    pub l2_data: Vec<i64>,
    // L3 checkpoints CSR
    pub l3_offsets: Vec<i32>,
    pub l3_oids: Vec<i64>,
    pub l3_sides: Vec<i8>,
    pub l3_ticks: Vec<i32>,
    pub l3_qtys: Vec<i64>,
    pub l3_seqs: Vec<i32>,
    // 1s Pyramid CSR
    pub pyr_offsets: Vec<i32>,
    pub pyr_side: Vec<i8>,
    pub pyr_tick: Vec<i32>,
    pub pyr_area: Vec<f64>,
    pub pyr_dur: Vec<i32>,
    pub pyr_peak_q: Vec<i64>,
    pub pyr_peak_t: Vec<i64>,
    pub pyr_last_q: Vec<i64>,
    pub pyr_add_q: Vec<i64>,
    pub pyr_fill_q: Vec<i64>,
    pub pyr_cancel_q: Vec<i64>,
    // Sparse event indexes
    pub big_adds: Vec<i32>,
    pub big_cancels: Vec<i32>,
    pub big_fills: Vec<i32>,
    pub far_cancels: Vec<i32>,
}

#[repr(C)]
pub struct BatchInputs {
    pub n: usize,
    pub big_qty: i64,
    pub limit_up_tick: i32,
    pub limit_down_tick: i32,
    pub r_ts: *const i64,
    pub r_seq: *const i64,
    pub r_kind: *const u8,
    pub r_pid: *const i64,
    pub r_sid: *const i64,
    pub r_side: *const i8,
    pub r_tick: *const i32,
    pub r_qty: *const i64,
    pub r_ot: *const u8,
}

#[repr(C)]
pub struct BatchEventOutputs {
    pub kind: *mut u8,
    pub side: *mut i8,
    pub aggressor: *mut i8,
    pub tick: *mut i32,
    pub qty: *mut i64,
    pub buy_id: *mut i64,
    pub sell_id: *mut i64,
    pub order_id: *mut i64,
    pub order_left: *mut i64,
    pub level_qty: *mut i64,
    pub opp_tick: *mut i32,
    pub opp_level_qty: *mut i64,
    pub phase: *mut u8,
    pub is_far_cancel: *mut u8,
    pub traded_cum: *mut i64,
    pub cvd_cum: *mut i64,
    pub vwap_pv_cum: *mut f64,
    pub mid_tick: *mut f64,
    pub best_bid_tick: *mut i32,
    pub best_ask_tick: *mut i32,
    pub twap_area: *mut f64,
    pub twap_covered: *mut f64,
}

#[repr(C)]
pub struct Prim1sOutputs {
    pub has_trade: *mut u8,
    pub m4_open: *mut f64,
    pub m4_high: *mut f64,
    pub m4_low: *mut f64,
    pub m4_close: *mut f64,
    pub mid: *mut f64,
    pub micro_price: *mut f64,
    pub spread: *mut f64,
    pub vwap: *mut f64,
    pub twap: *mut f64,
    pub bid1_px: *mut f64,
    pub ask1_px: *mut f64,
    pub bid1_qty: *mut f64,
    pub ask1_qty: *mut f64,
    pub bid5_qty: *mut f64,
    pub ask5_qty: *mut f64,
    pub bid10_qty: *mut f64,
    pub ask10_qty: *mut f64,
    pub buy_vol: *mut f64,
    pub sell_vol: *mut f64,
    pub auction_vol: *mut f64,
    pub total_vol: *mut f64,
    pub cvd: *mut f64,
    pub add_bid_vol: *mut f64,
    pub add_ask_vol: *mut f64,
    pub cancel_bid_vol: *mut f64,
    pub cancel_ask_vol: *mut f64,
    pub cancel_vol: *mut f64,
    pub ofi_1: *mut f64,
    pub ofi_5: *mut f64,
    pub depth_imb_1: *mut f64,
    pub depth_imb_5: *mut f64,
    pub depth_imb_10: *mut f64,
    pub absorb_ratio: *mut f64,
    pub far_cancel_ask: *mut f64,
    pub far_cancel_bid: *mut f64,
    pub seal_cancel_bid: *mut f64,
    pub seal_cancel_ask: *mut f64,
    pub event_count: *mut i32,
    pub event_end_idx: *mut i32,
}

#[repr(C)]
pub struct Prim100msOutputs {
    pub mid: *mut f64,
    pub micro_price: *mut f64,
    pub spread: *mut f64,
    pub bid1_px: *mut f64,
    pub ask1_px: *mut f64,
    pub bid1_qty: *mut f64,
    pub ask1_qty: *mut f64,
    pub bid5_qty: *mut f64,
    pub ask5_qty: *mut f64,
    pub buy_vol: *mut f64,
    pub sell_vol: *mut f64,
    pub total_vol: *mut f64,
    pub cvd: *mut f64,
    pub cancel_bid_vol: *mut f64,
    pub cancel_ask_vol: *mut f64,
    pub cancel_vol: *mut f64,
    pub ofi_1: *mut f64,
    pub depth_imb_5: *mut f64,
    pub far_cancel_ask: *mut f64,
    pub far_cancel_bid: *mut f64,
    pub seal_cancel_bid: *mut f64,
    pub seal_cancel_ask: *mut f64,
    pub event_end_idx: *mut i32,
}

#[no_mangle]
pub unsafe extern "C" fn ta_replay_batch(
    inp: *const BatchInputs,
    ev: *const BatchEventOutputs,
    p1: *const Prim1sOutputs,
    p100: *const Prim100msOutputs,
) -> *mut BatchResult {
    let inp = &*inp;
    let ev = &*ev;
    let p1 = &*p1;
    let p100 = &*p100;
    let n = inp.n;

    let r_ts = slice::from_raw_parts(inp.r_ts, n);
    let r_kind = slice::from_raw_parts(inp.r_kind, n);
    let r_pid = slice::from_raw_parts(inp.r_pid, n);
    let r_sid = slice::from_raw_parts(inp.r_sid, n);
    let r_side = slice::from_raw_parts(inp.r_side, n);
    let r_tick = slice::from_raw_parts(inp.r_tick, n);
    let r_qty = slice::from_raw_parts(inp.r_qty, n);
    let r_ot = slice::from_raw_parts(inp.r_ot, n);

    let o_kind = slice::from_raw_parts_mut(ev.kind, n);
    let o_side = slice::from_raw_parts_mut(ev.side, n);
    let o_agg = slice::from_raw_parts_mut(ev.aggressor, n);
    let o_tick = slice::from_raw_parts_mut(ev.tick, n);
    let o_qty = slice::from_raw_parts_mut(ev.qty, n);
    let o_buy_id = slice::from_raw_parts_mut(ev.buy_id, n);
    let o_sell_id = slice::from_raw_parts_mut(ev.sell_id, n);
    let o_oid = slice::from_raw_parts_mut(ev.order_id, n);
    let o_left = slice::from_raw_parts_mut(ev.order_left, n);
    let o_lvl_q = slice::from_raw_parts_mut(ev.level_qty, n);
    let o_opp_tk = slice::from_raw_parts_mut(ev.opp_tick, n);
    let o_opp_q = slice::from_raw_parts_mut(ev.opp_level_qty, n);
    let o_phase = slice::from_raw_parts_mut(ev.phase, n);
    let o_far = slice::from_raw_parts_mut(ev.is_far_cancel, n);
    let o_trd = slice::from_raw_parts_mut(ev.traded_cum, n + 1);
    let o_cvd = slice::from_raw_parts_mut(ev.cvd_cum, n + 1);
    let o_pv = slice::from_raw_parts_mut(ev.vwap_pv_cum, n + 1);
    let o_mid = slice::from_raw_parts_mut(ev.mid_tick, n);
    let o_b1 = slice::from_raw_parts_mut(ev.best_bid_tick, n);
    let o_a1 = slice::from_raw_parts_mut(ev.best_ask_tick, n);
    let o_twa = slice::from_raw_parts_mut(ev.twap_area, n);
    let o_twc = slice::from_raw_parts_mut(ev.twap_covered, n);

    let ns = DAY_BUFFER_END_S;
    let p_ht = slice::from_raw_parts_mut(p1.has_trade, ns);
    let p_m4o = slice::from_raw_parts_mut(p1.m4_open, ns);
    let p_m4h = slice::from_raw_parts_mut(p1.m4_high, ns);
    let p_m4l = slice::from_raw_parts_mut(p1.m4_low, ns);
    let p_m4c = slice::from_raw_parts_mut(p1.m4_close, ns);
    let p_mid = slice::from_raw_parts_mut(p1.mid, ns);
    let p_micro = slice::from_raw_parts_mut(p1.micro_price, ns);
    let p_spread = slice::from_raw_parts_mut(p1.spread, ns);
    let p_vwap = slice::from_raw_parts_mut(p1.vwap, ns);
    let p_twap = slice::from_raw_parts_mut(p1.twap, ns);
    let p_b1p = slice::from_raw_parts_mut(p1.bid1_px, ns);
    let p_a1p = slice::from_raw_parts_mut(p1.ask1_px, ns);
    let p_b1q = slice::from_raw_parts_mut(p1.bid1_qty, ns);
    let p_a1q = slice::from_raw_parts_mut(p1.ask1_qty, ns);
    let p_b5q = slice::from_raw_parts_mut(p1.bid5_qty, ns);
    let p_a5q = slice::from_raw_parts_mut(p1.ask5_qty, ns);
    let p_b10q = slice::from_raw_parts_mut(p1.bid10_qty, ns);
    let p_a10q = slice::from_raw_parts_mut(p1.ask10_qty, ns);
    let p_bv = slice::from_raw_parts_mut(p1.buy_vol, ns);
    let p_sv = slice::from_raw_parts_mut(p1.sell_vol, ns);
    let p_av = slice::from_raw_parts_mut(p1.auction_vol, ns);
    let p_tv = slice::from_raw_parts_mut(p1.total_vol, ns);
    let p_cvd = slice::from_raw_parts_mut(p1.cvd, ns);
    let p_ab = slice::from_raw_parts_mut(p1.add_bid_vol, ns);
    let p_aa = slice::from_raw_parts_mut(p1.add_ask_vol, ns);
    let p_cb = slice::from_raw_parts_mut(p1.cancel_bid_vol, ns);
    let p_ca = slice::from_raw_parts_mut(p1.cancel_ask_vol, ns);
    let p_ct = slice::from_raw_parts_mut(p1.cancel_vol, ns);
    let p_ofi1 = slice::from_raw_parts_mut(p1.ofi_1, ns);
    let p_ofi5 = slice::from_raw_parts_mut(p1.ofi_5, ns);
    let p_i1 = slice::from_raw_parts_mut(p1.depth_imb_1, ns);
    let p_i5 = slice::from_raw_parts_mut(p1.depth_imb_5, ns);
    let p_i10 = slice::from_raw_parts_mut(p1.depth_imb_10, ns);
    let p_abs = slice::from_raw_parts_mut(p1.absorb_ratio, ns);
    let p_fa = slice::from_raw_parts_mut(p1.far_cancel_ask, ns);
    let p_fb = slice::from_raw_parts_mut(p1.far_cancel_bid, ns);
    let p_sb = slice::from_raw_parts_mut(p1.seal_cancel_bid, ns);
    let p_sa = slice::from_raw_parts_mut(p1.seal_cancel_ask, ns);
    let p_ec = slice::from_raw_parts_mut(p1.event_count, ns);
    let p_ee = slice::from_raw_parts_mut(p1.event_end_idx, ns);

    let n100 = N_100MS_BARS;
    let q_mid = slice::from_raw_parts_mut(p100.mid, n100);
    let q_micro = slice::from_raw_parts_mut(p100.micro_price, n100);
    let q_sp = slice::from_raw_parts_mut(p100.spread, n100);
    let q_b1p = slice::from_raw_parts_mut(p100.bid1_px, n100);
    let q_a1p = slice::from_raw_parts_mut(p100.ask1_px, n100);
    let q_b1q = slice::from_raw_parts_mut(p100.bid1_qty, n100);
    let q_a1q = slice::from_raw_parts_mut(p100.ask1_qty, n100);
    let q_b5q = slice::from_raw_parts_mut(p100.bid5_qty, n100);
    let q_a5q = slice::from_raw_parts_mut(p100.ask5_qty, n100);
    let q_bv = slice::from_raw_parts_mut(p100.buy_vol, n100);
    let q_sv = slice::from_raw_parts_mut(p100.sell_vol, n100);
    let q_tv = slice::from_raw_parts_mut(p100.total_vol, n100);
    let q_cvd = slice::from_raw_parts_mut(p100.cvd, n100);
    let q_cb = slice::from_raw_parts_mut(p100.cancel_bid_vol, n100);
    let q_ca = slice::from_raw_parts_mut(p100.cancel_ask_vol, n100);
    let q_ct = slice::from_raw_parts_mut(p100.cancel_vol, n100);
    let q_ofi1 = slice::from_raw_parts_mut(p100.ofi_1, n100);
    let q_i5 = slice::from_raw_parts_mut(p100.depth_imb_5, n100);
    let q_fa = slice::from_raw_parts_mut(p100.far_cancel_ask, n100);
    let q_fb = slice::from_raw_parts_mut(p100.far_cancel_bid, n100);
    let q_sb = slice::from_raw_parts_mut(p100.seal_cancel_bid, n100);
    let q_sa = slice::from_raw_parts_mut(p100.seal_cancel_ask, n100);
    let q_ee = slice::from_raw_parts_mut(p100.event_end_idx, n100);

    let mut book = L3OrderBook::new(inp.limit_up_tick, inp.limit_down_tick);
    let mut res = Box::new(BatchResult {
        open_auction_events: 0,
        continuous_events: 0,
        close_auction_events: 0,
        inferred_aggressor_fills: 0,
        missing_aggressor_orders: 0,
        unmatched_passive_fills: 0,
        unmatched_cancels: 0,
        over_reduced_events: 0,
        open_tick: 0,
        close_tick: 0,
        high_tick: 0,
        low_tick: 0,
        total_vol: 0,
        buy_vol: 0,
        sell_vol: 0,
        cvd: 0,
        fills: 0,
        max_peak_qty: 10_000,
        l2_offsets: vec![0],
        l2_data: Vec::with_capacity((n / L2_STRIDE + 2) * 80),
        l3_offsets: vec![0],
        l3_oids: Vec::with_capacity((n / L3_STRIDE + 2) * 256),
        l3_sides: Vec::with_capacity((n / L3_STRIDE + 2) * 256),
        l3_ticks: Vec::with_capacity((n / L3_STRIDE + 2) * 256),
        l3_qtys: Vec::with_capacity((n / L3_STRIDE + 2) * 256),
        l3_seqs: Vec::with_capacity((n / L3_STRIDE + 2) * 256),
        pyr_offsets: vec![0; ns + 1],
        pyr_side: Vec::with_capacity(ns * 24),
        pyr_tick: Vec::with_capacity(ns * 24),
        pyr_area: Vec::with_capacity(ns * 24),
        pyr_dur: Vec::with_capacity(ns * 24),
        pyr_peak_q: Vec::with_capacity(ns * 24),
        pyr_peak_t: Vec::with_capacity(ns * 24),
        pyr_last_q: Vec::with_capacity(ns * 24),
        pyr_add_q: Vec::with_capacity(ns * 24),
        pyr_fill_q: Vec::with_capacity(ns * 24),
        pyr_cancel_q: Vec::with_capacity(ns * 24),
        big_adds: Vec::new(),
        big_cancels: Vec::new(),
        big_fills: Vec::new(),
        far_cancels: Vec::new(),
    });

    let mut cur_sec: usize = 0;
    let mut cur_100: usize = 0;
    let mut sec_cells: HashMap<(i8, i32), SecCell> = HashMap::with_capacity(64);
    let mut last_close_px: f64 = 0.0;

    let mut prev_b1_p_s: i32 = 0;
    let mut prev_b1_q_s: i64 = 0;
    let mut prev_a1_p_s: i32 = 0;
    let mut prev_a1_q_s: i64 = 0;
    let mut prev_b5_q_s: i64 = 0;
    let mut prev_a5_q_s: i64 = 0;

    let mut prev_b1_p_100: i32 = 0;
    let mut prev_b1_q_100: i64 = 0;
    let mut prev_a1_p_100: i32 = 0;
    let mut prev_a1_q_100: i64 = 0;

    let touch_cell = |cells: &mut HashMap<(i8, i32), SecCell>,
                      c_sec: usize,
                      sd: i8,
                      tk: i32,
                      t: i64,
                      old_q: i64,
                      new_q: i64,
                      kd: u8,
                      dq: i64| {
        let sec_start = (c_sec as i64) * SECOND;
        let cell = cells.entry((sd, tk)).or_insert_with(|| {
            let dt = (t - sec_start).max(0);
            SecCell {
                area: if old_q > 0 { (old_q as f64) * (dt as f64) } else { 0.0 },
                dur: if old_q > 0 { dt as i32 } else { 0 },
                last_t: t,
                peak_q: old_q,
                peak_t: sec_start,
                last_q: new_q,
                add_q: 0,
                fill_q: 0,
                cancel_q: 0,
            }
        });
        let dt = (t - cell.last_t).max(0);
        if dt > 0 && cell.last_q > 0 {
            cell.area += (cell.last_q as f64) * (dt as f64);
            cell.dur += dt as i32;
        }
        cell.last_t = t;
        cell.last_q = new_q;
        if new_q > cell.peak_q {
            cell.peak_q = new_q;
            cell.peak_t = t;
        }
        if kd == KIND_ADD {
            cell.add_q += dq;
        } else if kd == KIND_FILL {
            cell.fill_q += dq;
        } else if kd == KIND_CANCEL {
            cell.cancel_q += dq;
        }
    };

    macro_rules! flush_100ms {
        ($stop_100:expr, $ev_idx:expr) => {
            while cur_100 < $stop_100 {
                let (b1p, b1q) = book.best_bid();
                let (a1p, a1q) = book.best_ask();
                let b5q = book.sum_top_k(BID, 5);
                let a5q = book.sum_top_k(ASK, 5);
                q_b1p[cur_100] = (b1p as f64) / 100.0;
                q_a1p[cur_100] = (a1p as f64) / 100.0;
                q_b1q[cur_100] = b1q as f64;
                q_a1q[cur_100] = a1q as f64;
                q_b5q[cur_100] = b5q as f64;
                q_a5q[cur_100] = a5q as f64;
                if b1p > 0 && a1p > 0 {
                    let m = ((b1p + a1p) as f64) / 200.0;
                    q_mid[cur_100] = m;
                    q_sp[cur_100] = ((a1p - b1p) as f64) / 100.0;
                    let t1 = b1q + a1q;
                    q_micro[cur_100] = if t1 > 0 {
                        (((b1p as f64) * (a1q as f64) + (a1p as f64) * (b1q as f64)) / (t1 as f64)) / 100.0
                    } else {
                        m
                    };
                } else if b1p > 0 {
                    q_mid[cur_100] = (b1p as f64) / 100.0;
                    q_micro[cur_100] = q_mid[cur_100];
                } else if a1p > 0 {
                    q_mid[cur_100] = (a1p as f64) / 100.0;
                    q_micro[cur_100] = q_mid[cur_100];
                }
                let mut ofi1 = 0.0f64;
                if prev_b1_p_100 > 0 && b1p > 0 {
                    if b1p > prev_b1_p_100 {
                        ofi1 += b1q as f64;
                    } else if b1p == prev_b1_p_100 {
                        ofi1 += (b1q - prev_b1_q_100) as f64;
                    } else {
                        ofi1 -= prev_b1_q_100 as f64;
                    }
                }
                if prev_a1_p_100 > 0 && a1p > 0 {
                    if a1p < prev_a1_p_100 {
                        ofi1 -= a1q as f64;
                    } else if a1p == prev_a1_p_100 {
                        ofi1 -= (a1q - prev_a1_q_100) as f64;
                    } else {
                        ofi1 += prev_a1_q_100 as f64;
                    }
                }
                q_ofi1[cur_100] = ofi1;
                prev_b1_p_100 = b1p;
                prev_b1_q_100 = b1q;
                prev_a1_p_100 = a1p;
                prev_a1_q_100 = a1q;
                q_i5[cur_100] = if b5q + a5q > 0 {
                    ((b5q - a5q) as f64) / ((b5q + a5q) as f64)
                } else {
                    0.0
                };
                q_cvd[cur_100] = book.cvd as f64;
                q_ee[cur_100] = $ev_idx as i32;
                cur_100 += 1;
            }
        };
    }

    macro_rules! flush_1s {
        ($stop_sec:expr, $ev_idx:expr) => {
            while cur_sec < $stop_sec {
                let sec_start = (cur_sec as i64) * SECOND;
                let sec_end = ((cur_sec + 1) as i64) * SECOND;
                for (&tk, lvl) in book.bids.iter().rev().take(25) {
                    sec_cells.entry((BID, tk)).or_insert(SecCell {
                        area: (lvl.total_qty as f64) * (SECOND as f64),
                        dur: SECOND as i32,
                        last_t: sec_end,
                        peak_q: lvl.total_qty,
                        peak_t: sec_start,
                        last_q: lvl.total_qty,
                        add_q: 0,
                        fill_q: 0,
                        cancel_q: 0,
                    });
                }
                for (&tk, lvl) in book.asks.iter().take(25) {
                    sec_cells.entry((ASK, tk)).or_insert(SecCell {
                        area: (lvl.total_qty as f64) * (SECOND as f64),
                        dur: SECOND as i32,
                        last_t: sec_end,
                        peak_q: lvl.total_qty,
                        peak_t: sec_start,
                        last_q: lvl.total_qty,
                        add_q: 0,
                        fill_q: 0,
                        cancel_q: 0,
                    });
                }
                for ((sd, tk), mut c) in sec_cells.drain() {
                    let dt = (sec_end - c.last_t).max(0);
                    if dt > 0 && c.last_q > 0 {
                        c.area += (c.last_q as f64) * (dt as f64);
                        c.dur += dt as i32;
                    }
                    if c.peak_q > res.max_peak_qty {
                        res.max_peak_qty = c.peak_q;
                    }
                    res.pyr_side.push(sd);
                    res.pyr_tick.push(tk);
                    res.pyr_area.push(c.area);
                    res.pyr_dur.push(c.dur);
                    res.pyr_peak_q.push(c.peak_q);
                    res.pyr_peak_t.push(c.peak_t);
                    res.pyr_last_q.push(c.last_q);
                    res.pyr_add_q.push(c.add_q);
                    res.pyr_fill_q.push(c.fill_q);
                    res.pyr_cancel_q.push(c.cancel_q);
                }
                res.pyr_offsets[cur_sec + 1] = res.pyr_tick.len() as i32;

                let (b1p, b1q) = book.best_bid();
                let (a1p, a1q) = book.best_ask();
                let b5q = book.sum_top_k(BID, 5);
                let a5q = book.sum_top_k(ASK, 5);
                let b10q = book.sum_top_k(BID, 10);
                let a10q = book.sum_top_k(ASK, 10);

                p_b1p[cur_sec] = (b1p as f64) / 100.0;
                p_a1p[cur_sec] = (a1p as f64) / 100.0;
                p_b1q[cur_sec] = b1q as f64;
                p_a1q[cur_sec] = a1q as f64;
                p_b5q[cur_sec] = b5q as f64;
                p_a5q[cur_sec] = a5q as f64;
                p_b10q[cur_sec] = b10q as f64;
                p_a10q[cur_sec] = a10q as f64;

                if b1p > 0 && a1p > 0 {
                    let m = ((b1p + a1p) as f64) / 200.0;
                    p_mid[cur_sec] = m;
                    p_spread[cur_sec] = ((a1p - b1p) as f64) / 100.0;
                    let t1 = b1q + a1q;
                    p_micro[cur_sec] = if t1 > 0 {
                        (((b1p as f64) * (a1q as f64) + (a1p as f64) * (b1q as f64)) / (t1 as f64)) / 100.0
                    } else {
                        m
                    };
                } else if b1p > 0 {
                    p_mid[cur_sec] = (b1p as f64) / 100.0;
                    p_micro[cur_sec] = p_mid[cur_sec];
                } else if a1p > 0 {
                    p_mid[cur_sec] = (a1p as f64) / 100.0;
                    p_micro[cur_sec] = p_mid[cur_sec];
                }

                if p_ht[cur_sec] == 0 {
                    let ref_px = if last_close_px > 0.0 { last_close_px } else { p_mid[cur_sec] };
                    p_m4o[cur_sec] = ref_px;
                    p_m4h[cur_sec] = ref_px;
                    p_m4l[cur_sec] = ref_px;
                    p_m4c[cur_sec] = ref_px;
                }

                let mut ofi1 = 0.0f64;
                if prev_b1_p_s > 0 && b1p > 0 {
                    if b1p > prev_b1_p_s {
                        ofi1 += b1q as f64;
                    } else if b1p == prev_b1_p_s {
                        ofi1 += (b1q - prev_b1_q_s) as f64;
                    } else {
                        ofi1 -= prev_b1_q_s as f64;
                    }
                }
                if prev_a1_p_s > 0 && a1p > 0 {
                    if a1p < prev_a1_p_s {
                        ofi1 -= a1q as f64;
                    } else if a1p == prev_a1_p_s {
                        ofi1 -= (a1q - prev_a1_q_s) as f64;
                    } else {
                        ofi1 += prev_a1_q_s as f64;
                    }
                }
                p_ofi1[cur_sec] = ofi1;
                p_ofi5[cur_sec] = ((b5q - prev_b5_q_s) - (a5q - prev_a5_q_s)) as f64;
                prev_b1_p_s = b1p;
                prev_b1_q_s = b1q;
                prev_a1_p_s = a1p;
                prev_a1_q_s = a1q;
                prev_b5_q_s = b5q;
                prev_a5_q_s = a5q;

                p_i1[cur_sec] = if b1q + a1q > 0 { ((b1q - a1q) as f64) / ((b1q + a1q) as f64) } else { 0.0 };
                p_i5[cur_sec] = if b5q + a5q > 0 { ((b5q - a5q) as f64) / ((b5q + a5q) as f64) } else { 0.0 };
                p_i10[cur_sec] = if b10q + a10q > 0 { ((b10q - a10q) as f64) / ((b10q + a10q) as f64) } else { 0.0 };
                p_cvd[cur_sec] = book.cvd as f64;
                p_vwap[cur_sec] = if book.total_vol > 0 {
                    (book.pv_sum / (book.total_vol as f64)) / 100.0
                } else {
                    p_mid[cur_sec]
                };

                if $ev_idx > 0 {
                    let lm = o_mid[$ev_idx - 1];
                    let dt = if lm > 0.0 { (sec_end - r_ts[$ev_idx - 1]) as f64 } else { 0.0 };
                    let cov = o_twc[$ev_idx - 1] + dt;
                    p_twap[cur_sec] = if cov > 0.0 {
                        ((o_twa[$ev_idx - 1] + lm * dt) / cov) / 100.0
                    } else {
                        p_mid[cur_sec]
                    };
                } else {
                    p_twap[cur_sec] = p_mid[cur_sec];
                }

                let buy_abs = if p_bv[cur_sec] > 0.0 { p_bv[cur_sec] / ((a1q as f64) + 1.0) } else { 0.0 };
                let sell_abs = if p_sv[cur_sec] > 0.0 { p_sv[cur_sec] / ((b1q as f64) + 1.0) } else { 0.0 };
                p_abs[cur_sec] = buy_abs - sell_abs;
                p_ee[cur_sec] = $ev_idx as i32;
                cur_sec += 1;
            }
        };
    }

    for i in 0..n {
        let t = r_ts[i];
        let kd = r_kind[i];
        let pid = r_pid[i];
        let sid = r_sid[i];
        let sd = r_side[i];
        let mut tk = r_tick[i];
        let q = r_qty[i];
        let ot = r_ot[i];

        let b100 = ((t.max(0) / HUNDRED_MS) as usize).min(n100 - 1);
        if b100 > cur_100 {
            flush_100ms!(b100, i);
        }
        let sec = ((t.max(0) / SECOND) as usize).min(ns - 1);
        if sec > cur_sec {
            flush_1s!(sec, i);
        }

        // L2 full-depth checkpoint before event i
        if i % L2_STRIDE == 0 {
            for (&p, lvl) in book.bids.iter() {
                res.l2_data.push(p as i64);
                res.l2_data.push(lvl.total_qty);
            }
            for (&p, lvl) in book.asks.iter() {
                res.l2_data.push(-(p as i64));
                res.l2_data.push(lvl.total_qty);
            }
            res.l2_offsets.push(res.l2_data.len() as i32);
        }

        // Sparse L3 FIFO checkpoint before event i
        if i % L3_STRIDE == 0 {
            book.write_l3_checkpoint(
                &mut res.l3_oids,
                &mut res.l3_sides,
                &mut res.l3_ticks,
                &mut res.l3_qtys,
                &mut res.l3_seqs,
            );
            res.l3_offsets.push(res.l3_oids.len() as i32);
        }

        let ph = session_phase(t);
        match ph {
            PHASE_OPEN_AUCTION | PHASE_PRE_OPEN => res.open_auction_events += 1,
            PHASE_CONTINUOUS => res.continuous_events += 1,
            _ => res.close_auction_events += 1,
        }

        let mut ev_side = sd;
        let mut ev_agg = UNKNOWN_SIDE;
        let mut ev_oid = pid;
        let mut ev_bid_id = 0i64;
        let mut ev_ask_id = 0i64;
        let mut ev_left = 0i64;
        let mut ev_lvl_q = -1i64;
        let mut ev_opp_tk = 0i32;
        let mut ev_opp_q = -1i64;
        let mut far_flag = 0u8;

        if kd == KIND_ADD {
            if ot == ORD_BEST_OWN && tk <= 0 {
                tk = if sd == BID { book.best_bid().0 } else { book.best_ask().0 };
            }
            if ot == ORD_MARKET || tk <= 0 || sd == UNKNOWN_SIDE {
                ev_bid_id = if sd == BID { pid } else { 0 };
                ev_ask_id = if sd == ASK { pid } else { 0 };
            } else {
                let (old_q, new_q) = book.insert_order(pid, sd, tk, q, i as i32);
                touch_cell(&mut sec_cells, cur_sec, sd, tk, t, old_q, new_q, KIND_ADD, q);
                if book.rank_0based(sd, tk) >= DEPTH {
                    book.record_far_add(sd, tk, t, q);
                }
                ev_oid = pid;
                ev_bid_id = if sd == BID { pid } else { 0 };
                ev_ask_id = if sd == ASK { pid } else { 0 };
                ev_left = q;
                ev_lvl_q = new_q;
                if sd == BID {
                    p_ab[cur_sec] += q as f64;
                } else {
                    p_aa[cur_sec] += q as f64;
                }
                if q >= inp.big_qty {
                    res.big_adds.push(i as i32);
                }
            }
        } else if kd == KIND_CANCEL {
            let pre_info = book.oid_map.get(&pid).map(|&sl| {
                let nd = &book.arena[sl as usize];
                (nd.side, nd.tick, book.rank_0based(nd.side, nd.tick))
            });
            if let Some((e_sd, e_tk, rank0)) = pre_info {
                if let Some((_, _, actual_q, rem_after, old_q, new_q, over)) = book.reduce_order(pid, q) {
                    if over {
                        res.over_reduced_events += 1;
                    }
                    ev_side = e_sd;
                    tk = e_tk;
                    touch_cell(&mut sec_cells, cur_sec, e_sd, e_tk, t, old_q, new_q, KIND_CANCEL, actual_q);
                    ev_oid = pid;
                    ev_bid_id = if e_sd == BID { pid } else { 0 };
                    ev_ask_id = if e_sd == ASK { pid } else { 0 };
                    ev_left = rem_after;
                    ev_lvl_q = new_q;
                    let aq_f = actual_q as f64;
                    if e_sd == BID {
                        p_cb[cur_sec] += aq_f;
                        q_cb[cur_100] += aq_f;
                        if book.limit_up_tick > 0 && e_tk == book.limit_up_tick {
                            p_sb[cur_sec] += aq_f;
                            q_sb[cur_100] += aq_f;
                        }
                    } else {
                        p_ca[cur_sec] += aq_f;
                        q_ca[cur_100] += aq_f;
                        if book.limit_down_tick > 0 && e_tk == book.limit_down_tick {
                            p_sa[cur_sec] += aq_f;
                            q_sa[cur_100] += aq_f;
                        }
                    }
                    p_ct[cur_sec] += aq_f;
                    q_ct[cur_100] += aq_f;
                    if actual_q >= inp.big_qty {
                        res.big_cancels.push(i as i32);
                    }
                    if rank0 >= DEPTH {
                        let net_far = book.filter_quote_shift(e_sd, e_tk, t, actual_q);
                        if net_far > 0 {
                            far_flag = 1;
                            res.far_cancels.push(i as i32);
                            if e_sd == ASK {
                                p_fa[cur_sec] += net_far as f64;
                                q_fa[cur_100] += net_far as f64;
                            } else {
                                p_fb[cur_sec] += net_far as f64;
                                q_fb[cur_100] += net_far as f64;
                            }
                        }
                    }
                }
            } else {
                res.unmatched_cancels += 1;
            }
        } else {
            // KIND_FILL
            ev_bid_id = pid;
            ev_ask_id = sid;
            if ph != PHASE_CONTINUOUS {
                ev_agg = UNKNOWN_SIDE;
            } else if sd == BID || sd == ASK {
                ev_agg = sd;
            } else if pid > 0 && sid > 0 {
                ev_agg = if pid > sid { BID } else { ASK };
                res.inferred_aggressor_fills += 1;
            } else {
                ev_agg = UNKNOWN_SIDE;
            }

            let (passive_oid, agg_oid) = if ev_agg == BID {
                ev_side = ASK;
                (sid, pid)
            } else if ev_agg == ASK {
                ev_side = BID;
                (pid, sid)
            } else if book.oid_map.contains_key(&pid) {
                ev_side = BID;
                (pid, sid)
            } else {
                ev_side = ASK;
                (sid, pid)
            };

            let mut passive_reduced = false;
            for oid_k in [pid, sid] {
                if oid_k <= 0 {
                    continue;
                }
                if let Some((e_sd, e_tk, actual_q, rem_after, old_q, new_q, over)) = book.reduce_order(oid_k, q) {
                    if over {
                        res.over_reduced_events += 1;
                    }
                    touch_cell(&mut sec_cells, cur_sec, e_sd, e_tk, t, old_q, new_q, KIND_FILL, actual_q);
                    if oid_k == passive_oid || !passive_reduced {
                        if passive_reduced {
                            ev_opp_tk = if ev_side != e_sd { tk } else { 0 };
                            ev_opp_q = ev_lvl_q;
                        }
                        ev_oid = oid_k;
                        ev_side = e_sd;
                        ev_left = rem_after;
                        ev_lvl_q = new_q;
                        passive_reduced = true;
                    } else {
                        ev_opp_tk = e_tk;
                        ev_opp_q = new_q;
                    }
                } else if oid_k == agg_oid && ev_agg != UNKNOWN_SIDE {
                    res.missing_aggressor_orders += 1;
                } else if oid_k == passive_oid {
                    res.unmatched_passive_fills += 1;
                }
            }
            if !passive_reduced {
                ev_oid = if passive_oid > 0 { passive_oid } else { pid.max(sid) };
            }

            if tk > 0 {
                let px_y = (tk as f64) / 100.0;
                if book.open_tick == 0 {
                    book.open_tick = tk;
                    // Auto-infer +/-10% limits if caller passed 0
                    if book.limit_up_tick == 0 {
                        book.limit_up_tick = ((tk as f64) * 1.10).round() as i32;
                        book.limit_down_tick = ((tk as f64) * 0.90).round() as i32;
                    }
                }
                book.close_tick = tk;
                if tk > book.high_tick {
                    book.high_tick = tk;
                }
                if book.low_tick == 0 || tk < book.low_tick {
                    book.low_tick = tk;
                }
                book.total_vol += q;
                book.fills += 1;
                book.pv_sum += (tk as f64) * (q as f64);
                last_close_px = px_y;

                if p_ht[cur_sec] == 0 {
                    p_ht[cur_sec] = 1;
                    p_m4o[cur_sec] = px_y;
                    p_m4h[cur_sec] = px_y;
                    p_m4l[cur_sec] = px_y;
                    p_m4c[cur_sec] = px_y;
                } else {
                    if px_y > p_m4h[cur_sec] {
                        p_m4h[cur_sec] = px_y;
                    }
                    if px_y < p_m4l[cur_sec] {
                        p_m4l[cur_sec] = px_y;
                    }
                    p_m4c[cur_sec] = px_y;
                }

                p_tv[cur_sec] += q as f64;
                q_tv[cur_100] += q as f64;
                if ev_agg == BID {
                    book.buy_vol += q;
                    book.cvd += q;
                    p_bv[cur_sec] += q as f64;
                    q_bv[cur_100] += q as f64;
                } else if ev_agg == ASK {
                    book.sell_vol += q;
                    book.cvd -= q;
                    p_sv[cur_sec] += q as f64;
                    q_sv[cur_100] += q as f64;
                } else {
                    p_av[cur_sec] += q as f64;
                }

                if q >= (inp.big_qty / 5).max(1000) {
                    res.big_fills.push(i as i32);
                }
            }
        }

        o_kind[i] = kd;
        o_side[i] = ev_side;
        o_agg[i] = ev_agg;
        o_tick[i] = tk;
        o_qty[i] = q;
        o_buy_id[i] = ev_bid_id;
        o_sell_id[i] = ev_ask_id;
        o_oid[i] = ev_oid;
        o_left[i] = ev_left;
        o_lvl_q[i] = ev_lvl_q;
        o_opp_tk[i] = ev_opp_tk;
        o_opp_q[i] = ev_opp_q;
        o_phase[i] = ph;
        o_far[i] = far_flag;

        o_trd[i + 1] = book.total_vol;
        o_cvd[i + 1] = book.cvd;
        o_pv[i + 1] = book.pv_sum;

        let b1 = book.best_bid().0;
        let a1 = book.best_ask().0;
        o_b1[i] = b1;
        o_a1[i] = a1;
        o_mid[i] = if b1 > 0 && a1 > 0 && a1 > b1 {
            ((b1 + a1) as f64) * 0.5
        } else {
            0.0
        };
        if i > 0 {
            let pm = o_mid[i - 1];
            let dt = if pm > 0.0 { (t - r_ts[i - 1]) as f64 } else { 0.0 };
            o_twa[i] = o_twa[i - 1] + dt * pm;
            o_twc[i] = o_twc[i - 1] + dt;
        }
        p_ec[cur_sec] += 1;
    }

    flush_100ms!(n100, n);
    flush_1s!(ns, n);

    res.open_tick = book.open_tick;
    res.close_tick = book.close_tick;
    res.high_tick = book.high_tick;
    res.low_tick = book.low_tick;
    res.total_vol = book.total_vol;
    res.buy_vol = book.buy_vol;
    res.sell_vol = book.sell_vol;
    res.cvd = book.cvd;
    res.fills = book.fills;

    Box::into_raw(res)
}

#[repr(C)]
pub struct BatchMetaOut {
    pub open_auction_events: i64,
    pub continuous_events: i64,
    pub close_auction_events: i64,
    pub inferred_aggressor_fills: i64,
    pub missing_aggressor_orders: i64,
    pub unmatched_passive_fills: i64,
    pub unmatched_cancels: i64,
    pub over_reduced_events: i64,
    pub open_tick: i32,
    pub close_tick: i32,
    pub high_tick: i32,
    pub low_tick: i32,
    pub total_vol: i64,
    pub buy_vol: i64,
    pub sell_vol: i64,
    pub cvd: i64,
    pub fills: i64,
    pub max_peak_qty: i64,
    pub l2_offsets_len: usize,
    pub l2_data_len: usize,
    pub l3_offsets_len: usize,
    pub l3_data_len: usize,
    pub pyr_offsets_len: usize,
    pub pyr_data_len: usize,
    pub big_adds_len: usize,
    pub big_cancels_len: usize,
    pub big_fills_len: usize,
    pub far_cancels_len: usize,
}

#[no_mangle]
pub unsafe extern "C" fn ta_batch_meta(ptr: *const BatchResult, out: *mut BatchMetaOut) {
    let r = &*ptr;
    *out = BatchMetaOut {
        open_auction_events: r.open_auction_events,
        continuous_events: r.continuous_events,
        close_auction_events: r.close_auction_events,
        inferred_aggressor_fills: r.inferred_aggressor_fills,
        missing_aggressor_orders: r.missing_aggressor_orders,
        unmatched_passive_fills: r.unmatched_passive_fills,
        unmatched_cancels: r.unmatched_cancels,
        over_reduced_events: r.over_reduced_events,
        open_tick: r.open_tick,
        close_tick: r.close_tick,
        high_tick: r.high_tick,
        low_tick: r.low_tick,
        total_vol: r.total_vol,
        buy_vol: r.buy_vol,
        sell_vol: r.sell_vol,
        cvd: r.cvd,
        fills: r.fills,
        max_peak_qty: r.max_peak_qty,
        l2_offsets_len: r.l2_offsets.len(),
        l2_data_len: r.l2_data.len(),
        l3_offsets_len: r.l3_offsets.len(),
        l3_data_len: r.l3_oids.len(),
        pyr_offsets_len: r.pyr_offsets.len(),
        pyr_data_len: r.pyr_tick.len(),
        big_adds_len: r.big_adds.len(),
        big_cancels_len: r.big_cancels.len(),
        big_fills_len: r.big_fills.len(),
        far_cancels_len: r.far_cancels.len(),
    };
}

#[no_mangle]
pub unsafe extern "C" fn ta_batch_copy_arrays(
    ptr: *const BatchResult,
    l2_offsets: *mut i32,
    l2_data: *mut i64,
    l3_offsets: *mut i32,
    l3_oids: *mut i64,
    l3_sides: *mut i8,
    l3_ticks: *mut i32,
    l3_qtys: *mut i64,
    l3_seqs: *mut i32,
    pyr_offsets: *mut i32,
    pyr_side: *mut i8,
    pyr_tick: *mut i32,
    pyr_area: *mut f64,
    pyr_dur: *mut i32,
    pyr_peak_q: *mut i64,
    pyr_peak_t: *mut i64,
    pyr_last_q: *mut i64,
    pyr_add_q: *mut i64,
    pyr_fill_q: *mut i64,
    pyr_cancel_q: *mut i64,
    big_adds: *mut i32,
    big_cancels: *mut i32,
    big_fills: *mut i32,
    far_cancels: *mut i32,
) {
    let r = &*ptr;
    std::ptr::copy_nonoverlapping(r.l2_offsets.as_ptr(), l2_offsets, r.l2_offsets.len());
    if !r.l2_data.is_empty() {
        std::ptr::copy_nonoverlapping(r.l2_data.as_ptr(), l2_data, r.l2_data.len());
    }
    std::ptr::copy_nonoverlapping(r.l3_offsets.as_ptr(), l3_offsets, r.l3_offsets.len());
    if !r.l3_oids.is_empty() {
        std::ptr::copy_nonoverlapping(r.l3_oids.as_ptr(), l3_oids, r.l3_oids.len());
        std::ptr::copy_nonoverlapping(r.l3_sides.as_ptr(), l3_sides, r.l3_sides.len());
        std::ptr::copy_nonoverlapping(r.l3_ticks.as_ptr(), l3_ticks, r.l3_ticks.len());
        std::ptr::copy_nonoverlapping(r.l3_qtys.as_ptr(), l3_qtys, r.l3_qtys.len());
        std::ptr::copy_nonoverlapping(r.l3_seqs.as_ptr(), l3_seqs, r.l3_seqs.len());
    }
    std::ptr::copy_nonoverlapping(r.pyr_offsets.as_ptr(), pyr_offsets, r.pyr_offsets.len());
    if !r.pyr_tick.is_empty() {
        std::ptr::copy_nonoverlapping(r.pyr_side.as_ptr(), pyr_side, r.pyr_side.len());
        std::ptr::copy_nonoverlapping(r.pyr_tick.as_ptr(), pyr_tick, r.pyr_tick.len());
        std::ptr::copy_nonoverlapping(r.pyr_area.as_ptr(), pyr_area, r.pyr_area.len());
        std::ptr::copy_nonoverlapping(r.pyr_dur.as_ptr(), pyr_dur, r.pyr_dur.len());
        std::ptr::copy_nonoverlapping(r.pyr_peak_q.as_ptr(), pyr_peak_q, r.pyr_peak_q.len());
        std::ptr::copy_nonoverlapping(r.pyr_peak_t.as_ptr(), pyr_peak_t, r.pyr_peak_t.len());
        std::ptr::copy_nonoverlapping(r.pyr_last_q.as_ptr(), pyr_last_q, r.pyr_last_q.len());
        std::ptr::copy_nonoverlapping(r.pyr_add_q.as_ptr(), pyr_add_q, r.pyr_add_q.len());
        std::ptr::copy_nonoverlapping(r.pyr_fill_q.as_ptr(), pyr_fill_q, r.pyr_fill_q.len());
        std::ptr::copy_nonoverlapping(r.pyr_cancel_q.as_ptr(), pyr_cancel_q, r.pyr_cancel_q.len());
    }
    if !r.big_adds.is_empty() {
        std::ptr::copy_nonoverlapping(r.big_adds.as_ptr(), big_adds, r.big_adds.len());
    }
    if !r.big_cancels.is_empty() {
        std::ptr::copy_nonoverlapping(r.big_cancels.as_ptr(), big_cancels, r.big_cancels.len());
    }
    if !r.big_fills.is_empty() {
        std::ptr::copy_nonoverlapping(r.big_fills.as_ptr(), big_fills, r.big_fills.len());
    }
    if !r.far_cancels.is_empty() {
        std::ptr::copy_nonoverlapping(r.far_cancels.as_ptr(), far_cancels, r.far_cancels.len());
    }
}

#[no_mangle]
pub unsafe extern "C" fn ta_batch_free(ptr: *mut BatchResult) {
    if !ptr.is_null() {
        drop(Box::from_raw(ptr));
    }
}

// =========================================================================
// Same-Engine Live Streaming FFI (v0.6 Real-Time Multi-Symbol & Alert Bus)
// =========================================================================

#[no_mangle]
pub extern "C" fn ta_live_new(limit_up_tick: i32, limit_down_tick: i32) -> *mut L3OrderBook {
    Box::into_raw(Box::new(L3OrderBook::new(limit_up_tick, limit_down_tick)))
}

#[no_mangle]
pub unsafe extern "C" fn ta_live_free(ptr: *mut L3OrderBook) {
    if !ptr.is_null() {
        drop(Box::from_raw(ptr));
    }
}

/// Apply one live tick event to the same Rust L3OrderBook; returns alert bitflags.
#[no_mangle]
pub unsafe extern "C" fn ta_live_apply(
    ptr: *mut L3OrderBook,
    ts_us: i64,
    raw_kind: u8,
    pid: i64,
    sid: i64,
    side: i8,
    mut tick: i32,
    qty: i64,
    ord_type: u8,
) -> u32 {
    let book = &mut *ptr;
    let mut alerts: u32 = 0;
    let seq_i = book.seq_counter;
    book.seq_counter += 1;
    book.last_ts_us = ts_us;

    if raw_kind == KIND_ADD {
        if ord_type == ORD_BEST_OWN && tick <= 0 {
            tick = if side == BID { book.best_bid().0 } else { book.best_ask().0 };
        }
        if ord_type != ORD_MARKET && tick > 0 && side != UNKNOWN_SIDE {
            book.insert_order(pid, side, tick, qty, seq_i);
            if book.rank_0based(side, tick) >= DEPTH {
                book.record_far_add(side, tick, ts_us, qty);
            }
        }
    } else if raw_kind == KIND_CANCEL {
        let pre = book.oid_map.get(&pid).map(|&sl| {
            let nd = &book.arena[sl as usize];
            (nd.side, nd.tick, book.rank_0based(nd.side, nd.tick))
        });
        if let Some((e_sd, e_tk, rank0)) = pre {
            if let Some((_, _, actual_q, _, _, _, _)) = book.reduce_order(pid, qty) {
                if actual_q >= 8_000 {
                    alerts |= ALERT_SPOOF;
                }
                if (e_sd == BID && book.limit_up_tick > 0 && e_tk == book.limit_up_tick && actual_q >= 2_000)
                    || (e_sd == ASK && book.limit_down_tick > 0 && e_tk == book.limit_down_tick && actual_q >= 2_000)
                {
                    alerts |= ALERT_SEAL_PULL;
                }
                if rank0 >= DEPTH {
                    let net_far = book.filter_quote_shift(e_sd, e_tk, ts_us, actual_q);
                    if net_far > 0 {
                        let win_cut = ts_us - 5 * SECOND;
                        let q_rec = if e_sd == ASK {
                            &mut book.far_cancel_ask_recent
                        } else {
                            &mut book.far_cancel_bid_recent
                        };
                        q_rec.push_back((ts_us, net_far));
                        while let Some(&(at, _)) = q_rec.front() {
                            if at < win_cut {
                                q_rec.pop_front();
                            } else {
                                break;
                            }
                        }
                        let ask_sum: i64 = book.far_cancel_ask_recent.iter().map(|x| x.1).sum();
                        let bid_sum: i64 = book.far_cancel_bid_recent.iter().map(|x| x.1).sum();
                        if ask_sum >= 4_000 && bid_sum >= 4_000 {
                            alerts |= ALERT_FAR_PULL;
                        }
                    }
                }
            }
        }
    } else if raw_kind == KIND_FILL {
        let ph = session_phase(ts_us);
        let agg = if ph != PHASE_CONTINUOUS {
            UNKNOWN_SIDE
        } else if side == BID || side == ASK {
            side
        } else if pid > 0 && sid > 0 {
            if pid > sid { BID } else { ASK }
        } else {
            UNKNOWN_SIDE
        };

        for oid_k in [pid, sid] {
            if oid_k > 0 {
                let _ = book.reduce_order(oid_k, qty);
            }
        }
        if tick > 0 {
            if book.open_tick == 0 {
                book.open_tick = tick;
                if book.limit_up_tick == 0 {
                    book.limit_up_tick = ((tick as f64) * 1.10).round() as i32;
                    book.limit_down_tick = ((tick as f64) * 0.90).round() as i32;
                }
            }
            book.close_tick = tick;
            book.high_tick = book.high_tick.max(tick);
            book.low_tick = if book.low_tick == 0 { tick } else { book.low_tick.min(tick) };
            book.total_vol += qty;
            book.fills += 1;
            book.pv_sum += (tick as f64) * (qty as f64);
            if agg == BID {
                book.buy_vol += qty;
                book.cvd += qty;
            } else if agg == ASK {
                book.sell_vol += qty;
                book.cvd -= qty;
            }

            // Detect live iceberg absorption: >= 500 lots traded at this tick within 5s while visible resting <= 220
            let vis = if agg == BID {
                book.level_qty(ASK, tick)
            } else {
                book.level_qty(BID, tick)
            };
            let entry = book.price_fill_recent.entry(tick).or_insert((ts_us, 0));
            if ts_us - entry.0 > 5 * SECOND {
                *entry = (ts_us, qty);
            } else {
                entry.0 = ts_us;
                entry.1 += qty;
            }
            if entry.1 >= 550 && vis > 0 && vis <= 220 {
                alerts |= ALERT_ICEBERG;
                entry.1 = 0; // cooldown until next burst
            }
        }
    }
    alerts
}

#[repr(C)]
pub struct LiveSnapshotOut {
    pub ts_us: i64,
    pub open_tick: i32,
    pub close_tick: i32,
    pub best_bid_tick: i32,
    pub best_ask_tick: i32,
    pub spread_ticks: i32,
    pub total_vol: i64,
    pub cvd: i64,
    pub events: i32,
    pub far_ask_5s: i64,
    pub far_bid_5s: i64,
    pub bid_ticks: [i32; 5],
    pub bid_qtys: [i64; 5],
    pub bid_orders: [u32; 5],
    pub ask_ticks: [i32; 5],
    pub ask_qtys: [i64; 5],
    pub ask_orders: [u32; 5],
}

#[no_mangle]
pub unsafe extern "C" fn ta_live_snapshot(ptr: *const L3OrderBook, out: *mut LiveSnapshotOut) {
    let book = &*ptr;
    let (b1p, _) = book.best_bid();
    let (a1p, _) = book.best_ask();
    let mut s = LiveSnapshotOut {
        ts_us: book.last_ts_us,
        open_tick: book.open_tick,
        close_tick: book.close_tick,
        best_bid_tick: b1p,
        best_ask_tick: a1p,
        spread_ticks: if b1p > 0 && a1p > 0 { a1p - b1p } else { 0 },
        total_vol: book.total_vol,
        cvd: book.cvd,
        events: book.seq_counter,
        far_ask_5s: book.far_cancel_ask_recent.iter().map(|x| x.1).sum(),
        far_bid_5s: book.far_cancel_bid_recent.iter().map(|x| x.1).sum(),
        bid_ticks: [0; 5],
        bid_qtys: [0; 5],
        bid_orders: [0; 5],
        ask_ticks: [0; 5],
        ask_qtys: [0; 5],
        ask_orders: [0; 5],
    };
    for (idx, (&tk, lvl)) in book.bids.iter().rev().take(5).enumerate() {
        s.bid_ticks[idx] = tk;
        s.bid_qtys[idx] = lvl.total_qty;
        s.bid_orders[idx] = lvl.count;
    }
    for (idx, (&tk, lvl)) in book.asks.iter().take(5).enumerate() {
        s.ask_ticks[idx] = tk;
        s.ask_qtys[idx] = lvl.total_qty;
        s.ask_orders[idx] = lvl.count;
    }
    *out = s;
}
