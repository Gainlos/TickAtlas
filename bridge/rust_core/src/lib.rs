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

const KIND_ADD: u8 = 0;
const KIND_FILL: u8 = 1;
const KIND_CANCEL: u8 = 2;

const BID: i8 = 1;
const ASK: i8 = -1;
const UNKNOWN_SIDE: i8 = 0;

const ORD_LIMIT: u8 = 0;
const ORD_MARKET: u8 = 1;
const ORD_BEST_OWN: u8 = 2;
const ORD_SYNTH_PRUNE: u8 = 9;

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
    limit_pct_bps: i32,
    pub price_scale: i32,
    price_cage_bps: i32,
    cage_mode: u8,
    cage_min_ticks: i32,
    cage_buf: HashMap<i64, (i8, i32, i64, i32)>,
    prev_cage_b1: i32,
    prev_cage_a1: i32,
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
    pub recent_vol_60s: VecDeque<(i64, i64)>,
    pub recent_vol_60s_sum: i64,
    pub price_fill_recent: HashMap<i32, (i64, i64)>, // tick -> (last_ts, cum_vol_in_5s)
    pub last_ts_us: i64,
}

impl L3OrderBook {
    pub fn new(limit_up_tick: i32, limit_down_tick: i32) -> Self {
        Self::new_ex(limit_up_tick, limit_down_tick, 1000, 100, 0, 0, 0)
    }

    pub fn new_ex(
        limit_up_tick: i32,
        limit_down_tick: i32,
        limit_pct_bps: i32,
        price_scale: i32,
        price_cage_bps: i32,
        cage_mode: u8,
        cage_min_ticks: i32,
    ) -> Self {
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
            limit_pct_bps: if limit_pct_bps > 0 { limit_pct_bps } else { 1000 },
            price_scale: if price_scale > 0 { price_scale } else { 100 },
            price_cage_bps: price_cage_bps.max(0),
            cage_mode,
            cage_min_ticks: cage_min_ticks.max(0),
            cage_buf: HashMap::new(),
            prev_cage_b1: 0,
            prev_cage_a1: 0,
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
            recent_vol_60s: VecDeque::with_capacity(128),
            recent_vol_60s_sum: 0,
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

    #[inline]
    fn top_5_levels(&self, sd: i8) -> [(i32, i64); 5] {
        let mut out = [(0i32, 0i64); 5];
        if sd == BID {
            for (idx, (&p, lvl)) in self.bids.iter().rev().take(5).enumerate() {
                out[idx] = (p, lvl.total_qty);
            }
        } else {
            for (idx, (&p, lvl)) in self.asks.iter().take(5).enumerate() {
                out[idx] = (p, lvl.total_qty);
            }
        }
        out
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
    // Price-cage release audit log (for exact L3 checkpoint replay consistency)
    pub cage_rel_ev_idx: Vec<i32>,
    pub cage_rel_oid: Vec<i64>,
    pub cage_rel_side: Vec<i8>,
    pub cage_rel_tick: Vec<i32>,
    pub cage_rel_qty: Vec<i64>,
    pub cage_rel_enter_seq: Vec<i32>,
}

#[inline]
fn compute_multi_level_ofi5(
    prev_b: &[(i32, i64); 5],
    cur_b: &[(i32, i64); 5],
    prev_a: &[(i32, i64); 5],
    cur_a: &[(i32, i64); 5],
) -> f64 {
    let mut ofi = 0.0f64;
    for m in 0..5 {
        let (pb_p, pb_q) = prev_b[m];
        let (cb_p, cb_q) = cur_b[m];
        if pb_p > 0 && cb_p > 0 {
            if cb_p > pb_p {
                ofi += cb_q as f64;
            } else if cb_p == pb_p {
                ofi += (cb_q - pb_q) as f64;
            } else {
                ofi -= pb_q as f64;
            }
        }
        let (pa_p, pa_q) = prev_a[m];
        let (ca_p, ca_q) = cur_a[m];
        if pa_p > 0 && ca_p > 0 {
            if ca_p < pa_p {
                ofi -= ca_q as f64;
            } else if ca_p == pa_p {
                ofi -= (ca_q - pa_q) as f64;
            } else {
                ofi += pa_q as f64;
            }
        }
    }
    ofi
}

#[inline]
fn compute_weighted_mid5(top_b: &[(i32, i64); 5], top_a: &[(i32, i64); 5], px_scale: f64, fallback_mid: f64) -> f64 {
    let (b1p, _) = top_b[0];
    let (a1p, _) = top_a[0];
    if b1p <= 0 || a1p <= 0 || a1p <= b1p {
        return fallback_mid;
    }
    // Inverse-level weighted microprice across top 5 levels: weight_k = 1 / (k + 1)
    let mut wb_sum = 0.0f64;
    let mut wa_sum = 0.0f64;
    let mut b_px_num = 0.0f64;
    let mut a_px_num = 0.0f64;
    for k in 0..5 {
        let decay = 1.0 / ((k + 1) as f64);
        let (bp, bq) = top_b[k];
        if bp > 0 && bq > 0 {
            let w = (bq as f64) * decay;
            wb_sum += w;
            b_px_num += (bp as f64) * w;
        }
        let (ap, aq) = top_a[k];
        if ap > 0 && aq > 0 {
            let w = (aq as f64) * decay;
            wa_sum += w;
            a_px_num += (ap as f64) * w;
        }
    }
    if wb_sum > 0.0 && wa_sum > 0.0 {
        let b_eff = b_px_num / wb_sum;
        let a_eff = a_px_num / wa_sum;
        // Imbalance-tilted 5-level fair price
        ((b_eff * wa_sum + a_eff * wb_sum) / (wb_sum + wa_sum)) / px_scale
    } else {
        fallback_mid
    }
}

#[repr(C)]
pub struct BatchInputs {
    pub n: usize,
    pub big_qty: i64,
    pub limit_up_tick: i32,
    pub limit_down_tick: i32,
    pub limit_pct_bps: i32,
    pub price_cage_bps: i32,
    pub cage_mode: u8, // 0=none, 1=park (SZSE ChiNext/Mainboard), 2=reject (SSE STAR/Mainboard)
    pub cage_min_ticks: i32, // 10 for post-2023-04-10 rules; 0 for legacy pre-2023 ChiNext/STAR
    pub price_scale: i32, // 100 = 0.01, 1000 = 0.001 ETF, 10000 = 0.0001
    pub day_buffer_end_s: usize,
    pub continuous_start_us: i64,
    pub close_auction_start_us: i64,
    pub lunch_fold_us: i64,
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
    pub best_bid_qty: *mut i64,
    pub best_ask_qty: *mut i64,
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
    pub weighted_mid: *mut f64,
    pub spread: *mut f64,
    pub vwap: *mut f64,
    pub bar_vwap: *mut f64,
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
    pub big_buy_vol: *mut f64,
    pub big_sell_vol: *mut f64,
    pub cvd: *mut f64,
    pub add_bid_vol: *mut f64,
    pub add_ask_vol: *mut f64,
    pub cancel_bid_vol: *mut f64,
    pub cancel_ask_vol: *mut f64,
    pub cancel_vol: *mut f64,
    pub cancel_to_add_ratio: *mut f64,
    pub ofi_1: *mut f64,
    pub ofi_5: *mut f64,
    pub depth_imb_1: *mut f64,
    pub depth_imb_5: *mut f64,
    pub depth_imb_10: *mut f64,
    pub book_slope: *mut f64,
    pub absorb_ratio: *mut f64,
    pub realized_vol: *mut f64,
    pub trade_count: *mut f64,
    pub buy_trade_count: *mut f64,
    pub sell_trade_count: *mut f64,
    pub add_count: *mut f64,
    pub cancel_count: *mut f64,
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
    pub weighted_mid: *mut f64,
    pub spread: *mut f64,
    pub vwap: *mut f64,
    pub bar_vwap: *mut f64,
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
    pub total_vol: *mut f64,
    pub big_buy_vol: *mut f64,
    pub big_sell_vol: *mut f64,
    pub cvd: *mut f64,
    pub add_bid_vol: *mut f64,
    pub add_ask_vol: *mut f64,
    pub cancel_bid_vol: *mut f64,
    pub cancel_ask_vol: *mut f64,
    pub cancel_vol: *mut f64,
    pub cancel_to_add_ratio: *mut f64,
    pub ofi_1: *mut f64,
    pub ofi_5: *mut f64,
    pub depth_imb_1: *mut f64,
    pub depth_imb_5: *mut f64,
    pub depth_imb_10: *mut f64,
    pub book_slope: *mut f64,
    pub absorb_ratio: *mut f64,
    pub realized_vol: *mut f64,
    pub trade_count: *mut f64,
    pub buy_trade_count: *mut f64,
    pub sell_trade_count: *mut f64,
    pub add_count: *mut f64,
    pub cancel_count: *mut f64,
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
    let o_b1q = slice::from_raw_parts_mut(ev.best_bid_qty, n);
    let o_a1q = slice::from_raw_parts_mut(ev.best_ask_qty, n);
    let o_twa = slice::from_raw_parts_mut(ev.twap_area, n);
    let o_twc = slice::from_raw_parts_mut(ev.twap_covered, n);

    let px_scale = if inp.price_scale > 0 { inp.price_scale as f64 } else { 100.0 };
    let two_px_scale = 2.0 * px_scale;
    let cage_min_tk = inp.cage_min_ticks.max(0) as i64;
    let big_fill_thresh = (inp.big_qty / 5).max(1);

    let ns = if inp.day_buffer_end_s > 0 {
        inp.day_buffer_end_s
    } else {
        DAY_BUFFER_END_S
    };
    let cont_start_us = inp.continuous_start_us;
    let close_start_us = if inp.close_auction_start_us > 0 {
        inp.close_auction_start_us
    } else {
        CLOSE_AUCTION_START_US
    };
    let p_ht = slice::from_raw_parts_mut(p1.has_trade, ns);
    let p_m4o = slice::from_raw_parts_mut(p1.m4_open, ns);
    let p_m4h = slice::from_raw_parts_mut(p1.m4_high, ns);
    let p_m4l = slice::from_raw_parts_mut(p1.m4_low, ns);
    let p_m4c = slice::from_raw_parts_mut(p1.m4_close, ns);
    let p_mid = slice::from_raw_parts_mut(p1.mid, ns);
    let p_micro = slice::from_raw_parts_mut(p1.micro_price, ns);
    let p_wmid = slice::from_raw_parts_mut(p1.weighted_mid, ns);
    let p_spread = slice::from_raw_parts_mut(p1.spread, ns);
    let p_vwap = slice::from_raw_parts_mut(p1.vwap, ns);
    let p_bvwap = slice::from_raw_parts_mut(p1.bar_vwap, ns);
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
    let p_bbv = slice::from_raw_parts_mut(p1.big_buy_vol, ns);
    let p_bsv = slice::from_raw_parts_mut(p1.big_sell_vol, ns);
    let p_cvd = slice::from_raw_parts_mut(p1.cvd, ns);
    let p_ab = slice::from_raw_parts_mut(p1.add_bid_vol, ns);
    let p_aa = slice::from_raw_parts_mut(p1.add_ask_vol, ns);
    let p_cb = slice::from_raw_parts_mut(p1.cancel_bid_vol, ns);
    let p_ca = slice::from_raw_parts_mut(p1.cancel_ask_vol, ns);
    let p_ct = slice::from_raw_parts_mut(p1.cancel_vol, ns);
    let p_car = slice::from_raw_parts_mut(p1.cancel_to_add_ratio, ns);
    let p_ofi1 = slice::from_raw_parts_mut(p1.ofi_1, ns);
    let p_ofi5 = slice::from_raw_parts_mut(p1.ofi_5, ns);
    let p_i1 = slice::from_raw_parts_mut(p1.depth_imb_1, ns);
    let p_i5 = slice::from_raw_parts_mut(p1.depth_imb_5, ns);
    let p_i10 = slice::from_raw_parts_mut(p1.depth_imb_10, ns);
    let p_slope = slice::from_raw_parts_mut(p1.book_slope, ns);
    let p_abs = slice::from_raw_parts_mut(p1.absorb_ratio, ns);
    let p_rvol = slice::from_raw_parts_mut(p1.realized_vol, ns);
    let p_tc = slice::from_raw_parts_mut(p1.trade_count, ns);
    let p_btc = slice::from_raw_parts_mut(p1.buy_trade_count, ns);
    let p_stc = slice::from_raw_parts_mut(p1.sell_trade_count, ns);
    let p_ac = slice::from_raw_parts_mut(p1.add_count, ns);
    let p_cc = slice::from_raw_parts_mut(p1.cancel_count, ns);
    let p_fa = slice::from_raw_parts_mut(p1.far_cancel_ask, ns);
    let p_fb = slice::from_raw_parts_mut(p1.far_cancel_bid, ns);
    let p_sb = slice::from_raw_parts_mut(p1.seal_cancel_bid, ns);
    let p_sa = slice::from_raw_parts_mut(p1.seal_cancel_ask, ns);
    let p_ec = slice::from_raw_parts_mut(p1.event_count, ns);
    let p_ee = slice::from_raw_parts_mut(p1.event_end_idx, ns);

    let n100 = ns * 10;
    let q_mid = slice::from_raw_parts_mut(p100.mid, n100);
    let q_micro = slice::from_raw_parts_mut(p100.micro_price, n100);
    let q_wmid = slice::from_raw_parts_mut(p100.weighted_mid, n100);
    let q_sp = slice::from_raw_parts_mut(p100.spread, n100);
    let q_vwap = slice::from_raw_parts_mut(p100.vwap, n100);
    let q_bvwap = slice::from_raw_parts_mut(p100.bar_vwap, n100);
    let q_twap = slice::from_raw_parts_mut(p100.twap, n100);
    let q_b1p = slice::from_raw_parts_mut(p100.bid1_px, n100);
    let q_a1p = slice::from_raw_parts_mut(p100.ask1_px, n100);
    let q_b1q = slice::from_raw_parts_mut(p100.bid1_qty, n100);
    let q_a1q = slice::from_raw_parts_mut(p100.ask1_qty, n100);
    let q_b5q = slice::from_raw_parts_mut(p100.bid5_qty, n100);
    let q_a5q = slice::from_raw_parts_mut(p100.ask5_qty, n100);
    let q_b10q = slice::from_raw_parts_mut(p100.bid10_qty, n100);
    let q_a10q = slice::from_raw_parts_mut(p100.ask10_qty, n100);
    let q_bv = slice::from_raw_parts_mut(p100.buy_vol, n100);
    let q_sv = slice::from_raw_parts_mut(p100.sell_vol, n100);
    let q_tv = slice::from_raw_parts_mut(p100.total_vol, n100);
    let q_bbv = slice::from_raw_parts_mut(p100.big_buy_vol, n100);
    let q_bsv = slice::from_raw_parts_mut(p100.big_sell_vol, n100);
    let q_cvd = slice::from_raw_parts_mut(p100.cvd, n100);
    let q_ab = slice::from_raw_parts_mut(p100.add_bid_vol, n100);
    let q_aa = slice::from_raw_parts_mut(p100.add_ask_vol, n100);
    let q_cb = slice::from_raw_parts_mut(p100.cancel_bid_vol, n100);
    let q_ca = slice::from_raw_parts_mut(p100.cancel_ask_vol, n100);
    let q_ct = slice::from_raw_parts_mut(p100.cancel_vol, n100);
    let q_car = slice::from_raw_parts_mut(p100.cancel_to_add_ratio, n100);
    let q_ofi1 = slice::from_raw_parts_mut(p100.ofi_1, n100);
    let q_ofi5 = slice::from_raw_parts_mut(p100.ofi_5, n100);
    let q_i1 = slice::from_raw_parts_mut(p100.depth_imb_1, n100);
    let q_i5 = slice::from_raw_parts_mut(p100.depth_imb_5, n100);
    let q_i10 = slice::from_raw_parts_mut(p100.depth_imb_10, n100);
    let q_slope = slice::from_raw_parts_mut(p100.book_slope, n100);
    let q_abs = slice::from_raw_parts_mut(p100.absorb_ratio, n100);
    let q_rvol = slice::from_raw_parts_mut(p100.realized_vol, n100);
    let q_tc = slice::from_raw_parts_mut(p100.trade_count, n100);
    let q_btc = slice::from_raw_parts_mut(p100.buy_trade_count, n100);
    let q_stc = slice::from_raw_parts_mut(p100.sell_trade_count, n100);
    let q_ac = slice::from_raw_parts_mut(p100.add_count, n100);
    let q_cc = slice::from_raw_parts_mut(p100.cancel_count, n100);
    let q_fa = slice::from_raw_parts_mut(p100.far_cancel_ask, n100);
    let q_fb = slice::from_raw_parts_mut(p100.far_cancel_bid, n100);
    let q_sb = slice::from_raw_parts_mut(p100.seal_cancel_bid, n100);
    let q_sa = slice::from_raw_parts_mut(p100.seal_cancel_ask, n100);
    let q_ee = slice::from_raw_parts_mut(p100.event_end_idx, n100);

    let cont_start_s = if cont_start_us > 0 { (cont_start_us / SECOND) as usize } else { 0 };
    let cont_start_100 = if cont_start_us > 0 { (cont_start_us / HUNDRED_MS) as usize } else { 0 };
    let lunch_fold_s = if inp.lunch_fold_us > 0 { (inp.lunch_fold_us / SECOND) as usize } else { 0 };
    let lunch_fold_100 = if inp.lunch_fold_us > 0 { (inp.lunch_fold_us / HUNDRED_MS) as usize } else { 0 };
    let limit_pct_bps = if inp.limit_pct_bps > 0 { inp.limit_pct_bps } else { 1000 };
    let cage_mode = inp.cage_mode;

    let disable_limits = inp.limit_up_tick < 0;
    let mut book = L3OrderBook::new(
        if disable_limits { 0 } else { inp.limit_up_tick },
        if disable_limits { 0 } else { inp.limit_down_tick },
    );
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
        cage_rel_ev_idx: Vec::new(),
        cage_rel_oid: Vec::new(),
        cage_rel_side: Vec::new(),
        cage_rel_tick: Vec::new(),
        cage_rel_qty: Vec::new(),
        cage_rel_enter_seq: Vec::new(),
    });

    let mut cur_sec: usize = 0;
    let mut cur_100: usize = 0;
    let mut sec_cells: HashMap<(i8, i32), SecCell> = HashMap::with_capacity(64);
    let mut cage_buf: HashMap<i64, (i8, i32, i64, i32)> = HashMap::new();
    let cage_bps = if cage_mode > 0 { inp.price_cage_bps.max(0) as i64 } else { 0 };
    let mut prev_cage_b1: i32 = 0;
    let mut prev_cage_a1: i32 = 0;
    let mut last_close_px: f64 = 0.0;

    let mut prev_b5_s: [(i32, i64); 5] = [(0, 0); 5];
    let mut prev_a5_s: [(i32, i64); 5] = [(0, 0); 5];

    let mut prev_b5_100: [(i32, i64); 5] = [(0, 0); 5];
    let mut prev_a5_100: [(i32, i64); 5] = [(0, 0); 5];

    let mut cur_sec_pv: f64 = 0.0;
    let mut cur_sec_rv: f64 = 0.0;
    let mut cur_100_pv: f64 = 0.0;
    let mut cur_100_rv: f64 = 0.0;
    let mut prev_ev_mid: f64 = 0.0;
    let mut prev_ev_seg: u8 = 0;

    let touch_cell = |cells: &mut HashMap<(i8, i32), SecCell>,
                      c_sec: usize,
                      sd: i8,
                      tk: i32,
                      t: i64,
                      old_q: i64,
                      new_q: i64,
                      kd: u8,
                      dq: i64,
                      record_peak: bool| {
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
        if record_peak && new_q > cell.peak_q {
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
                let bar_end_us = ((cur_100 + 1) as i64) * HUNDRED_MS;
                let top_b5 = book.top_5_levels(BID);
                let top_a5 = book.top_5_levels(ASK);
                let (b1p, b1q) = top_b5[0];
                let (a1p, a1q) = top_a5[0];
                let b5q: i64 = top_b5.iter().map(|x| x.1).sum();
                let a5q: i64 = top_a5.iter().map(|x| x.1).sum();
                let b10q = book.sum_top_k(BID, 10);
                let a10q = book.sum_top_k(ASK, 10);
                q_b1p[cur_100] = (b1p as f64) / px_scale;
                q_a1p[cur_100] = (a1p as f64) / px_scale;
                q_b1q[cur_100] = b1q as f64;
                q_a1q[cur_100] = a1q as f64;
                q_b5q[cur_100] = b5q as f64;
                q_a5q[cur_100] = a5q as f64;
                q_b10q[cur_100] = b10q as f64;
                q_a10q[cur_100] = a10q as f64;
                if b1p > 0 && a1p > 0 && a1p > b1p {
                    let m = ((b1p + a1p) as f64) / two_px_scale;
                    q_mid[cur_100] = m;
                    q_sp[cur_100] = ((a1p - b1p) as f64) / px_scale;
                    let t1 = b1q + a1q;
                    q_micro[cur_100] = if t1 > 0 {
                        (((b1p as f64) * (a1q as f64) + (a1p as f64) * (b1q as f64)) / (t1 as f64)) / px_scale
                    } else {
                        m
                    };
                    q_wmid[cur_100] = compute_weighted_mid5(&top_b5, &top_a5, px_scale, m);
                } else if b1p > 0 && a1p > 0 {
                    // Crossed call-auction book: do NOT fabricate a fake midpoint
                    q_mid[cur_100] = f64::NAN;
                    q_sp[cur_100] = f64::NAN;
                    q_micro[cur_100] = f64::NAN;
                    q_wmid[cur_100] = f64::NAN;
                } else if b1p > 0 {
                    q_mid[cur_100] = (b1p as f64) / px_scale;
                    q_micro[cur_100] = q_mid[cur_100];
                    q_wmid[cur_100] = q_mid[cur_100];
                    q_sp[cur_100] = f64::NAN;
                } else if a1p > 0 {
                    q_mid[cur_100] = (a1p as f64) / px_scale;
                    q_micro[cur_100] = q_mid[cur_100];
                    q_wmid[cur_100] = q_mid[cur_100];
                    q_sp[cur_100] = f64::NAN;
                }

                // Reset OFI baseline across open-auction->continuous & lunch-break segment boundaries
                if (cont_start_100 > 0 && cur_100 == cont_start_100) || (lunch_fold_100 > 0 && cur_100 == lunch_fold_100) {
                    prev_b5_100 = [(0, 0); 5];
                    prev_a5_100 = [(0, 0); 5];
                }
                let mut ofi1 = 0.0f64;
                let (prev_b1_p, prev_b1_q) = prev_b5_100[0];
                let (prev_a1_p, prev_a1_q) = prev_a5_100[0];
                if prev_b1_p > 0 && b1p > 0 {
                    if b1p > prev_b1_p {
                        ofi1 += b1q as f64;
                    } else if b1p == prev_b1_p {
                        ofi1 += (b1q - prev_b1_q) as f64;
                    } else {
                        ofi1 -= prev_b1_q as f64;
                    }
                }
                if prev_a1_p > 0 && a1p > 0 {
                    if a1p < prev_a1_p {
                        ofi1 -= a1q as f64;
                    } else if a1p == prev_a1_p {
                        ofi1 -= (a1q - prev_a1_q) as f64;
                    } else {
                        ofi1 += prev_a1_q as f64;
                    }
                }
                q_ofi1[cur_100] = ofi1;
                q_ofi5[cur_100] = compute_multi_level_ofi5(&prev_b5_100, &top_b5, &prev_a5_100, &top_a5);
                prev_b5_100 = top_b5;
                prev_a5_100 = top_a5;

                q_i1[cur_100] = if b1q + a1q > 0 { ((b1q - a1q) as f64) / ((b1q + a1q) as f64) } else { 0.0 };
                q_i5[cur_100] = if b5q + a5q > 0 { ((b5q - a5q) as f64) / ((b5q + a5q) as f64) } else { 0.0 };
                q_i10[cur_100] = if b10q + a10q > 0 { ((b10q - a10q) as f64) / ((b10q + a10q) as f64) } else { 0.0 };
                q_slope[cur_100] = ((b5q - b1q) as f64) / ((b1q as f64) + 1.0) - ((a5q - a1q) as f64) / ((a1q as f64) + 1.0);
                q_car[cur_100] = q_ct[cur_100] / (q_ab[cur_100] + q_aa[cur_100] + 1.0);
                q_cvd[cur_100] = book.cvd as f64;
                q_vwap[cur_100] = if book.total_vol > 0 {
                    (book.pv_sum / (book.total_vol as f64)) / px_scale
                } else {
                    q_mid[cur_100]
                };
                q_bvwap[cur_100] = if q_tv[cur_100] > 0.0 && cur_100_pv > 0.0 {
                    (cur_100_pv / q_tv[cur_100]) / px_scale
                } else {
                    q_mid[cur_100]
                };
                q_rvol[cur_100] = cur_100_rv.sqrt();
                cur_100_pv = 0.0;
                cur_100_rv = 0.0;
                if $ev_idx > 0 {
                    let lm = o_mid[$ev_idx - 1];
                    let dt = if lm > 0.0 { (bar_end_us - r_ts[$ev_idx - 1]).max(0) as f64 } else { 0.0 };
                    let cov = o_twc[$ev_idx - 1] + dt;
                    q_twap[cur_100] = if cov > 0.0 {
                        ((o_twa[$ev_idx - 1] + lm * dt) / cov) / px_scale
                    } else {
                        q_mid[cur_100]
                    };
                } else {
                    q_twap[cur_100] = q_mid[cur_100];
                }
                let buy_abs = if q_bv[cur_100] > 0.0 { q_bv[cur_100] / ((a1q as f64) + 1.0) } else { 0.0 };
                let sell_abs = if q_sv[cur_100] > 0.0 { q_sv[cur_100] / ((b1q as f64) + 1.0) } else { 0.0 };
                q_abs[cur_100] = buy_abs - sell_abs;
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

                let top_b5 = book.top_5_levels(BID);
                let top_a5 = book.top_5_levels(ASK);
                let (b1p, b1q) = top_b5[0];
                let (a1p, a1q) = top_a5[0];
                let b5q: i64 = top_b5.iter().map(|x| x.1).sum();
                let a5q: i64 = top_a5.iter().map(|x| x.1).sum();
                let b10q = book.sum_top_k(BID, 10);
                let a10q = book.sum_top_k(ASK, 10);

                p_b1p[cur_sec] = (b1p as f64) / px_scale;
                p_a1p[cur_sec] = (a1p as f64) / px_scale;
                p_b1q[cur_sec] = b1q as f64;
                p_a1q[cur_sec] = a1q as f64;
                p_b5q[cur_sec] = b5q as f64;
                p_a5q[cur_sec] = a5q as f64;
                p_b10q[cur_sec] = b10q as f64;
                p_a10q[cur_sec] = a10q as f64;

                if b1p > 0 && a1p > 0 && a1p > b1p {
                    let m = ((b1p + a1p) as f64) / two_px_scale;
                    p_mid[cur_sec] = m;
                    p_spread[cur_sec] = ((a1p - b1p) as f64) / px_scale;
                    let t1 = b1q + a1q;
                    p_micro[cur_sec] = if t1 > 0 {
                        (((b1p as f64) * (a1q as f64) + (a1p as f64) * (b1q as f64)) / (t1 as f64)) / px_scale
                    } else {
                        m
                    };
                    p_wmid[cur_sec] = compute_weighted_mid5(&top_b5, &top_a5, px_scale, m);
                } else if b1p > 0 && a1p > 0 {
                    p_mid[cur_sec] = f64::NAN;
                    p_spread[cur_sec] = f64::NAN;
                    p_micro[cur_sec] = f64::NAN;
                    p_wmid[cur_sec] = f64::NAN;
                } else if b1p > 0 {
                    p_mid[cur_sec] = (b1p as f64) / px_scale;
                    p_micro[cur_sec] = p_mid[cur_sec];
                    p_wmid[cur_sec] = p_mid[cur_sec];
                    p_spread[cur_sec] = f64::NAN;
                } else if a1p > 0 {
                    p_mid[cur_sec] = (a1p as f64) / px_scale;
                    p_micro[cur_sec] = p_mid[cur_sec];
                    p_wmid[cur_sec] = p_mid[cur_sec];
                    p_spread[cur_sec] = f64::NAN;
                }

                if p_ht[cur_sec] == 0 {
                    let ref_px = if last_close_px > 0.0 {
                        last_close_px
                    } else if p_mid[cur_sec].is_finite() {
                        p_mid[cur_sec]
                    } else {
                        0.0
                    };
                    p_m4o[cur_sec] = ref_px;
                    p_m4h[cur_sec] = ref_px;
                    p_m4l[cur_sec] = ref_px;
                    p_m4c[cur_sec] = ref_px;
                }

                // Reset OFI baseline across open-auction->continuous & lunch-break segment boundaries
                if (cont_start_s > 0 && cur_sec == cont_start_s) || (lunch_fold_s > 0 && cur_sec == lunch_fold_s) {
                    prev_b5_s = [(0, 0); 5];
                    prev_a5_s = [(0, 0); 5];
                }
                let mut ofi1 = 0.0f64;
                let (prev_b1_p_s, prev_b1_q_s) = prev_b5_s[0];
                let (prev_a1_p_s, prev_a1_q_s) = prev_a5_s[0];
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
                p_ofi5[cur_sec] = compute_multi_level_ofi5(&prev_b5_s, &top_b5, &prev_a5_s, &top_a5);
                prev_b5_s = top_b5;
                prev_a5_s = top_a5;

                p_i1[cur_sec] = if b1q + a1q > 0 { ((b1q - a1q) as f64) / ((b1q + a1q) as f64) } else { 0.0 };
                p_i5[cur_sec] = if b5q + a5q > 0 { ((b5q - a5q) as f64) / ((b5q + a5q) as f64) } else { 0.0 };
                p_i10[cur_sec] = if b10q + a10q > 0 { ((b10q - a10q) as f64) / ((b10q + a10q) as f64) } else { 0.0 };
                p_slope[cur_sec] = ((b5q - b1q) as f64) / ((b1q as f64) + 1.0) - ((a5q - a1q) as f64) / ((a1q as f64) + 1.0);
                p_car[cur_sec] = p_ct[cur_sec] / (p_ab[cur_sec] + p_aa[cur_sec] + 1.0);
                p_cvd[cur_sec] = book.cvd as f64;
                p_vwap[cur_sec] = if book.total_vol > 0 {
                    (book.pv_sum / (book.total_vol as f64)) / px_scale
                } else {
                    p_mid[cur_sec]
                };
                p_bvwap[cur_sec] = if p_tv[cur_sec] > 0.0 && cur_sec_pv > 0.0 {
                    (cur_sec_pv / p_tv[cur_sec]) / px_scale
                } else {
                    p_mid[cur_sec]
                };
                p_rvol[cur_sec] = cur_sec_rv.sqrt();
                cur_sec_pv = 0.0;
                cur_sec_rv = 0.0;

                if $ev_idx > 0 {
                    let lm = o_mid[$ev_idx - 1];
                    let dt = if lm > 0.0 { (sec_end - r_ts[$ev_idx - 1]).max(0) as f64 } else { 0.0 };
                    let cov = o_twc[$ev_idx - 1] + dt;
                    p_twap[cur_sec] = if cov > 0.0 {
                        ((o_twa[$ev_idx - 1] + lm * dt) / cov) / px_scale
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

        let ph = if cont_start_us == 0 {
            if t < close_start_us {
                PHASE_CONTINUOUS
            } else {
                PHASE_CLOSE_AUCTION
            }
        } else if t < OPEN_AUCTION_END_US {
            PHASE_OPEN_AUCTION
        } else if t < cont_start_us {
            PHASE_PRE_OPEN
        } else if t < close_start_us {
            PHASE_CONTINUOUS
        } else {
            PHASE_CLOSE_AUCTION
        };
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
            if ot == ORD_BEST_OWN {
                tk = if sd == BID { book.best_bid().0 } else { book.best_ask().0 };
            }
            let b1_pre = book.best_bid().0;
            let a1_pre = book.best_ask().0;
            let mut out_of_cage = false;
            if cage_bps > 0 && ph == PHASE_CONTINUOUS && ot == ORD_LIMIT && tk > 0 && sd != UNKNOWN_SIDE {
                if sd == BID {
                    let bench = if a1_pre > 0 { a1_pre } else if b1_pre > 0 { b1_pre } else if book.close_tick > 0 { book.close_tick } else { book.open_tick };
                    if bench > 0 {
                        let pct_ceil = ((bench as i64) * (10_000 + cage_bps) + 5_000) / 10_000;
                        let ceil_tk = (if cage_min_tk > 0 { pct_ceil.max((bench as i64) + cage_min_tk) } else { pct_ceil }) as i32;
                        if tk > ceil_tk {
                            out_of_cage = true;
                        }
                    }
                } else if sd == ASK {
                    let bench = if b1_pre > 0 { b1_pre } else if a1_pre > 0 { a1_pre } else if book.close_tick > 0 { book.close_tick } else { book.open_tick };
                    if bench > 0 {
                        let pct_floor = ((bench as i64) * (10_000 - cage_bps) + 5_000) / 10_000;
                        let floor_tk = (if cage_min_tk > 0 { pct_floor.min((bench as i64) - cage_min_tk) } else { pct_floor }) as i32;
                        if tk < floor_tk {
                            out_of_cage = true;
                        }
                    }
                }
            }
            if out_of_cage {
                if cage_mode == 1 {
                    // SZSE ChiNext: park in holding buffer until BBO shifts into range
                    cage_buf.insert(pid, (sd, tk, q, i as i32));
                    ev_left = q;
                } else {
                    // SSE STAR (cage_mode == 2): exchange immediately rejects out-of-cage order
                    ev_left = 0;
                }
                ev_oid = 0; // Keep invisible to checkpoint L3 DOM replay while parked/rejected
                ev_bid_id = if sd == BID { pid } else { 0 };
                ev_ask_id = if sd == ASK { pid } else { 0 };
            } else if ot == ORD_MARKET || tk <= 0 || sd == UNKNOWN_SIDE {
                ev_oid = 0;
                ev_bid_id = if sd == BID { pid } else { 0 };
                ev_ask_id = if sd == ASK { pid } else { 0 };
            } else {
                let is_synth = ot == ORD_SYNTH_PRUNE;
                let is_crossing_add = !is_synth
                    && ph == PHASE_CONTINUOUS
                    && ((sd == BID && a1_pre > 0 && tk >= a1_pre) || (sd == ASK && b1_pre > 0 && tk <= b1_pre));
                let (old_q, new_q) = book.insert_order(pid, sd, tk, q, i as i32);
                touch_cell(
                    &mut sec_cells,
                    cur_sec,
                    sd,
                    tk,
                    t,
                    old_q,
                    new_q,
                    if is_synth || is_crossing_add { 255 } else { KIND_ADD },
                    if is_synth || is_crossing_add { 0 } else { q },
                    !is_crossing_add,
                );
                if !is_synth && !is_crossing_add && book.rank_0based(sd, tk) >= DEPTH {
                    book.record_far_add(sd, tk, t, q);
                }
                ev_oid = pid;
                ev_bid_id = if sd == BID { pid } else { 0 };
                ev_ask_id = if sd == ASK { pid } else { 0 };
                ev_left = q;
                ev_lvl_q = new_q;
                if !is_synth && !is_crossing_add {
                    if sd == BID {
                        p_ab[cur_sec] += q as f64;
                        q_ab[cur_100] += q as f64;
                    } else {
                        p_aa[cur_sec] += q as f64;
                        q_aa[cur_100] += q as f64;
                    }
                    p_ac[cur_sec] += 1.0;
                    q_ac[cur_100] += 1.0;
                    if q >= inp.big_qty {
                        res.big_adds.push(i as i32);
                    }
                }
            }
        } else if kd == KIND_CANCEL {
            let is_synth = ot == ORD_SYNTH_PRUNE;
            if let Some(&(c_sd, c_tk, c_q, _)) = cage_buf.get(&pid) {
                let actual_q = q.min(c_q);
                let rem = c_q - actual_q;
                if rem <= 0 {
                    cage_buf.remove(&pid);
                } else if let Some(ent) = cage_buf.get_mut(&pid) {
                    ent.2 = rem;
                }
                ev_side = c_sd;
                tk = c_tk;
                ev_oid = 0;
                ev_bid_id = if c_sd == BID { pid } else { 0 };
                ev_ask_id = if c_sd == ASK { pid } else { 0 };
                ev_left = rem;
            } else {
            let pre_info = book.oid_map.get(&pid).map(|&sl| {
                let nd = &book.arena[sl as usize];
                (nd.side, nd.tick, book.rank_0based(nd.side, nd.tick))
            });
            if let Some((e_sd, e_tk, rank0)) = pre_info {
                if let Some((_, _, actual_q, rem_after, old_q, new_q, over)) = book.reduce_order(pid, q) {
                    if over && !is_synth {
                        res.over_reduced_events += 1;
                    }
                    ev_side = e_sd;
                    tk = e_tk;
                    touch_cell(&mut sec_cells, cur_sec, e_sd, e_tk, t, old_q, new_q, if is_synth { 255 } else { KIND_CANCEL }, if is_synth { 0 } else { actual_q }, true);
                    ev_oid = pid;
                    ev_bid_id = if e_sd == BID { pid } else { 0 };
                    ev_ask_id = if e_sd == ASK { pid } else { 0 };
                    ev_left = rem_after;
                    ev_lvl_q = new_q;
                    if !is_synth {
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
                        p_cc[cur_sec] += 1.0;
                        q_cc[cur_100] += 1.0;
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
                }
            } else if !is_synth {
                res.unmatched_cancels += 1;
            }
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
                    touch_cell(&mut sec_cells, cur_sec, e_sd, e_tk, t, old_q, new_q, KIND_FILL, actual_q, true);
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
                } else if let Some(&(c_sd, _c_tk, c_q, _)) = cage_buf.get(&oid_k) {
                    let rem = c_q - q.min(c_q);
                    if rem <= 0 {
                        cage_buf.remove(&oid_k);
                    } else if let Some(ent) = cage_buf.get_mut(&oid_k) {
                        ent.2 = rem;
                    }
                    if oid_k == passive_oid || !passive_reduced {
                        ev_oid = oid_k;
                        ev_side = c_sd;
                        ev_left = rem;
                        passive_reduced = true;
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
                let px_y = (tk as f64) / px_scale;
                if book.open_tick == 0 {
                    book.open_tick = tk;
                    // Auto-infer limits using actual board limit_pct_bps (5/10/20/30%) if prev_close not supplied
                    if !disable_limits && book.limit_up_tick == 0 {
                        let ratio = (limit_pct_bps as f64) / 10_000.0;
                        book.limit_up_tick = ((tk as f64) * (1.0 + ratio)).round() as i32;
                        book.limit_down_tick = ((tk as f64) * (1.0 - ratio)).round() as i32;
                    }
                }
                book.close_tick = tk;
                if tk > book.high_tick {
                    book.high_tick = tk;
                }
                if book.low_tick == 0 || tk < book.low_tick {
                    book.low_tick = tk;
                }
                let pv_inc = (tk as f64) * (q as f64);
                book.total_vol += q;
                book.fills += 1;
                book.pv_sum += pv_inc;
                cur_sec_pv += pv_inc;
                cur_100_pv += pv_inc;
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
                p_tc[cur_sec] += 1.0;
                q_tc[cur_100] += 1.0;
                if ev_agg == BID {
                    book.buy_vol += q;
                    book.cvd += q;
                    p_bv[cur_sec] += q as f64;
                    q_bv[cur_100] += q as f64;
                    p_btc[cur_sec] += 1.0;
                    q_btc[cur_100] += 1.0;
                    if q >= big_fill_thresh {
                        p_bbv[cur_sec] += q as f64;
                        q_bbv[cur_100] += q as f64;
                    }
                } else if ev_agg == ASK {
                    book.sell_vol += q;
                    book.cvd -= q;
                    p_sv[cur_sec] += q as f64;
                    q_sv[cur_100] += q as f64;
                    p_stc[cur_sec] += 1.0;
                    q_stc[cur_100] += 1.0;
                    if q >= big_fill_thresh {
                        p_bsv[cur_sec] += q as f64;
                        q_bsv[cur_100] += q as f64;
                    }
                } else {
                    p_av[cur_sec] += q as f64;
                }

                if q >= big_fill_thresh {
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

        let (mut b1, mut b1_qty) = book.best_bid();
        let (mut a1, mut a1_qty) = book.best_ask();
        // Release parked SZSE ±2% price-cage orders when BBO shifts into range or close auction starts
        if cage_mode == 1 && cage_bps > 0 && !cage_buf.is_empty() && (ph == PHASE_CLOSE_AUCTION || b1 != prev_cage_b1 || a1 != prev_cage_a1) {
            prev_cage_b1 = b1;
            prev_cage_a1 = a1;
            let release_all = ph == PHASE_CLOSE_AUCTION;
            let bench_b = if a1 > 0 { a1 } else if b1 > 0 { b1 } else if book.close_tick > 0 { book.close_tick } else { book.open_tick };
            let bench_s = if b1 > 0 { b1 } else if a1 > 0 { a1 } else if book.close_tick > 0 { book.close_tick } else { book.open_tick };
            let ceil_b = if bench_b > 0 {
                let pc = ((bench_b as i64) * (10_000 + cage_bps) + 5_000) / 10_000;
                (if cage_min_tk > 0 { pc.max((bench_b as i64) + cage_min_tk) } else { pc }) as i32
            } else {
                i32::MAX
            };
            let floor_s = if bench_s > 0 {
                let pf = ((bench_s as i64) * (10_000 - cage_bps) + 5_000) / 10_000;
                (if cage_min_tk > 0 { pf.min((bench_s as i64) - cage_min_tk) } else { pf }) as i32
            } else {
                0
            };
            let mut promoted: Vec<(i64, i8, i32, i64, i32)> = Vec::new();
            for (&c_oid, &(c_sd, c_tk, c_q, c_seq)) in cage_buf.iter() {
                let ok = release_all
                    || (c_sd == BID && c_tk <= ceil_b && (a1 <= 0 || c_tk < a1))
                    || (c_sd == ASK && c_tk >= floor_s && (b1 <= 0 || c_tk > b1));
                if ok {
                    promoted.push((c_oid, c_sd, c_tk, c_q, c_seq));
                }
            }
            if !promoted.is_empty() {
                promoted.sort_unstable_by_key(|x| x.4);
                for (c_oid, c_sd, c_tk, c_q, c_seq) in promoted {
                    cage_buf.remove(&c_oid);
                    let (old_q, new_q) = book.insert_order(c_oid, c_sd, c_tk, c_q, c_seq);
                    touch_cell(&mut sec_cells, cur_sec, c_sd, c_tk, t, old_q, new_q, KIND_ADD, c_q, true);
                    // Record release event for exact L3 checkpoint replay consistency
                    res.cage_rel_ev_idx.push(i as i32);
                    res.cage_rel_oid.push(c_oid);
                    res.cage_rel_side.push(c_sd);
                    res.cage_rel_tick.push(c_tk);
                    res.cage_rel_qty.push(c_q);
                    res.cage_rel_enter_seq.push(c_seq);
                }
                let bb = book.best_bid();
                let ba = book.best_ask();
                b1 = bb.0;
                b1_qty = bb.1;
                a1 = ba.0;
                a1_qty = ba.1;
                prev_cage_b1 = b1;
                prev_cage_a1 = a1;
            }
        }
        o_b1[i] = b1;
        o_a1[i] = a1;
        o_b1q[i] = b1_qty;
        o_a1q[i] = a1_qty;
        let cur_mid = if b1 > 0 && a1 > 0 && a1 > b1 {
            ((b1 + a1) as f64) * 0.5
        } else {
            0.0
        };
        o_mid[i] = cur_mid;
        // Realized volatility accumulation (squared tick-to-tick mid return in bps, segment-isolated)
        let ev_seg: u8 = if ph != PHASE_CONTINUOUS {
            0
        } else if inp.lunch_fold_us > 0 && t > inp.lunch_fold_us {
            2
        } else {
            1
        };
        if cur_mid > 0.0 {
            if prev_ev_mid > 0.0 && ev_seg == prev_ev_seg && ev_seg > 0 && (cur_mid - prev_ev_mid).abs() > 1e-9 {
                let r_bps = ((cur_mid - prev_ev_mid) / prev_ev_mid) * 10_000.0;
                let r2 = r_bps * r_bps;
                cur_sec_rv += r2;
                cur_100_rv += r2;
            }
            prev_ev_mid = cur_mid;
            prev_ev_seg = ev_seg;
        }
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
    pub cage_rel_len: usize,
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
        cage_rel_len: r.cage_rel_ev_idx.len(),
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
    cage_rel_ev_idx: *mut i32,
    cage_rel_oid: *mut i64,
    cage_rel_side: *mut i8,
    cage_rel_tick: *mut i32,
    cage_rel_qty: *mut i64,
    cage_rel_enter_seq: *mut i32,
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
    if !r.cage_rel_ev_idx.is_empty() {
        std::ptr::copy_nonoverlapping(r.cage_rel_ev_idx.as_ptr(), cage_rel_ev_idx, r.cage_rel_ev_idx.len());
        std::ptr::copy_nonoverlapping(r.cage_rel_oid.as_ptr(), cage_rel_oid, r.cage_rel_oid.len());
        std::ptr::copy_nonoverlapping(r.cage_rel_side.as_ptr(), cage_rel_side, r.cage_rel_side.len());
        std::ptr::copy_nonoverlapping(r.cage_rel_tick.as_ptr(), cage_rel_tick, r.cage_rel_tick.len());
        std::ptr::copy_nonoverlapping(r.cage_rel_qty.as_ptr(), cage_rel_qty, r.cage_rel_qty.len());
        std::ptr::copy_nonoverlapping(r.cage_rel_enter_seq.as_ptr(), cage_rel_enter_seq, r.cage_rel_enter_seq.len());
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
pub extern "C" fn ta_live_new_ex(
    limit_up_tick: i32,
    limit_down_tick: i32,
    limit_pct_bps: i32,
    price_scale: i32,
    price_cage_bps: i32,
    cage_mode: u8,
    cage_min_ticks: i32,
) -> *mut L3OrderBook {
    Box::into_raw(Box::new(L3OrderBook::new_ex(
        limit_up_tick,
        limit_down_tick,
        limit_pct_bps,
        price_scale,
        price_cage_bps,
        cage_mode,
        cage_min_ticks,
    )))
}

#[no_mangle]
pub unsafe extern "C" fn ta_live_free(ptr: *mut L3OrderBook) {
    if !ptr.is_null() {
        drop(Box::from_raw(ptr));
    }
}

/// Apply one live tick event to the same Rust L3OrderBook; returns alert bitflags.
/// Shares identical price-cage (park/reject/release) & limit_pct_bps logic with `ta_replay_batch`.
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

    let is_us = book.limit_up_tick < 0;
    let ph = if is_us { PHASE_CONTINUOUS } else { session_phase(ts_us) };
    let cage_bps = if book.cage_mode > 0 { book.price_cage_bps.max(0) as i64 } else { 0 };
    let cage_min_tk = book.cage_min_ticks.max(0) as i64;

    // Liquidity-adaptive alert thresholds based on rolling 60s traded volume
    let vol_cut = ts_us - 60 * SECOND;
    while let Some(&(vt, vq)) = book.recent_vol_60s.front() {
        if vt < vol_cut {
            book.recent_vol_60s_sum = (book.recent_vol_60s_sum - vq).max(0);
            book.recent_vol_60s.pop_front();
        } else {
            break;
        }
    }
    let adaptive_spoof = if is_us {
        (book.recent_vol_60s_sum / 6).clamp(1_000, 15_000)
    } else {
        (book.recent_vol_60s_sum / 8).clamp(5_000, 80_000)
    };
    let adaptive_far = if is_us {
        (book.recent_vol_60s_sum / 10).clamp(600, 10_000)
    } else {
        (book.recent_vol_60s_sum / 12).clamp(3_000, 50_000)
    };

    if raw_kind == KIND_ADD {
        if ord_type == ORD_BEST_OWN {
            tick = if side == BID { book.best_bid().0 } else { book.best_ask().0 };
        }
        let b1_pre = book.best_bid().0;
        let a1_pre = book.best_ask().0;
        let mut out_of_cage = false;
        if cage_bps > 0 && ph == PHASE_CONTINUOUS && ord_type == ORD_LIMIT && tick > 0 && side != UNKNOWN_SIDE {
            if side == BID {
                let bench = if a1_pre > 0 { a1_pre } else if b1_pre > 0 { b1_pre } else if book.close_tick > 0 { book.close_tick } else { book.open_tick };
                if bench > 0 {
                    let pc = ((bench as i64) * (10_000 + cage_bps) + 5_000) / 10_000;
                    let ceil_tk = (if cage_min_tk > 0 { pc.max((bench as i64) + cage_min_tk) } else { pc }) as i32;
                    if tick > ceil_tk {
                        out_of_cage = true;
                    }
                }
            } else if side == ASK {
                let bench = if b1_pre > 0 { b1_pre } else if a1_pre > 0 { a1_pre } else if book.close_tick > 0 { book.close_tick } else { book.open_tick };
                if bench > 0 {
                    let pf = ((bench as i64) * (10_000 - cage_bps) + 5_000) / 10_000;
                    let floor_tk = (if cage_min_tk > 0 { pf.min((bench as i64) - cage_min_tk) } else { pf }) as i32;
                    if tick < floor_tk {
                        out_of_cage = true;
                    }
                }
            }
        }
        if out_of_cage {
            if book.cage_mode == 1 && pid > 0 {
                book.cage_buf.insert(pid, (side, tick, qty, seq_i));
            }
        } else if ord_type != ORD_MARKET && tick > 0 && side != UNKNOWN_SIDE {
            book.insert_order(pid, side, tick, qty, seq_i);
            if book.rank_0based(side, tick) >= DEPTH {
                book.record_far_add(side, tick, ts_us, qty);
            }
        }
    } else if raw_kind == KIND_CANCEL {
        if let Some(&(_, _, c_q, _)) = book.cage_buf.get(&pid) {
            let rem = c_q - qty.min(c_q);
            if rem <= 0 {
                book.cage_buf.remove(&pid);
            } else if let Some(ent) = book.cage_buf.get_mut(&pid) {
                ent.2 = rem;
            }
            return 0;
        }
        let pre = book.oid_map.get(&pid).map(|&sl| {
            let nd = &book.arena[sl as usize];
            (nd.side, nd.tick, book.rank_0based(nd.side, nd.tick))
        });
        if let Some((e_sd, e_tk, rank0)) = pre {
            if let Some((_, _, actual_q, _, _, _, _)) = book.reduce_order(pid, qty) {
                if ord_type == ORD_SYNTH_PRUNE {
                    return 0;
                }
                if actual_q >= adaptive_spoof {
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
                        if ask_sum >= adaptive_far && bid_sum >= adaptive_far {
                            alerts |= ALERT_FAR_PULL;
                        }
                    }
                }
            }
        }
    } else if raw_kind == KIND_FILL {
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
                if book.reduce_order(oid_k, qty).is_none() {
                    if let Some(&(_, _, c_q, _)) = book.cage_buf.get(&oid_k) {
                        let rem = c_q - qty.min(c_q);
                        if rem <= 0 {
                            book.cage_buf.remove(&oid_k);
                        } else if let Some(ent) = book.cage_buf.get_mut(&oid_k) {
                            ent.2 = rem;
                        }
                    }
                }
            }
        }
        if tick > 0 {
            if book.open_tick == 0 {
                book.open_tick = tick;
                if !is_us && book.limit_up_tick == 0 {
                    let ratio = (book.limit_pct_bps as f64) / 10_000.0;
                    book.limit_up_tick = ((tick as f64) * (1.0 + ratio)).round() as i32;
                    book.limit_down_tick = ((tick as f64) * (1.0 - ratio)).round() as i32;
                }
            }
            book.close_tick = tick;
            book.high_tick = book.high_tick.max(tick);
            book.low_tick = if book.low_tick == 0 { tick } else { book.low_tick.min(tick) };
            book.total_vol += qty;
            book.fills += 1;
            book.pv_sum += (tick as f64) * (qty as f64);
            book.recent_vol_60s.push_back((ts_us, qty));
            book.recent_vol_60s_sum += qty;
            if agg == BID {
                book.buy_vol += qty;
                book.cvd += qty;
            } else if agg == ASK {
                book.sell_vol += qty;
                book.cvd -= qty;
            }

            // Detect real hidden iceberg fills (NASDAQ ITCH Type 5: pid==0 & sid==0) or visible level absorption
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
            if is_us && pid == 0 && sid == 0 && qty >= 200 {
                alerts |= ALERT_ICEBERG;
                entry.1 = 0;
            } else if entry.1 >= (if is_us { 350 } else { 550 }) && vis > 0 && vis <= 220 {
                alerts |= ALERT_ICEBERG;
                entry.1 = 0; // cooldown until next burst
            }
        }
    }

    // Release parked price-cage orders on BBO shift or close auction (exact parity with ta_replay_batch)
    let b1 = book.best_bid().0;
    let a1 = book.best_ask().0;
    if book.cage_mode == 1 && cage_bps > 0 && !book.cage_buf.is_empty() && (ph == PHASE_CLOSE_AUCTION || b1 != book.prev_cage_b1 || a1 != book.prev_cage_a1) {
        book.prev_cage_b1 = b1;
        book.prev_cage_a1 = a1;
        let release_all = ph == PHASE_CLOSE_AUCTION;
        let bench_b = if a1 > 0 { a1 } else if b1 > 0 { b1 } else if book.close_tick > 0 { book.close_tick } else { book.open_tick };
        let bench_s = if b1 > 0 { b1 } else if a1 > 0 { a1 } else if book.close_tick > 0 { book.close_tick } else { book.open_tick };
        let ceil_b = if bench_b > 0 {
            let pc = ((bench_b as i64) * (10_000 + cage_bps) + 5_000) / 10_000;
            (if cage_min_tk > 0 { pc.max((bench_b as i64) + cage_min_tk) } else { pc }) as i32
        } else {
            i32::MAX
        };
        let floor_s = if bench_s > 0 {
            let pf = ((bench_s as i64) * (10_000 - cage_bps) + 5_000) / 10_000;
            (if cage_min_tk > 0 { pf.min((bench_s as i64) - cage_min_tk) } else { pf }) as i32
        } else {
            0
        };
        let mut promoted: Vec<(i64, i8, i32, i64, i32)> = Vec::new();
        for (&c_oid, &(c_sd, c_tk, c_q, c_seq)) in book.cage_buf.iter() {
            let ok = release_all
                || (c_sd == BID && c_tk <= ceil_b && (a1 <= 0 || c_tk < a1))
                || (c_sd == ASK && c_tk >= floor_s && (b1 <= 0 || c_tk > b1));
            if ok {
                promoted.push((c_oid, c_sd, c_tk, c_q, c_seq));
            }
        }
        if !promoted.is_empty() {
            promoted.sort_unstable_by_key(|x| x.4);
            for (c_oid, c_sd, c_tk, c_q, c_seq) in promoted {
                book.cage_buf.remove(&c_oid);
                book.insert_order(c_oid, c_sd, c_tk, c_q, c_seq);
            }
            book.prev_cage_b1 = book.best_bid().0;
            book.prev_cage_a1 = book.best_ask().0;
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

// =========================================================================
// v0.7 Native Rust Query & Execution Core (Zero-Copy Over Tape Arrays)
//   1. ta_reconstruct_book_l3 : Sub-millisecond L3 FIFO DOM + Ghost Deltas
//   2. ta_pyramid_frame_rg8   : Native 1s Pyramid Merge + WebGL2 RG8 Encoder
//   3. ta_simulate_maker_v2   : Real L3 FIFO Maker + Cancel-Race + Chase + A-Share Fees
// =========================================================================

#[repr(C)]
pub struct TapeQueryView {
    pub n: usize,
    pub price_scale: i32,
    pub ts_us: *const i64,
    pub kind: *const u8,
    pub side: *const i8,
    pub tick: *const i32,
    pub qty: *const i64,
    pub order_id: *const i64,
    pub buy_id: *const i64,
    pub sell_id: *const i64,
    pub best_bid_tick: *const i32,
    pub best_ask_tick: *const i32,
    pub mid_tick: *const f64,
    pub l3_offsets_len: usize,
    pub l3_offsets: *const i32,
    pub l3_oids: *const i64,
    pub l3_sides: *const i8,
    pub l3_ticks: *const i32,
    pub l3_qtys: *const i64,
    pub l3_seqs: *const i32,
    pub cage_rel_len: usize,
    pub cage_rel_ev_idx: *const i32,
    pub cage_rel_oid: *const i64,
    pub cage_rel_side: *const i8,
    pub cage_rel_tick: *const i32,
    pub cage_rel_qty: *const i64,
    pub cage_rel_enter_seq: *const i32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct BookLevelOut {
    pub side: i8,
    pub level: u32,
    pub tick: i32,
    pub qty: i64,
    pub prev_qty: i64,
    pub delta: i64,
    pub order_count: u32,
    pub brick_offset: u32,
    pub brick_count: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct BookBrickOut {
    pub order_id: i64,
    pub qty: i64,
    pub rank: u32,
    pub enter_seq: i32,
    pub order_count: u32,
    pub is_big: u8,
    pub is_aggregated: u8,
}

#[inline]
fn load_l3_checkpoint(
    view: &TapeQueryView,
    cp_idx: usize,
    active: &mut HashMap<i64, (i8, i32, i64, i32)>,
) {
    active.clear();
    if view.l3_offsets_len < 2 || view.l3_offsets.is_null() {
        return;
    }
    unsafe {
        let offsets = slice::from_raw_parts(view.l3_offsets, view.l3_offsets_len);
        let c = cp_idx.min(view.l3_offsets_len - 2);
        let a = offsets[c] as usize;
        let b = offsets[c + 1] as usize;
        if b <= a || view.l3_oids.is_null() {
            return;
        }
        let oids = slice::from_raw_parts(view.l3_oids, b);
        let sides = slice::from_raw_parts(view.l3_sides, b);
        let ticks = slice::from_raw_parts(view.l3_ticks, b);
        let qtys = slice::from_raw_parts(view.l3_qtys, b);
        let seqs = slice::from_raw_parts(view.l3_seqs, b);
        active.reserve(b - a);
        for i in a..b {
            if qtys[i] > 0 {
                active.insert(oids[i], (sides[i], ticks[i], qtys[i], seqs[i]));
            }
        }
    }
}

#[inline]
fn apply_l3_event(
    j: usize,
    kind: &[u8],
    side: &[i8],
    tick: &[i32],
    qty: &[i64],
    order_id: &[i64],
    buy_id: &[i64],
    sell_id: &[i64],
    active: &mut HashMap<i64, (i8, i32, i64, i32)>,
) {
    let kd = kind[j];
    let q = qty[j];
    if kd == KIND_ADD {
        let tk = tick[j];
        let oid = order_id[j];
        if tk > 0 && oid > 0 && q > 0 {
            active.insert(oid, (side[j], tk, q, j as i32));
        }
    } else if kd == KIND_CANCEL {
        let oid = order_id[j];
        if let Some(ent) = active.get_mut(&oid) {
            ent.2 -= q.min(ent.2);
            if ent.2 <= 0 {
                active.remove(&oid);
            }
        }
    } else if kd == KIND_FILL {
        let b_oid = buy_id[j];
        if b_oid > 0 {
            if let Some(ent) = active.get_mut(&b_oid) {
                ent.2 -= q.min(ent.2);
                if ent.2 <= 0 {
                    active.remove(&b_oid);
                }
            }
        }
        let s_oid = sell_id[j];
        if s_oid > 0 && s_oid != b_oid {
            if let Some(ent) = active.get_mut(&s_oid) {
                ent.2 -= q.min(ent.2);
                if ent.2 <= 0 {
                    active.remove(&s_oid);
                }
            }
        }
    }
}

fn reconstruct_l3_into(
    view: &TapeQueryView,
    target_idx: usize,
    active: &mut HashMap<i64, (i8, i32, i64, i32)>,
    capture_prev_at: Option<usize>,
    prev_bids: &mut HashMap<i32, i64>,
    prev_asks: &mut HashMap<i32, i64>,
) -> bool {
    if view.n == 0 {
        active.clear();
        return false;
    }
    let idx = target_idx.min(view.n - 1);
    let max_cp = if view.l3_offsets_len >= 2 { view.l3_offsets_len - 2 } else { 0 };
    let cp_idx = (idx / L3_STRIDE).min(max_cp);
    load_l3_checkpoint(view, cp_idx, active);

    let start_j = cp_idx * L3_STRIDE;
    let kind = unsafe { slice::from_raw_parts(view.kind, view.n) };
    let side = unsafe { slice::from_raw_parts(view.side, view.n) };
    let tick = unsafe { slice::from_raw_parts(view.tick, view.n) };
    let qty = unsafe { slice::from_raw_parts(view.qty, view.n) };
    let order_id = unsafe { slice::from_raw_parts(view.order_id, view.n) };
    let buy_id = unsafe { slice::from_raw_parts(view.buy_id, view.n) };
    let sell_id = unsafe { slice::from_raw_parts(view.sell_id, view.n) };

    // Optional price-cage release log synchronized by event index for zero-loss checkpoint replay
    let has_cage_rel = view.cage_rel_len > 0 && !view.cage_rel_ev_idx.is_null();
    let cr_ev = if has_cage_rel { unsafe { slice::from_raw_parts(view.cage_rel_ev_idx, view.cage_rel_len) } } else { &[] };
    let cr_oid = if has_cage_rel { unsafe { slice::from_raw_parts(view.cage_rel_oid, view.cage_rel_len) } } else { &[] };
    let cr_sd = if has_cage_rel { unsafe { slice::from_raw_parts(view.cage_rel_side, view.cage_rel_len) } } else { &[] };
    let cr_tk = if has_cage_rel { unsafe { slice::from_raw_parts(view.cage_rel_tick, view.cage_rel_len) } } else { &[] };
    let cr_qy = if has_cage_rel { unsafe { slice::from_raw_parts(view.cage_rel_qty, view.cage_rel_len) } } else { &[] };
    let cr_sq = if has_cage_rel { unsafe { slice::from_raw_parts(view.cage_rel_enter_seq, view.cage_rel_len) } } else { &[] };
    let mut cr_ptr = if has_cage_rel { cr_ev.partition_point(|&x| (x as usize) < start_j) } else { 0 };

    let mut captured_prev = false;
    for j in start_j..=idx {
        apply_l3_event(j, kind, side, tick, qty, order_id, buy_id, sell_id, active);
        while cr_ptr < cr_ev.len() && (cr_ev[cr_ptr] as usize) == j {
            if cr_qy[cr_ptr] > 0 && cr_tk[cr_ptr] > 0 {
                active.insert(cr_oid[cr_ptr], (cr_sd[cr_ptr], cr_tk[cr_ptr], cr_qy[cr_ptr], cr_sq[cr_ptr]));
            }
            cr_ptr += 1;
        }
        if let Some(p_idx) = capture_prev_at {
            if j == p_idx {
                prev_bids.clear();
                prev_asks.clear();
                for (_, &(sd, tk, q, _)) in active.iter() {
                    if q > 0 {
                        if sd == BID {
                            *prev_bids.entry(tk).or_insert(0) += q;
                        } else {
                            *prev_asks.entry(tk).or_insert(0) += q;
                        }
                    }
                }
                captured_prev = true;
            }
        }
    }
    captured_prev
}

/// Fast native Rust L3 FIFO top-K book + bricks + ghost delta reconstruction.
#[no_mangle]
pub unsafe extern "C" fn ta_reconstruct_book_l3(
    view_ptr: *const TapeQueryView,
    event_idx: i32,
    prev_event_idx: i32,
    depth: u32,
    max_bricks: u32,
    levels_out: *mut BookLevelOut,
    bricks_out: *mut BookBrickOut,
    out_n_levels: *mut u32,
    out_n_bricks: *mut u32,
) {
    let view = &*view_ptr;
    *out_n_levels = 0;
    *out_n_bricks = 0;
    if view.n == 0 || event_idx < 0 {
        return;
    }
    let idx = (event_idx as usize).min(view.n - 1);
    let has_prev = prev_event_idx >= 0;
    let prev_idx_u = if has_prev { (prev_event_idx as usize).min(view.n - 1) } else { 0 };
    let cap_in_pass = if has_prev && prev_idx_u <= idx { Some(prev_idx_u) } else { None };

    let mut active: HashMap<i64, (i8, i32, i64, i32)> = HashMap::with_capacity(2048);
    let mut prev_bids: HashMap<i32, i64> = HashMap::new();
    let mut prev_asks: HashMap<i32, i64> = HashMap::new();

    let captured = reconstruct_l3_into(view, idx, &mut active, cap_in_pass, &mut prev_bids, &mut prev_asks);
    if has_prev && !captured {
        let mut prev_active: HashMap<i64, (i8, i32, i64, i32)> = HashMap::with_capacity(2048);
        reconstruct_l3_into(view, prev_idx_u, &mut prev_active, None, &mut prev_bids, &mut prev_asks);
        prev_bids.clear();
        prev_asks.clear();
        for (_, &(sd, tk, q, _)) in prev_active.iter() {
            if q > 0 {
                if sd == BID {
                    *prev_bids.entry(tk).or_insert(0) += q;
                } else {
                    *prev_asks.entry(tk).or_insert(0) += q;
                }
            }
        }
    }

    let mut bid_groups: BTreeMap<i32, (i64, Vec<(i32, i64, i64)>)> = BTreeMap::new();
    let mut ask_groups: BTreeMap<i32, (i64, Vec<(i32, i64, i64)>)> = BTreeMap::new();
    for (&oid, &(sd, tk, q, eseq)) in active.iter() {
        if q <= 0 {
            continue;
        }
        let grp = if sd == BID {
            bid_groups.entry(tk).or_insert_with(|| (0, Vec::new()))
        } else {
            ask_groups.entry(tk).or_insert_with(|| (0, Vec::new()))
        };
        grp.0 += q;
        grp.1.push((eseq, oid, q));
    }

    let d_lim = (depth as usize).max(1);
    let mb = (max_bricks as usize).max(1);
    let lvls = slice::from_raw_parts_mut(levels_out, d_lim * 2);
    let brks = slice::from_raw_parts_mut(bricks_out, d_lim * 2 * mb);
    let mut lvl_w = 0usize;
    let mut brk_w = 0usize;

    let mut emit_level = |sd: i8, rank: u32, tk: i32, tot: i64, mut orders: Vec<(i32, i64, i64)>, prev_map: &HashMap<i32, i64>| {
        orders.sort_unstable_by_key(|x| x.0);
        let prev_q = if has_prev { *prev_map.get(&tk).unwrap_or(&0) } else { tot };
        let b_start = brk_w;
        let big_th = (tot as f64 * 0.25).max(15.0);
        if orders.len() <= mb {
            for (pos, &(eseq, oid, q)) in orders.iter().enumerate() {
                brks[brk_w] = BookBrickOut {
                    order_id: oid,
                    qty: q,
                    rank: (pos + 1) as u32,
                    enter_seq: eseq,
                    order_count: 1,
                    is_big: if (q as f64) >= big_th { 1 } else { 0 },
                    is_aggregated: 0,
                };
                brk_w += 1;
            }
        } else {
            let head_n = mb - 1;
            for (pos, &(eseq, oid, q)) in orders[..head_n].iter().enumerate() {
                brks[brk_w] = BookBrickOut {
                    order_id: oid,
                    qty: q,
                    rank: (pos + 1) as u32,
                    enter_seq: eseq,
                    order_count: 1,
                    is_big: if (q as f64) >= big_th { 1 } else { 0 },
                    is_aggregated: 0,
                };
                brk_w += 1;
            }
            let tail = &orders[head_n..];
            let tail_sum: i64 = tail.iter().map(|x| x.2).sum();
            brks[brk_w] = BookBrickOut {
                order_id: 0,
                qty: tail_sum,
                rank: mb as u32,
                enter_seq: tail[0].0,
                order_count: tail.len() as u32,
                is_big: 0,
                is_aggregated: 1,
            };
            brk_w += 1;
        }
        lvls[lvl_w] = BookLevelOut {
            side: sd,
            level: rank,
            tick: tk,
            qty: tot,
            prev_qty: prev_q,
            delta: tot - prev_q,
            order_count: orders.len() as u32,
            brick_offset: b_start as u32,
            brick_count: (brk_w - b_start) as u32,
        };
        lvl_w += 1;
    };

    for (i, (&tk, (tot, orders))) in ask_groups.iter().take(d_lim).enumerate() {
        emit_level(ASK, (i + 1) as u32, tk, *tot, orders.clone(), &prev_asks);
    }
    for (i, (&tk, (tot, orders))) in bid_groups.iter().rev().take(d_lim).enumerate() {
        emit_level(BID, (i + 1) as u32, tk, *tot, orders.clone(), &prev_bids);
    }
    *out_n_levels = lvl_w as u32;
    *out_n_bricks = brk_w as u32;
}

// =========================================================================
// 2. Native Rust 1s Pyramid Merger + Tight Bounds + WebGL2 RG8 Encoder
// =========================================================================

#[repr(C)]
pub struct PyramidQueryView {
    pub n_seconds: usize,
    pub data_len: usize,
    pub sec_offsets: *const i32,
    pub side: *const i8,
    pub tick: *const i32,
    pub tw_area: *const f64,
    pub peak_qty: *const i64,
    pub last_qty: *const i64,
    pub add_qty: *const i64,
    pub fill_qty: *const i64,
    pub cancel_qty: *const i64,
}

pub struct Rg8FrameOut {
    pub low_tick: i32,
    pub high_tick: i32,
    pub price_bin_ticks: i32,
    pub width: u32,
    pub height: u32,
    pub tex: Vec<u8>,
}

#[repr(C)]
pub struct Rg8MetaOut {
    pub low_tick: i32,
    pub high_tick: i32,
    pub price_bin_ticks: i32,
    pub width: u32,
    pub height: u32,
    pub byte_len: usize,
}

#[inline]
fn choose_price_bin_ticks(raw_span: i32, min_bin_ticks: i32) -> i32 {
    let base = min_bin_ticks.max(1);
    if base > 1 {
        const MULTS: [i32; 10] = [1, 2, 4, 5, 10, 20, 40, 50, 100, 200];
        for &m in &MULTS {
            let st = base.saturating_mul(m);
            if (raw_span + st - 1) / st <= 800 {
                return st;
            }
        }
        let need = ((raw_span + 799) / 800).max(base);
        return ((need + base - 1) / base) * base;
    }
    if raw_span <= 800 {
        return 1;
    }
    const STEPS: [i32; 13] = [1, 2, 5, 10, 20, 25, 50, 100, 200, 500, 1000, 2000, 5000];
    for &st in &STEPS {
        if (raw_span + st - 1) / st <= 800 {
            return st;
        }
    }
    ((raw_span + 799) / 800).max(5000)
}

/// Merge 1s pyramid CSR across requested [s0, s1) columns and encode WebGL2 RG8 texture in native Rust.
#[no_mangle]
pub unsafe extern "C" fn ta_pyramid_frame_rg8(
    pyr_ptr: *const PyramidQueryView,
    n_cols: usize,
    col_s0: *const i32,
    col_s1: *const i32,
    col_b1_tick: *const i32,
    col_a1_tick: *const i32,
    agg_mode: u8, // 0=tw_avg, 1=max, 2=last
    log_cap: f64,
    min_bin_ticks: i32,
    out_add: *mut i64,
    out_fill: *mut i64,
    out_cancel: *mut i64,
) -> *mut Rg8FrameOut {
    let pyr = &*pyr_ptr;
    let s0_arr = slice::from_raw_parts(col_s0, n_cols);
    let s1_arr = slice::from_raw_parts(col_s1, n_cols);
    let b1_arr = slice::from_raw_parts(col_b1_tick, n_cols);
    let a1_arr = slice::from_raw_parts(col_a1_tick, n_cols);
    let o_add = slice::from_raw_parts_mut(out_add, n_cols);
    let o_fill = slice::from_raw_parts_mut(out_fill, n_cols);
    let o_can = slice::from_raw_parts_mut(out_cancel, n_cols);

    let sec_off = slice::from_raw_parts(pyr.sec_offsets, pyr.n_seconds + 1);
    let p_side = slice::from_raw_parts(pyr.side, pyr.data_len);
    let p_tick = slice::from_raw_parts(pyr.tick, pyr.data_len);
    let p_area = slice::from_raw_parts(pyr.tw_area, pyr.data_len);
    let p_pk = slice::from_raw_parts(pyr.peak_qty, pyr.data_len);
    let p_last = slice::from_raw_parts(pyr.last_qty, pyr.data_len);
    let p_add = slice::from_raw_parts(pyr.add_qty, pyr.data_len);
    let p_fill = slice::from_raw_parts(pyr.fill_qty, pyr.data_len);
    let p_can = slice::from_raw_parts(pyr.cancel_qty, pyr.data_len);

    // Flat sparse storage of merged (col_idx, side, tick, value)
    let mut col_offsets: Vec<usize> = Vec::with_capacity(n_cols + 1);
    col_offsets.push(0);
    let mut flat_cells: Vec<(i8, i32, f64)> = Vec::with_capacity(n_cols * 32);
    let mut scratch: HashMap<(i8, i32), (f64, i64, i64)> = HashMap::with_capacity(96);
    let mut b_ticks: Vec<i32> = Vec::with_capacity(48);
    let mut a_ticks: Vec<i32> = Vec::with_capacity(48);

    let mut low_tick: i32 = i32::MAX;
    let mut high_tick: i32 = i32::MIN;

    for c in 0..n_cols {
        scratch.clear();
        b_ticks.clear();
        a_ticks.clear();
        let s0 = (s0_arr[c].max(0) as usize).min(pyr.n_seconds.saturating_sub(1));
        let s1 = (s1_arr[c].max((s0 + 1) as i32) as usize).min(pyr.n_seconds);
        let off0 = sec_off[s0] as usize;
        let off1 = sec_off[s1] as usize;

        let mut t_add: i64 = 0;
        let mut t_fill: i64 = 0;
        let mut t_can: i64 = 0;

        for j in off0..off1 {
            let key = (p_side[j], p_tick[j]);
            let ent = scratch.entry(key).or_insert((0.0, 0, 0));
            ent.0 += p_area[j];
            if p_pk[j] > ent.1 {
                ent.1 = p_pk[j];
            }
            ent.2 = p_last[j];
            t_add += p_add[j];
            t_fill += p_fill[j];
            t_can += p_can[j];
        }
        o_add[c] = t_add;
        o_fill[c] = t_fill;
        o_can[c] = t_can;

        let span_us = ((s1 - s0) as f64) * (SECOND as f64);
        for (&(sd, tk), &(area_v, pk_v, last_v)) in scratch.iter() {
            let val = match agg_mode {
                0 => area_v / span_us,
                1 => pk_v as f64,
                _ => last_v as f64,
            };
            if val > 0.0 {
                flat_cells.push((sd, tk, val));
                if sd == BID {
                    b_ticks.push(tk);
                } else {
                    a_ticks.push(tk);
                }
            }
        }
        col_offsets.push(flat_cells.len());

        // Focus Y-axis on top 12 bids & top 12 asks + best quotes
        b_ticks.sort_unstable_by(|x, y| y.cmp(x));
        a_ticks.sort_unstable();
        for &tk in b_ticks.iter().take(12).chain(a_ticks.iter().take(12)) {
            if tk < low_tick {
                low_tick = tk;
            }
            if tk > high_tick {
                high_tick = tk;
            }
        }
        for tk in [b1_arr[c], a1_arr[c]] {
            if tk > 0 {
                if tk < low_tick {
                    low_tick = tk;
                }
                if tk > high_tick {
                    high_tick = tk;
                }
            }
        }
    }

    if low_tick > high_tick || low_tick == i32::MAX {
        low_tick = 100;
        high_tick = 120;
    } else {
        let min_margin = (min_bin_ticks.max(1) * 2) as f64;
        let margin = (((high_tick - low_tick) as f64) * 0.08).ceil().max(min_margin) as i32;
        low_tick = (low_tick - margin).max(1);
        high_tick += margin;
    }

    let raw_span = (high_tick - low_tick + 1).max(1);
    let bin_ticks = choose_price_bin_ticks(raw_span, min_bin_ticks);
    if bin_ticks > 1 {
        low_tick = (low_tick / bin_ticks) * bin_ticks;
        high_tick = ((high_tick + bin_ticks - 1) / bin_ticks) * bin_ticks;
    }
    let n_bins = (((high_tick - low_tick) / bin_ticks) + 1).max(1) as usize;
    let mut tex = vec![0u8; n_bins * n_cols * 2];

    if bin_ticks == 1 {
        let inv_log = 255.0 / log_cap.max(1.0);
        for c in 0..n_cols {
            let a = col_offsets[c];
            let b = col_offsets[c + 1];
            for &(sd, tk, qty) in &flat_cells[a..b] {
                if tk < low_tick || tk > high_tick || qty <= 0.0 {
                    continue;
                }
                let y = (tk - low_tick) as usize;
                let idx = (y * n_cols + c) * 2;
                let mut val = (qty.ln_1p() * inv_log).min(255.0) as u8;
                if val == 0 {
                    val = 1;
                }
                let side_code: u8 = if sd == ASK { 255 } else { 1 };
                let prev_g = tex[idx + 1];
                if prev_g == 0 {
                    tex[idx] = val;
                    tex[idx + 1] = side_code;
                } else {
                    if val > tex[idx] {
                        tex[idx] = val;
                    }
                    if prev_g != side_code {
                        tex[idx + 1] = 128;
                    }
                }
            }
        }
    } else {
        // Dynamic price binning: sum same-side liquidity inside each price bin so walls stay crisp on wide-range Crypto!
        let mut bin_sums: Vec<(f64, f64)> = vec![(0.0, 0.0); n_bins * n_cols];
        let mut max_bin_qty: f64 = 0.0;
        for c in 0..n_cols {
            let a = col_offsets[c];
            let b = col_offsets[c + 1];
            for &(sd, tk, qty) in &flat_cells[a..b] {
                if tk < low_tick || tk > high_tick || qty <= 0.0 {
                    continue;
                }
                let y = ((tk - low_tick) / bin_ticks) as usize;
                if y >= n_bins {
                    continue;
                }
                let slot = &mut bin_sums[y * n_cols + c];
                if sd == BID {
                    slot.0 += qty;
                    if slot.0 > max_bin_qty {
                        max_bin_qty = slot.0;
                    }
                } else {
                    slot.1 += qty;
                    if slot.1 > max_bin_qty {
                        max_bin_qty = slot.1;
                    }
                }
            }
        }
        let eff_log_cap = max_bin_qty.ln_1p().max(log_cap).max(1.0);
        let inv_log = 255.0 / eff_log_cap;
        for cell_i in 0..(n_bins * n_cols) {
            let (bq, aq) = bin_sums[cell_i];
            if bq <= 0.0 && aq <= 0.0 {
                continue;
            }
            let dom = bq.max(aq);
            let mut val = (dom.ln_1p() * inv_log).min(255.0) as u8;
            if val == 0 {
                val = 1;
            }
            let side_code: u8 = if bq > 0.0 && aq > 0.0 {
                128
            } else if aq > 0.0 {
                255
            } else {
                1
            };
            tex[cell_i * 2] = val;
            tex[cell_i * 2 + 1] = side_code;
        }
    }

    Box::into_raw(Box::new(Rg8FrameOut {
        low_tick,
        high_tick,
        price_bin_ticks: bin_ticks,
        width: n_cols as u32,
        height: n_bins as u32,
        tex,
    }))
}

#[no_mangle]
pub unsafe extern "C" fn ta_rg8_meta(ptr: *const Rg8FrameOut, out: *mut Rg8MetaOut) {
    let r = &*ptr;
    *out = Rg8MetaOut {
        low_tick: r.low_tick,
        high_tick: r.high_tick,
        price_bin_ticks: r.price_bin_ticks,
        width: r.width,
        height: r.height,
        byte_len: r.tex.len(),
    };
}

#[no_mangle]
pub unsafe extern "C" fn ta_rg8_copy(ptr: *const Rg8FrameOut, dst: *mut u8) {
    let r = &*ptr;
    if !r.tex.is_empty() {
        std::ptr::copy_nonoverlapping(r.tex.as_ptr(), dst, r.tex.len());
    }
}

#[no_mangle]
pub unsafe extern "C" fn ta_rg8_free(ptr: *mut Rg8FrameOut) {
    if !ptr.is_null() {
        drop(Box::from_raw(ptr));
    }
}

// =========================================================================
// 3. Native Rust L3 FIFO Maker v2 + Cancel-Race + Chase + A-Share Fee Model
// =========================================================================

#[repr(C)]
pub struct MakerSimConfig {
    pub horizon_s: i32,
    pub latency_ms: i32,
    pub sim_qty: i64,
    pub max_wait_ms: i64,
    pub cancel_latency_ms: i64,
    pub chase_on_timeout: u8,
    pub exit_mode: u8,              // 0=taker_sweep, 1=maker_passive (with timeout sweep fallback)
    pub allow_anon_queue_decay: u8, // 0=L3 ITCH (Type 5 pid==0 hidden fills do NOT drain visible q_ahead); 1=allow
    pub exit_max_wait_ms: i64,      // Passive exit queue timeout for exit_mode==1
    pub maker_fee_bps: f64,         // May be negative (e.g. -0.20bp NASDAQ rebate)
    pub taker_fee_bps: f64,
    pub stamp_duty_bps: f64,
    pub lunch_fold_us: i64,         // > 0 for CN_ASHARE lunch break isolation
}

#[repr(C)]
#[derive(Default)]
pub struct MakerSimOut {
    pub simulated_signals: u32,
    pub executed_signals: u32,
    pub filled_passive: u32,
    pub filled_cancel_race: u32,
    pub filled_partial_only: u32,
    pub filled_partial_chase: u32,
    pub filled_chase_only: u32,
    pub unfilled: u32,
    pub maker_exit_passive_count: u32,
    pub avg_wait_ms: f64,
    pub avg_queue_ahead: f64,
    pub avg_fill_ratio: f64,
    pub total_filled_weight: f64,
    pub total_hybrid_weight: f64,
    pub maker_mid_bps: f64,
    pub maker_gross_bps: f64,
    pub maker_after_fee_bps: f64,
    pub expected_maker_after_fee_bps: f64,
    pub hybrid_after_fee_bps: f64,
    pub adverse_sel_1s_bps: f64,
    pub adverse_sel_5s_bps: f64,
    pub round_trip_cost_bps: f64,
    pub taker_rt_cost_bps: f64,
    pub avg_exit_slip_bps: f64,
}

#[inline]
fn upper_bound_i64(arr: &[i64], val: i64) -> usize {
    arr.partition_point(|&x| x <= val)
}

#[inline]
fn quote_at_us(
    ts_all: &[i64],
    b1_arr: &[i32],
    a1_arr: &[i32],
    mid_arr: &[f64],
    t_us: i64,
    px_scale: f64,
) -> (f64, f64, f64) {
    let pos = upper_bound_i64(ts_all, t_us);
    if pos == 0 {
        return (0.0, 0.0, 0.0);
    }
    let i = (pos - 1).min(ts_all.len() - 1);
    let b1 = (b1_arr[i] as f64) / px_scale;
    let a1 = (a1_arr[i] as f64) / px_scale;
    let m = if mid_arr[i] > 0.0 {
        mid_arr[i] / px_scale
    } else if b1 > 0.0 && a1 > 0.0 && a1 > b1 {
        (b1 + a1) * 0.5
    } else {
        0.0
    };
    (b1, a1, m)
}

/// Compute volume-weighted taker sweep price across resting L3 book levels at `t_us`.
/// `book_side` = BID when selling into bids (long exit / short chase), ASK when buying into asks.
/// Returns (vwap_px, bbo_px, extra_slip_bps).
fn sweep_book_price_at(
    view: &TapeQueryView,
    ts_all: &[i64],
    t_us: i64,
    book_side: i8,
    qty_needed: i64,
    px_scale: f64,
    scratch_active: &mut HashMap<i64, (i8, i32, i64, i32)>,
    dummy_b: &mut HashMap<i32, i64>,
    dummy_a: &mut HashMap<i32, i64>,
) -> (f64, f64, f64) {
    if qty_needed <= 0 {
        return (0.0, 0.0, 0.0);
    }
    let pos = upper_bound_i64(ts_all, t_us);
    if pos == 0 {
        return (0.0, 0.0, 0.0);
    }
    let idx = (pos - 1).min(ts_all.len() - 1);
    reconstruct_l3_into(view, idx, scratch_active, None, dummy_b, dummy_a);
    let mut lvls: BTreeMap<i32, i64> = BTreeMap::new();
    for (_, &(sd, tk, q, _)) in scratch_active.iter() {
        if sd == book_side && tk > 0 && q > 0 {
            *lvls.entry(tk).or_insert(0) += q;
        }
    }
    if lvls.is_empty() {
        return (0.0, 0.0, 0.0);
    }
    let mut rem = qty_needed;
    let mut notional = 0.0f64;
    let mut bbo_tk: i32 = 0;
    let mut last_tk: i32 = 0;
    if book_side == BID {
        for (&tk, &q) in lvls.iter().rev() {
            if bbo_tk == 0 {
                bbo_tk = tk;
            }
            last_tk = tk;
            let take = rem.min(q);
            notional += (tk as f64) * (take as f64);
            rem -= take;
            if rem <= 0 {
                break;
            }
        }
        if rem > 0 {
            // Exhausted visible book: penalize residual by 2 ticks beyond worst resting bid
            let pen_tk = (last_tk - 2).max(1);
            notional += (pen_tk as f64) * (rem as f64);
        }
    } else {
        for (&tk, &q) in lvls.iter() {
            if bbo_tk == 0 {
                bbo_tk = tk;
            }
            last_tk = tk;
            let take = rem.min(q);
            notional += (tk as f64) * (take as f64);
            rem -= take;
            if rem <= 0 {
                break;
            }
        }
        if rem > 0 {
            let pen_tk = last_tk + 2;
            notional += (pen_tk as f64) * (rem as f64);
        }
    }
    let vw_px = (notional / (qty_needed as f64)) / px_scale;
    let bbo_px = (bbo_tk as f64) / px_scale;
    let slip_bps = if bbo_px > 0.0 {
        let adverse = if book_side == BID {
            (bbo_px - vw_px) / bbo_px
        } else {
            (vw_px - bbo_px) / bbo_px
        };
        (adverse * 10_000.0).max(0.0)
    } else {
        0.0
    };
    (vw_px, bbo_px, slip_bps)
}

/// Simulate a single passive FIFO limit order resting at BBO from `t_arr` until `t_cancel_done`.
/// Returns (filled_qty, vw_fill_ts, is_cancel_race, limit_tk, q_ahead_initial).
#[allow(clippy::too_many_arguments)]
fn run_passive_fifo_order(
    view: &TapeQueryView,
    ts_all: &[i64],
    kinds: &[u8],
    ticks: &[i32],
    qtys: &[i64],
    oids: &[i64],
    buy_ids: &[i64],
    sell_ids: &[i64],
    b1_arr: &[i32],
    a1_arr: &[i32],
    t_arr: i64,
    t_deadline: i64,
    t_cancel_done: i64,
    my_side: i8,
    order_qty: i64,
    allow_anon_decay: bool,
    active: &mut HashMap<i64, (i8, i32, i64, i32)>,
    ahead: &mut HashMap<i64, i64>,
    dummy_b: &mut HashMap<i32, i64>,
    dummy_a: &mut HashMap<i32, i64>,
) -> Option<(i64, i64, bool, i32, i64)> {
    let pos = upper_bound_i64(ts_all, t_arr);
    if pos == 0 || pos >= view.n {
        return None;
    }
    let arr_idx = pos - 1;
    let b1_now = b1_arr[arr_idx];
    let a1_now = a1_arr[arr_idx];
    if b1_now <= 0 || a1_now <= 0 || a1_now <= b1_now {
        return None;
    }
    let limit_tk = if my_side == BID { b1_now } else { a1_now };
    reconstruct_l3_into(view, arr_idx, active, None, dummy_b, dummy_a);
    ahead.clear();
    let mut q_ahead: i64 = 0;
    for (&a_oid, &(sd, tk, rem_q, _)) in active.iter() {
        if sd == my_side && tk == limit_tk && rem_q > 0 {
            ahead.insert(a_oid, rem_q);
            q_ahead += rem_q;
        }
    }
    let q_ahead_init = q_ahead;
    let end_idx = upper_bound_i64(ts_all, t_cancel_done).min(view.n);
    let mut rem_me = order_qty;
    let mut filled_qty: i64 = 0;
    let mut vw_fill_ts_acc = 0.0f64;
    let mut is_cancel_race = false;

    for j in (arr_idx + 1)..end_idx {
        let kd = kinds[j];
        let tk = ticks[j];
        let q = qtys[j];
        if kd == KIND_CANCEL {
            let oid = oids[j];
            if let Some(prev_q) = ahead.get_mut(&oid) {
                let actual = q.min(*prev_q);
                q_ahead -= actual;
                *prev_q -= actual;
                if *prev_q <= 0 {
                    ahead.remove(&oid);
                }
            }
        } else if kd == KIND_FILL {
            if tk > 0 && ((my_side == BID && tk < limit_tk) || (my_side == ASK && tk > limit_tk)) {
                let take = rem_me;
                filled_qty += take;
                vw_fill_ts_acc += (ts_all[j] as f64) * (take as f64);
                is_cancel_race = ts_all[j] > t_deadline;
                break;
            }
            if tk == limit_tk {
                let p_oid = if my_side == BID { buy_ids[j] } else { sell_ids[j] };
                if let Some(prev_q) = ahead.get_mut(&p_oid) {
                    let actual = q.min(*prev_q);
                    q_ahead -= actual;
                    *prev_q -= actual;
                    if *prev_q <= 0 {
                        ahead.remove(&p_oid);
                    }
                } else if q_ahead <= 0 && (p_oid > 0 || allow_anon_decay) {
                    let take = q.min(rem_me);
                    filled_qty += take;
                    vw_fill_ts_acc += (ts_all[j] as f64) * (take as f64);
                    rem_me -= take;
                    if rem_me <= 0 {
                        is_cancel_race = ts_all[j] > t_deadline;
                        break;
                    }
                } else if p_oid == 0 && allow_anon_decay {
                    let take_a = q.min(q_ahead);
                    q_ahead -= take_a;
                    let overflow = q - take_a;
                    if overflow > 0 {
                        let take = overflow.min(rem_me);
                        filled_qty += take;
                        vw_fill_ts_acc += (ts_all[j] as f64) * (take as f64);
                        rem_me -= take;
                        if rem_me <= 0 {
                            is_cancel_race = ts_all[j] > t_deadline;
                            break;
                        }
                    }
                }
            }
        }
    }
    let vw_ts = if filled_qty > 0 {
        (vw_fill_ts_acc / (filled_qty as f64)).round() as i64
    } else {
        t_cancel_done
    };
    Some((filled_qty, vw_ts, is_cancel_race, limit_tk, q_ahead_init))
}

/// Native Rust L3 FIFO Maker v2 Simulator (v0.9):
/// - Full price_scale support (100, 1000 ETF, 10000 altcoins)
/// - Strict Type 5 hidden fill separation (`allow_anon_queue_decay == 0` on NASDAQ ITCH)
/// - Supports BOTH `taker_sweep` (0) AND `maker_passive` (1, Maker-to-Maker with timeout fallback)
/// - Exact mutually exclusive outcome breakdown + total filled notional weight + expected value per signal
#[no_mangle]
pub unsafe extern "C" fn ta_simulate_maker_v2(
    view_ptr: *const TapeQueryView,
    n_sigs: usize,
    sig_ts_ptr: *const i64,
    sig_dir_ptr: *const i8,
    cfg_ptr: *const MakerSimConfig,
    out_ptr: *mut MakerSimOut,
) {
    let view = &*view_ptr;
    let cfg = &*cfg_ptr;
    let mut out = MakerSimOut::default();
    let px_scale = if view.price_scale > 0 { view.price_scale as f64 } else { 100.0 };
    let maker_taker_rt = cfg.maker_fee_bps + cfg.taker_fee_bps.max(0.0) + cfg.stamp_duty_bps.max(0.0);
    let maker_maker_rt = 2.0 * cfg.maker_fee_bps + cfg.stamp_duty_bps.max(0.0);
    let taker_rt_cost = 2.0 * cfg.taker_fee_bps.max(0.0) + cfg.stamp_duty_bps.max(0.0);
    out.round_trip_cost_bps = if cfg.exit_mode == 1 { maker_maker_rt } else { maker_taker_rt };
    out.taker_rt_cost_bps = taker_rt_cost;

    if view.n == 0 || n_sigs == 0 {
        *out_ptr = out;
        return;
    }

    let ts_all = slice::from_raw_parts(view.ts_us, view.n);
    let kinds = slice::from_raw_parts(view.kind, view.n);
    let ticks = slice::from_raw_parts(view.tick, view.n);
    let qtys = slice::from_raw_parts(view.qty, view.n);
    let oids = slice::from_raw_parts(view.order_id, view.n);
    let buy_ids = slice::from_raw_parts(view.buy_id, view.n);
    let sell_ids = slice::from_raw_parts(view.sell_id, view.n);
    let b1_arr = slice::from_raw_parts(view.best_bid_tick, view.n);
    let a1_arr = slice::from_raw_parts(view.best_ask_tick, view.n);
    let mid_arr = slice::from_raw_parts(view.mid_tick, view.n);

    let sig_ts = slice::from_raw_parts(sig_ts_ptr, n_sigs);
    let sig_dir = slice::from_raw_parts(sig_dir_ptr, n_sigs);

    let mut active: HashMap<i64, (i8, i32, i64, i32)> = HashMap::with_capacity(2048);
    let mut exit_active: HashMap<i64, (i8, i32, i64, i32)> = HashMap::with_capacity(2048);
    let mut ahead: HashMap<i64, i64> = HashMap::with_capacity(64);
    let mut exit_ahead: HashMap<i64, i64> = HashMap::with_capacity(64);
    let mut dummy_b: HashMap<i32, i64> = HashMap::new();
    let mut dummy_a: HashMap<i32, i64> = HashMap::new();

    let mut sum_wait_ms = 0.0f64;
    let mut sum_q_ahead = 0.0f64;
    let mut cnt_q_ahead = 0u32;
    let mut sum_fill_ratio = 0.0f64;
    let mut cnt_any_maker = 0u32;

    let mut sum_maker_mid = 0.0f64;
    let mut sum_maker_gross = 0.0f64;
    let mut sum_maker_after = 0.0f64;
    let mut sum_maker_w = 0.0f64;
    let mut sum_exit_slip = 0.0f64;

    let mut sum_hybrid_after = 0.0f64;
    let mut sum_hybrid_w = 0.0f64;

    let mut sum_adv1 = 0.0f64;
    let mut sum_adv1_w = 0.0f64;
    let mut sum_adv5 = 0.0f64;
    let mut sum_adv5_w = 0.0f64;

    let sim_qty = cfg.sim_qty.max(1);
    let lat_us = (cfg.latency_ms.max(0) as i64) * 1_000;
    let max_wait_us = cfg.max_wait_ms.max(100) * 1_000;
    let cancel_lat_us = cfg.cancel_latency_ms.max(0) * 1_000;
    let hor_us = (cfg.horizon_s.max(1) as i64) * SECOND;
    let exit_wait_us = if cfg.exit_mode == 1 {
        cfg.exit_max_wait_ms.max(500) * 1_000
    } else {
        0
    };
    let lunch_u = cfg.lunch_fold_us.max(0);
    let allow_anon = cfg.allow_anon_queue_decay != 0;

    let crosses_lunch = |t0: i64, t1: i64| -> bool { lunch_u > 0 && t0 <= lunch_u && t1 >= lunch_u };

    for s_i in 0..n_sigs {
        let t_sig = sig_ts[s_i];
        let s_dir = sig_dir[s_i] as f64;
        if s_dir == 0.0 {
            continue;
        }
        let t_arr = t_sig + lat_us;
        let t_deadline = t_arr + max_wait_us;
        let t_cancel_done = t_deadline + cancel_lat_us;
        if crosses_lunch(t_sig, t_cancel_done + hor_us + exit_wait_us + cancel_lat_us) {
            continue;
        }

        let my_side = if s_dir > 0.0 { BID } else { ASK };
        let Some((filled_qty, vw_fill_ts, is_cancel_race, limit_tk, q_ahead_init)) = run_passive_fifo_order(
            view,
            ts_all,
            kinds,
            ticks,
            qtys,
            oids,
            buy_ids,
            sell_ids,
            b1_arr,
            a1_arr,
            t_arr,
            t_deadline,
            t_cancel_done,
            my_side,
            sim_qty,
            allow_anon,
            &mut active,
            &mut ahead,
            &mut dummy_b,
            &mut dummy_a,
        ) else {
            continue;
        };

        out.simulated_signals += 1;
        sum_q_ahead += q_ahead_init as f64;
        cnt_q_ahead += 1;

        let rem_me = (sim_qty - filled_qty).max(0);
        let exit_book_side = if s_dir > 0.0 { BID } else { ASK };
        let exit_passive_side = if s_dir > 0.0 { ASK } else { BID };
        let entry_book_side = if s_dir > 0.0 { ASK } else { BID };

        if filled_qty > 0 {
            let fill_ratio = (filled_qty as f64) / (sim_qty as f64);
            cnt_any_maker += 1;
            sum_fill_ratio += fill_ratio;
            sum_wait_ms += ((vw_fill_ts - t_arr).max(0) as f64) / 1_000.0;

            let limit_px = (limit_tk as f64) / px_scale;
            let t_exit_start = vw_fill_ts + hor_us;
            let (_, _, mid_ex) = quote_at_us(ts_all, b1_arr, a1_arr, mid_arr, t_exit_start, px_scale);
            let (_, _, mid_1s) = quote_at_us(ts_all, b1_arr, a1_arr, mid_arr, vw_fill_ts + SECOND, px_scale);
            let (_, _, mid_5s) = quote_at_us(ts_all, b1_arr, a1_arr, mid_arr, vw_fill_ts + 5 * SECOND, px_scale);

            // Exit pricing: either taker_sweep (0) or maker_passive with timeout fallback (1)
            let mut exit_px_eff = 0.0f64;
            let mut exit_slip = 0.0f64;
            let mut eff_rt_cost = maker_taker_rt;
            if cfg.exit_mode == 1 {
                let ex_dl = t_exit_start + exit_wait_us;
                let ex_cd = ex_dl + cancel_lat_us;
                if let Some((ex_pf, _, _, ex_lim_tk, _)) = run_passive_fifo_order(
                    view,
                    ts_all,
                    kinds,
                    ticks,
                    qtys,
                    oids,
                    buy_ids,
                    sell_ids,
                    b1_arr,
                    a1_arr,
                    t_exit_start,
                    ex_dl,
                    ex_cd,
                    exit_passive_side,
                    filled_qty,
                    allow_anon,
                    &mut exit_active,
                    &mut exit_ahead,
                    &mut dummy_b,
                    &mut dummy_a,
                ) {
                    let ex_rem = (filled_qty - ex_pf).max(0);
                    if ex_pf > 0 {
                        out.maker_exit_passive_count += 1;
                    }
                    let pass_px = (ex_lim_tk as f64) / px_scale;
                    if ex_rem == 0 {
                        exit_px_eff = pass_px;
                        eff_rt_cost = maker_maker_rt;
                    } else {
                        let (sw_px, _, sw_sl) = sweep_book_price_at(
                            view, ts_all, ex_cd, exit_book_side, ex_rem, px_scale, &mut exit_active, &mut dummy_b, &mut dummy_a,
                        );
                        if sw_px > 0.0 {
                            let pf_w = (ex_pf as f64) / (filled_qty as f64);
                            let sw_w = (ex_rem as f64) / (filled_qty as f64);
                            exit_px_eff = pf_w * pass_px + sw_w * sw_px;
                            exit_slip = sw_w * sw_sl;
                            eff_rt_cost = pf_w * maker_maker_rt + sw_w * maker_taker_rt;
                        }
                    }
                }
            }
            if exit_px_eff <= 0.0 {
                let (sw_px, _, sw_sl) = sweep_book_price_at(
                    view, ts_all, t_exit_start, exit_book_side, filled_qty, px_scale, &mut exit_active, &mut dummy_b, &mut dummy_a,
                );
                exit_px_eff = sw_px;
                exit_slip = sw_sl;
                eff_rt_cost = maker_taker_rt;
            }

            if mid_ex > 0.0 && exit_px_eff > 0.0 {
                let gross = ((exit_px_eff - limit_px) / limit_px) * 10_000.0 * s_dir;
                let mid_ret = ((mid_ex - limit_px) / limit_px) * 10_000.0 * s_dir;
                let net_after = gross - eff_rt_cost;
                sum_maker_mid += mid_ret * fill_ratio;
                sum_maker_gross += gross * fill_ratio;
                sum_maker_after += net_after * fill_ratio;
                sum_exit_slip += exit_slip * fill_ratio;
                sum_maker_w += fill_ratio;
                sum_hybrid_after += net_after * fill_ratio;
                sum_hybrid_w += fill_ratio;
            }
            if mid_1s > 0.0 && !crosses_lunch(vw_fill_ts, vw_fill_ts + SECOND) {
                sum_adv1 += (((mid_1s - limit_px) / limit_px) * 10_000.0 * s_dir) * fill_ratio;
                sum_adv1_w += fill_ratio;
            }
            if mid_5s > 0.0 && !crosses_lunch(vw_fill_ts, vw_fill_ts + 5 * SECOND) {
                sum_adv5 += (((mid_5s - limit_px) / limit_px) * 10_000.0 * s_dir) * fill_ratio;
                sum_adv5_w += fill_ratio;
            }

            // Classify mutually exclusive outcome bucket
            if rem_me <= 0 {
                if is_cancel_race {
                    out.filled_cancel_race += 1;
                } else {
                    out.filled_passive += 1;
                }
            } else if cfg.chase_on_timeout != 0 {
                let rem_ratio = (rem_me as f64) / (sim_qty as f64);
                let (entry_px, _, _) = sweep_book_price_at(
                    view, ts_all, t_cancel_done, entry_book_side, rem_me, px_scale, &mut exit_active, &mut dummy_b, &mut dummy_a,
                );
                let (ch_exit_px, _, _) = sweep_book_price_at(
                    view, ts_all, t_cancel_done + hor_us, exit_book_side, rem_me, px_scale, &mut exit_active, &mut dummy_b, &mut dummy_a,
                );
                if entry_px > 0.0 && ch_exit_px > 0.0 {
                    out.filled_partial_chase += 1;
                    let gross = ((ch_exit_px - entry_px) / entry_px) * 10_000.0 * s_dir;
                    sum_hybrid_after += (gross - taker_rt_cost) * rem_ratio;
                    sum_hybrid_w += rem_ratio;
                } else {
                    out.filled_partial_only += 1;
                }
            } else {
                out.filled_partial_only += 1;
            }
            out.executed_signals += 1;
        } else if cfg.chase_on_timeout != 0 {
            let (entry_px, _, _) = sweep_book_price_at(
                view, ts_all, t_cancel_done, entry_book_side, sim_qty, px_scale, &mut exit_active, &mut dummy_b, &mut dummy_a,
            );
            let (exit_px, _, _) = sweep_book_price_at(
                view, ts_all, t_cancel_done + hor_us, exit_book_side, sim_qty, px_scale, &mut exit_active, &mut dummy_b, &mut dummy_a,
            );
            if entry_px > 0.0 && exit_px > 0.0 {
                out.filled_chase_only += 1;
                out.executed_signals += 1;
                let gross = ((exit_px - entry_px) / entry_px) * 10_000.0 * s_dir;
                sum_hybrid_after += gross - taker_rt_cost;
                sum_hybrid_w += 1.0;
            } else {
                out.unfilled += 1;
            }
        } else {
            out.unfilled += 1;
        }
    }

    if cnt_any_maker > 0 {
        out.avg_wait_ms = sum_wait_ms / (cnt_any_maker as f64);
        out.avg_fill_ratio = sum_fill_ratio / (cnt_any_maker as f64);
    }
    if cnt_q_ahead > 0 {
        out.avg_queue_ahead = sum_q_ahead / (cnt_q_ahead as f64);
    }
    out.total_filled_weight = sum_maker_w;
    out.total_hybrid_weight = sum_hybrid_w;
    if sum_maker_w > 0.0 {
        out.maker_mid_bps = sum_maker_mid / sum_maker_w;
        out.maker_gross_bps = sum_maker_gross / sum_maker_w;
        out.maker_after_fee_bps = sum_maker_after / sum_maker_w;
        out.avg_exit_slip_bps = sum_exit_slip / sum_maker_w;
        if out.simulated_signals > 0 {
            out.expected_maker_after_fee_bps = sum_maker_after / (out.simulated_signals as f64);
        }
    }
    if sum_hybrid_w > 0.0 {
        out.hybrid_after_fee_bps = sum_hybrid_after / sum_hybrid_w;
    }
    if sum_adv1_w > 0.0 {
        out.adverse_sel_1s_bps = sum_adv1 / sum_adv1_w;
    }
    if sum_adv5_w > 0.0 {
        out.adverse_sel_5s_bps = sum_adv5 / sum_adv5_w;
    }
    *out_ptr = out;
}

// =========================================================================
// LOBSTER NASDAQ TotalView-ITCH Native L3 Normalizer
// Enforces exact ob0 opening attribution, strict no-cross sweep, and
// Top-K truncation boundary pruning without polluting real cancel metrics.
// =========================================================================

pub struct LobsterNormResult {
    ts_us: Vec<i64>,
    raw_kind: Vec<u8>,
    primary_id: Vec<i64>,
    secondary_id: Vec<i64>,
    side: Vec<i8>,
    tick: Vec<i32>,
    qty: Vec<i64>,
    ord_type: Vec<u8>,
    n_seed: usize,
    n_pruned: usize,
}

#[no_mangle]
pub unsafe extern "C" fn ta_normalize_lobster(
    n_ob: usize,
    ob_sides: *const i8,
    ob_ticks: *const i32,
    ob_qtys: *const i64,
    n_msg: usize,
    m_ts: *const i64,
    m_type: *const i32,
    m_oid: *const i64,
    m_sz: *const i64,
    m_tick: *const i32,
    m_dir: *const i8,
    max_keep_levels: usize,
) -> *mut LobsterNormResult {
    let ob_s = if n_ob > 0 { slice::from_raw_parts(ob_sides, n_ob) } else { &[] };
    let ob_t = if n_ob > 0 { slice::from_raw_parts(ob_ticks, n_ob) } else { &[] };
    let ob_q = if n_ob > 0 { slice::from_raw_parts(ob_qtys, n_ob) } else { &[] };

    let ts = if n_msg > 0 { slice::from_raw_parts(m_ts, n_msg) } else { &[] };
    let et = if n_msg > 0 { slice::from_raw_parts(m_type, n_msg) } else { &[] };
    let oid = if n_msg > 0 { slice::from_raw_parts(m_oid, n_msg) } else { &[] };
    let sz = if n_msg > 0 { slice::from_raw_parts(m_sz, n_msg) } else { &[] };
    let tk = if n_msg > 0 { slice::from_raw_parts(m_tick, n_msg) } else { &[] };
    let dr = if n_msg > 0 { slice::from_raw_parts(m_dir, n_msg) } else { &[] };

    let mut res = Box::new(LobsterNormResult {
        ts_us: Vec::with_capacity(n_msg + n_ob + 4096),
        raw_kind: Vec::with_capacity(n_msg + n_ob + 4096),
        primary_id: Vec::with_capacity(n_msg + n_ob + 4096),
        secondary_id: Vec::with_capacity(n_msg + n_ob + 4096),
        side: Vec::with_capacity(n_msg + n_ob + 4096),
        tick: Vec::with_capacity(n_msg + n_ob + 4096),
        qty: Vec::with_capacity(n_msg + n_ob + 4096),
        ord_type: Vec::with_capacity(n_msg + n_ob + 4096),
        n_seed: 0,
        n_pruned: 0,
    });

    macro_rules! push_ev {
        ($t:expr, $kd:expr, $pid:expr, $sid:expr, $sd:expr, $p:expr, $q:expr, $ot:expr) => {
            res.ts_us.push($t);
            res.raw_kind.push($kd);
            res.primary_id.push($pid);
            res.secondary_id.push($sid);
            res.side.push($sd);
            res.tick.push($p);
            res.qty.push($q);
            res.ord_type.push($ot);
        };
    }

    let mut opening_map: HashMap<(i8, i32), i64> = HashMap::new();
    for i in 0..n_ob {
        if ob_q[i] > 0 && ob_t[i] > 0 {
            *opening_map.entry((ob_s[i], ob_t[i])).or_insert(0) += ob_q[i];
        }
    }

    let mut first_seen: HashMap<i64, (usize, i32, i8, i32)> = HashMap::with_capacity(n_msg / 2);
    let mut reduce_sum: HashMap<i64, i64> = HashMap::new();
    for i in 0..n_msg {
        let o = oid[i];
        if o <= 0 {
            continue;
        }
        let t_i = et[i];
        if (1..=4).contains(&t_i) {
            first_seen.entry(o).or_insert((i, t_i, dr[i], tk[i]));
            if (2..=4).contains(&t_i) {
                *reduce_sum.entry(o).or_insert(0) += sz[i];
            }
        }
    }

    let mut pre_cands: Vec<(usize, i64, i8, i32, i64)> = Vec::new();
    for (o, (idx0, t0, sd0, tk0)) in first_seen.into_iter() {
        if (2..=4).contains(&t0) && opening_map.contains_key(&(sd0, tk0)) {
            if let Some(&q_sum) = reduce_sum.get(&o) {
                if q_sum > 0 {
                    pre_cands.push((idx0, o, sd0, tk0, q_sum));
                }
            }
        }
    }
    pre_cands.sort_unstable_by_key(|x| x.0);

    let mut bids: BTreeMap<i32, Vec<i64>> = BTreeMap::new();
    let mut asks: BTreeMap<i32, Vec<i64>> = BTreeMap::new();
    let mut live: HashMap<i64, (i8, i32, i64)> = HashMap::with_capacity(8192);

    let mut rem_open = opening_map.clone();
    for (_, o, sd0, tk0, q_sum) in pre_cands {
        if let Some(avail) = rem_open.get_mut(&(sd0, tk0)) {
            if *avail > 0 {
                let take = q_sum.min(*avail);
                *avail -= take;
                push_ev!(0, KIND_ADD, o, 0, sd0, tk0, take, ORD_SYNTH_PRUNE);
                live.insert(o, (sd0, tk0, take));
                let tree = if sd0 == BID { &mut bids } else { &mut asks };
                tree.entry(tk0).or_default().push(o);
                res.n_seed += 1;
            }
        }
    }

    let mut synth_oid: i64 = 900_000_001;
    let mut open_keys: Vec<(i8, i32, i64)> = rem_open
        .into_iter()
        .filter(|&(_, q)| q > 0)
        .map(|((s, p), q)| (s, p, q))
        .collect();
    open_keys.sort_unstable_by_key(|&(s, p, _)| (s, p));
    for (sd0, tk0, rem_q) in open_keys {
        let o = synth_oid;
        synth_oid += 1;
        push_ev!(0, KIND_ADD, o, 0, sd0, tk0, rem_q, ORD_SYNTH_PRUNE);
        live.insert(o, (sd0, tk0, rem_q));
        let tree = if sd0 == BID { &mut bids } else { &mut asks };
        tree.entry(tk0).or_default().push(o);
        res.n_seed += 1;
    }

    macro_rules! evict_level {
        ($t_now:expr, $ev_sd:expr, $ev_tk:expr, $oids_vec:expr) => {
            for s_oid in $oids_vec {
                if let Some((_, _, sq)) = live.remove(&s_oid) {
                    if sq > 0 {
                        push_ev!($t_now, KIND_CANCEL, s_oid, 0, $ev_sd, $ev_tk, sq, ORD_SYNTH_PRUNE);
                        res.n_pruned += 1;
                    }
                }
            }
        };
    }

    macro_rules! sweep_crossed {
        ($t_now:expr, $cur_sd:expr, $cur_tk:expr) => {
            if $cur_sd == BID {
                let to_pop: Vec<i32> = asks.range(..=$cur_tk).map(|(&p, _)| p).collect();
                for p in to_pop {
                    if let Some(v) = asks.remove(&p) {
                        evict_level!($t_now, ASK, p, v);
                    }
                }
            } else if $cur_sd == ASK {
                let to_pop: Vec<i32> = bids.range($cur_tk..).map(|(&p, _)| p).collect();
                for p in to_pop {
                    if let Some(v) = bids.remove(&p) {
                        evict_level!($t_now, BID, p, v);
                    }
                }
            }
        };
    }

    macro_rules! reduce_synth_at {
        ($sd:expr, $p:expr, $dq:expr) => {{
            let tree = if $sd == BID { &mut bids } else { &mut asks };
            let mut hit_oid: i64 = 0;
            let mut hit_act: i64 = 0;
            if let Some(vec_oids) = tree.get_mut(&$p) {
                for &cand in vec_oids.iter() {
                    if cand >= 900_000_000 {
                        if let Some(ent) = live.get_mut(&cand) {
                            if ent.2 > 0 {
                                let act = $dq.min(ent.2);
                                ent.2 -= act;
                                hit_oid = cand;
                                hit_act = act;
                                if ent.2 <= 0 {
                                    live.remove(&cand);
                                }
                                break;
                            }
                        }
                    }
                }
                if hit_oid > 0 && !live.contains_key(&hit_oid) {
                    vec_oids.retain(|&x| x != hit_oid);
                    if vec_oids.is_empty() {
                        tree.remove(&$p);
                    }
                }
            }
            (hit_oid, hit_act)
        }};
    }

    for i in 0..n_msg {
        let t_now = ts[i];
        let t_i = et[i];
        let o = oid[i];
        let q = sz[i];
        let p = tk[i];
        let sd = dr[i];
        if q <= 0 || p <= 0 {
            continue;
        }

        if t_i == 1 {
            sweep_crossed!(t_now, sd, p);
            push_ev!(t_now, KIND_ADD, o, 0, sd, p, q, ORD_LIMIT);
            live.insert(o, (sd, p, q));
            let tree = if sd == BID { &mut bids } else { &mut asks };
            tree.entry(p).or_default().push(o);

            if max_keep_levels > 0 && tree.len() > max_keep_levels {
                let excess = tree.len() - max_keep_levels;
                let evict_keys: Vec<i32> = if sd == BID {
                    tree.keys().take(excess).copied().collect()
                } else {
                    tree.keys().rev().take(excess).copied().collect()
                };
                for ep in evict_keys {
                    if let Some(v) = tree.remove(&ep) {
                        evict_level!(t_now, sd, ep, v);
                    }
                }
            }
        } else if t_i == 2 || t_i == 3 {
            sweep_crossed!(t_now, sd, p);
            if let Some(ent) = live.get_mut(&o) {
                let act = q.min(ent.2);
                let e_sd = ent.0;
                let e_p = ent.1;
                ent.2 -= act;
                let dead = ent.2 <= 0;
                if dead {
                    live.remove(&o);
                    let tree = if e_sd == BID { &mut bids } else { &mut asks };
                    if let Some(v) = tree.get_mut(&e_p) {
                        v.retain(|&x| x != o);
                        if v.is_empty() {
                            tree.remove(&e_p);
                        }
                    }
                }
                if act > 0 {
                    push_ev!(t_now, KIND_CANCEL, o, 0, e_sd, e_p, act, ORD_LIMIT);
                }
            } else {
                let (soid, sact) = reduce_synth_at!(sd, p, q);
                if soid > 0 && sact > 0 {
                    push_ev!(t_now, KIND_CANCEL, soid, 0, sd, p, sact, ORD_LIMIT);
                }
            }
        } else if t_i == 4 {
            sweep_crossed!(t_now, sd, p);
            let agg = -sd;
            if let Some(ent) = live.get_mut(&o) {
                let act = q.min(ent.2);
                let e_sd = ent.0;
                let e_p = ent.1;
                ent.2 -= act;
                if ent.2 <= 0 {
                    live.remove(&o);
                    let tree = if e_sd == BID { &mut bids } else { &mut asks };
                    if let Some(v) = tree.get_mut(&e_p) {
                        v.retain(|&x| x != o);
                        if v.is_empty() {
                            tree.remove(&e_p);
                        }
                    }
                }
                let (b_id, s_id) = if e_sd == BID { (o, 0) } else { (0, o) };
                push_ev!(t_now, KIND_FILL, b_id, s_id, agg, p, q, ORD_LIMIT);
            } else {
                let (soid, _) = reduce_synth_at!(sd, p, q);
                let (b_id, s_id) = if soid > 0 {
                    if sd == BID { (soid, 0) } else { (0, soid) }
                } else {
                    (0, 0)
                };
                push_ev!(t_now, KIND_FILL, b_id, s_id, agg, p, q, ORD_LIMIT);
            }
        } else if t_i == 5 {
            // LOBSTER Event Type 5 (hidden order execution): official docs warn `direction` is NOT
            // a reliable aggressor flag. Infer aggressor causally via Quote Rule against current visible BBO.
            let best_b = bids.keys().next_back().copied().unwrap_or(0);
            let best_a = asks.keys().next().copied().unwrap_or(0);
            let inferred_agg = if best_a > 0 && p >= best_a {
                BID
            } else if best_b > 0 && p <= best_b {
                ASK
            } else if best_b > 0 && best_a > best_b {
                let two_p = (p as i64) * 2;
                let two_mid = (best_b as i64) + (best_a as i64);
                if two_p > two_mid {
                    BID
                } else if two_p < two_mid {
                    ASK
                } else {
                    UNKNOWN_SIDE
                }
            } else {
                UNKNOWN_SIDE
            };
            push_ev!(t_now, KIND_FILL, 0, 0, inferred_agg, p, q, ORD_LIMIT);
        }
    }

    Box::into_raw(res)
}

#[no_mangle]
pub unsafe extern "C" fn ta_lobster_norm_meta(
    ptr: *const LobsterNormResult,
    out_len: *mut usize,
    out_seed: *mut usize,
    out_pruned: *mut usize,
) {
    let r = &*ptr;
    *out_len = r.ts_us.len();
    *out_seed = r.n_seed;
    *out_pruned = r.n_pruned;
}

#[no_mangle]
pub unsafe extern "C" fn ta_lobster_norm_copy(
    ptr: *const LobsterNormResult,
    ts_us: *mut i64,
    raw_kind: *mut u8,
    primary_id: *mut i64,
    secondary_id: *mut i64,
    side: *mut i8,
    tick: *mut i32,
    qty: *mut i64,
    ord_type: *mut u8,
) {
    let r = &*ptr;
    let n = r.ts_us.len();
    if n > 0 {
        std::ptr::copy_nonoverlapping(r.ts_us.as_ptr(), ts_us, n);
        std::ptr::copy_nonoverlapping(r.raw_kind.as_ptr(), raw_kind, n);
        std::ptr::copy_nonoverlapping(r.primary_id.as_ptr(), primary_id, n);
        std::ptr::copy_nonoverlapping(r.secondary_id.as_ptr(), secondary_id, n);
        std::ptr::copy_nonoverlapping(r.side.as_ptr(), side, n);
        std::ptr::copy_nonoverlapping(r.tick.as_ptr(), tick, n);
        std::ptr::copy_nonoverlapping(r.qty.as_ptr(), qty, n);
        std::ptr::copy_nonoverlapping(r.ord_type.as_ptr(), ord_type, n);
    }
}

#[no_mangle]
pub unsafe extern "C" fn ta_lobster_norm_free(ptr: *mut LobsterNormResult) {
    if !ptr.is_null() {
        drop(Box::from_raw(ptr));
    }
}

// =========================================================================
// Binance Tardis L2 Incremental + Raw Trades Native Normalizer
// Converts absolute level-qty updates + mid-slice WS snapshots + raw trades
// into strictly uncrossed canonical ADD/CANCEL/FILL events with trade-vs-cancel
// separation (so executed fills don't pollute cancel_vol or far_cancel).
// =========================================================================

#[no_mangle]
pub unsafe extern "C" fn ta_normalize_binance_l2(
    n_ob: usize,
    ob_sides: *const i8,
    ob_ticks: *const i32,
    ob_qtys: *const i64,
    n_ev: usize,
    ev_ts: *const i64,
    ev_kind: *const u8, // 0=L2_UPDATE, 1=L2_SNAPSHOT_ROW, 2=TRADE
    ev_side: *const i8, // +1=BID/BUY_AGG, -1=ASK/SELL_AGG
    ev_tick: *const i32,
    ev_qty: *const i64, // fixed-point scaled qty
    max_keep_levels: usize,
) -> *mut LobsterNormResult {
    let ob_s = if n_ob > 0 { slice::from_raw_parts(ob_sides, n_ob) } else { &[] };
    let ob_t = if n_ob > 0 { slice::from_raw_parts(ob_ticks, n_ob) } else { &[] };
    let ob_q = if n_ob > 0 { slice::from_raw_parts(ob_qtys, n_ob) } else { &[] };

    let ts = if n_ev > 0 { slice::from_raw_parts(ev_ts, n_ev) } else { &[] };
    let kd = if n_ev > 0 { slice::from_raw_parts(ev_kind, n_ev) } else { &[] };
    let sd = if n_ev > 0 { slice::from_raw_parts(ev_side, n_ev) } else { &[] };
    let tk = if n_ev > 0 { slice::from_raw_parts(ev_tick, n_ev) } else { &[] };
    let qy = if n_ev > 0 { slice::from_raw_parts(ev_qty, n_ev) } else { &[] };

    let keep_k = max_keep_levels.max(12);
    let cap_est = n_ev.min(4_000_000) + n_ob + 1024;
    let mut res = Box::new(LobsterNormResult {
        ts_us: Vec::with_capacity(cap_est),
        raw_kind: Vec::with_capacity(cap_est),
        primary_id: Vec::with_capacity(cap_est),
        secondary_id: Vec::with_capacity(cap_est),
        side: Vec::with_capacity(cap_est),
        tick: Vec::with_capacity(cap_est),
        qty: Vec::with_capacity(cap_est),
        ord_type: Vec::with_capacity(cap_est),
        n_seed: 0,
        n_pruned: 0,
    });

    macro_rules! push_ev {
        ($t:expr, $k:expr, $pid:expr, $sid:expr, $s:expr, $p:expr, $q:expr, $ot:expr) => {
            res.ts_us.push($t);
            res.raw_kind.push($k);
            res.primary_id.push($pid);
            res.secondary_id.push($sid);
            res.side.push($s);
            res.tick.push($p);
            res.qty.push($q);
            res.ord_type.push($ot);
        };
    }

    // Per-side BTreeMap<tick, (total_qty, FIFO slices VecDeque<(oid, qty)>)>
    let mut bids: BTreeMap<i32, (i64, VecDeque<(i64, i64)>)> = BTreeMap::new();
    let mut asks: BTreeMap<i32, (i64, VecDeque<(i64, i64)>)> = BTreeMap::new();
    let mut next_oid: i64 = 1;
    // (passive_side, tick) -> (last_fill_ts_us, unconsumed_fill_qty)
    let mut recent_fills: HashMap<(i8, i32), (i64, i64)> = HashMap::with_capacity(256);

    macro_rules! clear_level_slices {
        ($t_now:expr, $s:expr, $p:expr, $slices:expr, $ot:expr) => {
            for (o_id, o_q) in $slices.drain(..) {
                if o_q > 0 {
                    push_ev!($t_now, KIND_CANCEL, o_id, 0, $s, $p, o_q, $ot);
                    res.n_pruned += 1;
                }
            }
        };
    }

    macro_rules! sweep_crossed_l2 {
        ($t_now:expr, $cur_sd:expr, $cur_tk:expr) => {
            if $cur_sd == BID {
                let to_pop: Vec<i32> = asks.range(..=$cur_tk).map(|(&p, _)| p).collect();
                for p in to_pop {
                    if let Some((_, mut sl)) = asks.remove(&p) {
                        clear_level_slices!($t_now, ASK, p, sl, ORD_SYNTH_PRUNE);
                    }
                }
            } else if $cur_sd == ASK {
                let to_pop: Vec<i32> = bids.range($cur_tk..).map(|(&p, _)| p).collect();
                for p in to_pop {
                    if let Some((_, mut sl)) = bids.remove(&p) {
                        clear_level_slices!($t_now, BID, p, sl, ORD_SYNTH_PRUNE);
                    }
                }
            }
        };
    }

    macro_rules! reduce_level_qty {
        ($t_now:expr, $s:expr, $p:expr, $slices:expr, $amount:expr, $ot:expr) => {{
            let mut rem = $amount;
            while rem > 0 {
                if let Some((o_id, o_q)) = $slices.front_mut() {
                    let take = rem.min(*o_q);
                    let id_c = *o_id;
                    *o_q -= take;
                    rem -= take;
                    push_ev!($t_now, KIND_CANCEL, id_c, 0, $s, $p, take, $ot);
                    if *o_q <= 0 {
                        $slices.pop_front();
                    }
                } else {
                    break;
                }
            }
        }};
    }

    macro_rules! evict_excess_l2 {
        ($t_now:expr, $s:expr) => {
            let tree = if $s == BID { &mut bids } else { &mut asks };
            if tree.len() > keep_k {
                let excess = tree.len() - keep_k;
                let keys: Vec<i32> = if $s == BID {
                    tree.keys().take(excess).copied().collect()
                } else {
                    tree.keys().rev().take(excess).copied().collect()
                };
                for ep in keys {
                    if let Some((_, mut sl)) = tree.remove(&ep) {
                        clear_level_slices!($t_now, $s, ep, sl, ORD_SYNTH_PRUNE);
                    }
                }
            }
        };
    }

    // 1. Seed initial opening book at ts_us = 0 (top `keep_k` closest to BBO per side)
    let mut ob_bids: Vec<(i32, i64)> = Vec::new();
    let mut ob_asks: Vec<(i32, i64)> = Vec::new();
    for i in 0..n_ob {
        if ob_q[i] > 0 && ob_t[i] > 0 {
            if ob_s[i] == BID {
                ob_bids.push((ob_t[i], ob_q[i]));
            } else if ob_s[i] == ASK {
                ob_asks.push((ob_t[i], ob_q[i]));
            }
        }
    }
    ob_bids.sort_unstable_by(|a, b| b.0.cmp(&a.0));
    ob_asks.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    for &(p, q) in ob_asks.iter().take(keep_k) {
        let oid = next_oid;
        next_oid += 1;
        push_ev!(0, KIND_ADD, oid, 0, ASK, p, q, ORD_SYNTH_PRUNE);
        let mut dq = VecDeque::with_capacity(2);
        dq.push_back((oid, q));
        asks.insert(p, (q, dq));
        res.n_seed += 1;
    }
    for &(p, q) in ob_bids.iter().take(keep_k) {
        if let Some((&best_a, _)) = asks.iter().next() {
            if p >= best_a {
                continue;
            }
        }
        let oid = next_oid;
        next_oid += 1;
        push_ev!(0, KIND_ADD, oid, 0, BID, p, q, ORD_SYNTH_PRUNE);
        let mut dq = VecDeque::with_capacity(2);
        dq.push_back((oid, q));
        bids.insert(p, (q, dq));
        res.n_seed += 1;
    }

    // 2. Stream raw microsecond L2 updates, mid-slice snapshots, and raw trades
    let mut i: usize = 0;
    while i < n_ev {
        let t_now = ts[i];
        let k_i = kd[i];

        if k_i == 2 {
            // Raw Trade (real aggressor side `sd[i]`)
            let p = tk[i];
            let q = qy[i];
            let agg = sd[i];
            if p > 0 && q > 0 {
                push_ev!(t_now, KIND_FILL, 0, 0, agg, p, q, ORD_LIMIT);
                if agg == BID || agg == ASK {
                    let passive_sd = -agg;
                    let ent = recent_fills.entry((passive_sd, p)).or_insert((t_now, 0));
                    if t_now - ent.0 > 150_000 {
                        *ent = (t_now, q);
                    } else {
                        ent.0 = t_now;
                        ent.1 += q;
                    }
                }
            }
            i += 1;
        } else if k_i == 1 {
            // Mid-slice WS reconnect snapshot batch sharing timestamp t_now -> sync silently via ORD_SYNTH_PRUNE
            let mut sb: Vec<(i32, i64)> = Vec::new();
            let mut sa: Vec<(i32, i64)> = Vec::new();
            while i < n_ev && kd[i] == 1 && ts[i] == t_now {
                if tk[i] > 0 && qy[i] > 0 {
                    if sd[i] == BID {
                        sb.push((tk[i], qy[i]));
                    } else if sd[i] == ASK {
                        sa.push((tk[i], qy[i]));
                    }
                }
                i += 1;
            }
            sb.sort_unstable_by(|a, b| b.0.cmp(&a.0));
            sa.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            let mut target_b: HashMap<i32, i64> = HashMap::with_capacity(keep_k);
            let mut target_a: HashMap<i32, i64> = HashMap::with_capacity(keep_k);
            for &(p, q) in sa.iter().take(keep_k) {
                target_a.insert(p, q);
            }
            let min_a = sa.first().map(|x| x.0).unwrap_or(i32::MAX);
            for &(p, q) in sb.iter().take(keep_k) {
                if p < min_a {
                    target_b.insert(p, q);
                }
            }
            // Clear removed/changed levels and sync cleanly
            for (s_code, tgt) in [(BID, &target_b), (ASK, &target_a)] {
                let tree = if s_code == BID { &mut bids } else { &mut asks };
                let existing_keys: Vec<i32> = tree.keys().copied().collect();
                for ep in existing_keys {
                    if !tgt.contains_key(&ep) {
                        if let Some((_, mut sl)) = tree.remove(&ep) {
                            clear_level_slices!(t_now, s_code, ep, sl, ORD_SYNTH_PRUNE);
                        }
                    }
                }
                for (&p, &nq) in tgt.iter() {
                    if let Some((cur_q, sl)) = tree.get_mut(&p) {
                        if nq > *cur_q {
                            let dq = nq - *cur_q;
                            let oid = next_oid;
                            next_oid += 1;
                            push_ev!(t_now, KIND_ADD, oid, 0, s_code, p, dq, ORD_SYNTH_PRUNE);
                            sl.push_back((oid, dq));
                            *cur_q = nq;
                        } else if nq < *cur_q {
                            let dq = *cur_q - nq;
                            reduce_level_qty!(t_now, s_code, p, sl, dq, ORD_SYNTH_PRUNE);
                            *cur_q = nq;
                        }
                    } else {
                        let oid = next_oid;
                        next_oid += 1;
                        push_ev!(t_now, KIND_ADD, oid, 0, s_code, p, nq, ORD_SYNTH_PRUNE);
                        let mut dq = VecDeque::with_capacity(2);
                        dq.push_back((oid, nq));
                        tree.insert(p, (nq, dq));
                    }
                }
            }
        } else {
            // Raw incremental L2 level update (sd[i], tk[i], new_abs_qty = qy[i])
            let s_code = sd[i];
            let p = tk[i];
            let new_q = qy[i].max(0);
            i += 1;
            if p <= 0 || (s_code != BID && s_code != ASK) {
                continue;
            }

            // O(1) far-level gate: skip deep out-of-band updates beyond active Top-K window
            let in_window = {
                let tree = if s_code == BID { &bids } else { &asks };
                if tree.len() < keep_k || tree.contains_key(&p) {
                    true
                } else if s_code == BID {
                    tree.keys().next().map(|&min_b| p > min_b).unwrap_or(true)
                } else {
                    tree.keys().next_back().map(|&max_a| p < max_a).unwrap_or(true)
                }
            };
            if !in_window {
                continue;
            }

            if new_q > 0 {
                sweep_crossed_l2!(t_now, s_code, p);
            }

            let tree = if s_code == BID { &mut bids } else { &mut asks };
            if new_q == 0 {
                if let Some((old_q, mut sl)) = tree.remove(&p) {
                    if old_q > 0 {
                        let mut trade_part: i64 = 0;
                        if let Some(ent) = recent_fills.get_mut(&(s_code, p)) {
                            if t_now - ent.0 <= 150_000 && ent.1 > 0 {
                                trade_part = old_q.min(ent.1);
                                ent.1 -= trade_part;
                            }
                        }
                        if trade_part > 0 {
                            reduce_level_qty!(t_now, s_code, p, sl, trade_part, ORD_SYNTH_PRUNE);
                        }
                        let can_part = old_q - trade_part;
                        if can_part > 0 {
                            reduce_level_qty!(t_now, s_code, p, sl, can_part, ORD_LIMIT);
                        }
                    }
                }
            } else if let Some((cur_q, sl)) = tree.get_mut(&p) {
                let old_q = *cur_q;
                if new_q > old_q {
                    let add_q = new_q - old_q;
                    let oid = next_oid;
                    next_oid += 1;
                    push_ev!(t_now, KIND_ADD, oid, 0, s_code, p, add_q, ORD_LIMIT);
                    sl.push_back((oid, add_q));
                    *cur_q = new_q;
                } else if new_q < old_q {
                    let dec = old_q - new_q;
                    let mut trade_part: i64 = 0;
                    if let Some(ent) = recent_fills.get_mut(&(s_code, p)) {
                        if t_now - ent.0 <= 150_000 && ent.1 > 0 {
                            trade_part = dec.min(ent.1);
                            ent.1 -= trade_part;
                        }
                    }
                    if trade_part > 0 {
                        reduce_level_qty!(t_now, s_code, p, sl, trade_part, ORD_SYNTH_PRUNE);
                    }
                    let can_part = dec - trade_part;
                    if can_part > 0 {
                        reduce_level_qty!(t_now, s_code, p, sl, can_part, ORD_LIMIT);
                    }
                    *cur_q = new_q;
                }
            } else {
                let oid = next_oid;
                next_oid += 1;
                push_ev!(t_now, KIND_ADD, oid, 0, s_code, p, new_q, ORD_LIMIT);
                let mut dq = VecDeque::with_capacity(2);
                dq.push_back((oid, new_q));
                tree.insert(p, (new_q, dq));
                evict_excess_l2!(t_now, s_code);
            }
        }
    }

    Box::into_raw(res)
}

// =========================================================================
// Universal CME Globex MDP 3.0 / Databento MBO (True L3) Native Normalizer
//
// Replays full order-by-order state (A=0, M=1, C=2, F=3, T=4, R=5) from file
// start to `slice_end_ns`:
//   - Warmup (`ts_ns < slice_start_ns`): builds exact resting order map with
//     original `enter_seq` so opening FIFO queue priority at `slice_start_ns`
//     is 100% preserved.
//   - Slice `[slice_start_ns, slice_end_ns)`: emits exact canonical L3 events
//     with real exchange `order_id`, in-place Modify size-reduction priority
//     preservation, price/size-up Modify cancel+add, and real passive `F` fills.
// =========================================================================

#[no_mangle]
pub unsafe extern "C" fn ta_normalize_cme_mbo(
    n_ev: usize,
    ev_ts_ns: *const i64,
    ev_action: *const u8, // 0=A, 1=M, 2=C, 3=F, 4=T, 5=R
    ev_side: *const i8,   // +1=B, -1=A, 0=N
    ev_tick: *const i32,  // fixed-point ticks (price * price_scale)
    ev_qty: *const i64,
    ev_oid: *const i64,
    slice_start_ns: i64,
    slice_end_ns: i64,
    max_rel_us: i64,
    band_radius_ticks: i32, // Strictly causal radius around live mid (<=0 disables band filtering)
    _reserved_band: i32,
    emit_t_as_fill: u8, // 0=use 'F' rows (CME standard, zero double-count); 1=use 'T' rows
) -> *mut LobsterNormResult {
    let ts_ns = if n_ev > 0 { slice::from_raw_parts(ev_ts_ns, n_ev) } else { &[] };
    let act = if n_ev > 0 { slice::from_raw_parts(ev_action, n_ev) } else { &[] };
    let sd = if n_ev > 0 { slice::from_raw_parts(ev_side, n_ev) } else { &[] };
    let tk = if n_ev > 0 { slice::from_raw_parts(ev_tick, n_ev) } else { &[] };
    let qy = if n_ev > 0 { slice::from_raw_parts(ev_qty, n_ev) } else { &[] };
    let oid = if n_ev > 0 { slice::from_raw_parts(ev_oid, n_ev) } else { &[] };

    let cap_est = n_ev.min(4_000_000) + 4096;
    let mut res = Box::new(LobsterNormResult {
        ts_us: Vec::with_capacity(cap_est),
        raw_kind: Vec::with_capacity(cap_est),
        primary_id: Vec::with_capacity(cap_est),
        secondary_id: Vec::with_capacity(cap_est),
        side: Vec::with_capacity(cap_est),
        tick: Vec::with_capacity(cap_est),
        qty: Vec::with_capacity(cap_est),
        ord_type: Vec::with_capacity(cap_est),
        n_seed: 0,
        n_pruned: 0,
    });

    macro_rules! push_ev {
        ($t:expr, $k:expr, $pid:expr, $sid:expr, $s:expr, $p:expr, $q:expr, $ot:expr) => {
            res.ts_us.push($t);
            res.raw_kind.push($k);
            res.primary_id.push($pid);
            res.secondary_id.push($sid);
            res.side.push($s);
            res.tick.push($p);
            res.qty.push($q);
            res.ord_type.push($ot);
        };
    }

    // Strictly causal live reference price (NEVER peeks at future slice trade min/max!)
    let mut live_ref_tick: i32 = 0;

    let in_causal_band = |p: i32, ref_tk: i32| -> bool {
        if p <= 0 {
            return false;
        }
        if band_radius_ticks > 0 && ref_tk > 0 {
            (p - ref_tk).abs() <= band_radius_ticks
        } else {
            true
        }
    };

    // order_id -> (side, tick, qty, enter_seq, in_stream)
    let mut orders: HashMap<i64, (i8, i32, i64, u64, bool)> = HashMap::with_capacity(65_536);
    let mut seq_gen: u64 = 1;
    let mut seeded = false;

    macro_rules! emit_opening_seed {
        () => {
            if !seeded {
                seeded = true;
                let mut best_b: i32 = 0;
                let mut best_a: i32 = i32::MAX;
                for (&_, &(s_o, p_o, q_o, _, _)) in orders.iter() {
                    if q_o > 0 && p_o > 0 {
                        if s_o == BID && p_o > best_b {
                            best_b = p_o;
                        } else if s_o == ASK && p_o < best_a {
                            best_a = p_o;
                        }
                    }
                }
                if live_ref_tick <= 0 {
                    if best_b > 0 && best_a < i32::MAX {
                        live_ref_tick = ((best_b as i64 + best_a as i64) / 2) as i32;
                    } else if best_b > 0 {
                        live_ref_tick = best_b;
                    } else if best_a < i32::MAX {
                        live_ref_tick = best_a;
                    }
                }
                let mut seed_list: Vec<(u64, i64, i8, i32, i64)> = Vec::with_capacity(orders.len().min(32_768));
                for (&o_id, ent) in orders.iter_mut() {
                    let (s_o, p_o, q_o, e_seq, ref mut flag_in) = *ent;
                    if q_o <= 0 || !in_causal_band(p_o, live_ref_tick) || (s_o != BID && s_o != ASK) {
                        *flag_in = false;
                        continue;
                    }
                    if best_b > 0 && best_a < i32::MAX && best_b >= best_a {
                        let mid = (best_b + best_a) / 2;
                        if (s_o == BID && p_o > mid) || (s_o == ASK && p_o <= mid) {
                            *flag_in = false;
                            continue;
                        }
                    }
                    *flag_in = true;
                    seed_list.push((e_seq, o_id, s_o, p_o, q_o));
                }
                seed_list.sort_unstable_by_key(|x| x.0);
                for &(_, o_id, s_o, p_o, q_o) in &seed_list {
                    push_ev!(0, KIND_ADD, o_id, 0, s_o, p_o, q_o, ORD_SYNTH_PRUNE);
                    res.n_seed += 1;
                }
            }
        };
    }

    for i in 0..n_ev {
        let t_ns = ts_ns[i];
        if t_ns >= slice_end_ns {
            break;
        }
        let a = act[i];
        let s = sd[i];
        let p = tk[i];
        let z = qy[i];
        let o = oid[i];

        // Causally track latest observed trade price as anchor (works identically in warmup & live slice)
        if (a == 3 || a == 4) && p > 0 && z > 0 {
            live_ref_tick = p;
        }

        if t_ns < slice_start_ns {
            match a {
                5 => orders.clear(),
                0 => {
                    if o > 0 && z > 0 && p > 0 && (s == BID || s == ASK) {
                        orders.insert(o, (s, p, z, seq_gen, false));
                        seq_gen += 1;
                    }
                }
                1 => {
                    if o > 0 {
                        if z <= 0 || p <= 0 || (s != BID && s != ASK) {
                            orders.remove(&o);
                        } else if let Some(ent) = orders.get_mut(&o) {
                            if ent.0 == s && ent.1 == p && z <= ent.2 {
                                ent.2 = z;
                            } else {
                                *ent = (s, p, z, seq_gen, false);
                                seq_gen += 1;
                            }
                        } else {
                            orders.insert(o, (s, p, z, seq_gen, false));
                            seq_gen += 1;
                        }
                    }
                }
                2 | 3 => {
                    if o > 0 && z > 0 {
                        let mut remove_it = false;
                        if let Some(ent) = orders.get_mut(&o) {
                            ent.2 -= z.min(ent.2);
                            if ent.2 <= 0 {
                                remove_it = true;
                            }
                        }
                        if remove_it {
                            orders.remove(&o);
                        }
                    }
                }
                _ => {}
            }
            continue;
        }

        emit_opening_seed!();
        let t_rel = ((t_ns - slice_start_ns) / 1_000).clamp(0, max_rel_us);

        match a {
            5 => {
                for (&o_id, &(s_o, p_o, q_o, _, is_in)) in orders.iter() {
                    if is_in && q_o > 0 {
                        push_ev!(t_rel, KIND_CANCEL, o_id, 0, s_o, p_o, q_o, ORD_SYNTH_PRUNE);
                        res.n_pruned += 1;
                    }
                }
                orders.clear();
            }
            0 => {
                if o <= 0 || z <= 0 || (s != BID && s != ASK) {
                    continue;
                }
                if let Some((os, op, oq, _, was_in)) = orders.remove(&o) {
                    if was_in && oq > 0 {
                        push_ev!(t_rel, KIND_CANCEL, o, 0, os, op, oq, ORD_SYNTH_PRUNE);
                        res.n_pruned += 1;
                    }
                }
                let ok_band = in_causal_band(p, live_ref_tick);
                if ok_band {
                    push_ev!(t_rel, KIND_ADD, o, 0, s, p, z, ORD_LIMIT);
                }
                orders.insert(o, (s, p, z, seq_gen, ok_band));
                seq_gen += 1;
            }
            1 => {
                if o <= 0 {
                    continue;
                }
                let ok_new = z > 0 && (s == BID || s == ASK) && in_causal_band(p, live_ref_tick);
                if let Some((os, op, oq, oseq, was_in)) = orders.remove(&o) {
                    if was_in && ok_new && os == s && op == p && z < oq {
                        push_ev!(t_rel, KIND_CANCEL, o, 0, os, op, oq - z, ORD_LIMIT);
                        orders.insert(o, (os, op, z, oseq, true));
                    } else if was_in && ok_new && os == s && op == p && z == oq {
                        orders.insert(o, (os, op, z, oseq, true));
                    } else {
                        if was_in && oq > 0 {
                            push_ev!(t_rel, KIND_CANCEL, o, 0, os, op, oq, ORD_LIMIT);
                        }
                        if ok_new {
                            push_ev!(t_rel, KIND_ADD, o, 0, s, p, z, ORD_LIMIT);
                            orders.insert(o, (s, p, z, seq_gen, true));
                            seq_gen += 1;
                        } else if z > 0 && p > 0 && (s == BID || s == ASK) {
                            orders.insert(o, (s, p, z, seq_gen, false));
                            seq_gen += 1;
                        }
                    }
                } else if ok_new {
                    push_ev!(t_rel, KIND_ADD, o, 0, s, p, z, ORD_LIMIT);
                    orders.insert(o, (s, p, z, seq_gen, true));
                    seq_gen += 1;
                } else if z > 0 && p > 0 && (s == BID || s == ASK) {
                    orders.insert(o, (s, p, z, seq_gen, false));
                    seq_gen += 1;
                }
            }
            2 => {
                if o <= 0 || z <= 0 {
                    continue;
                }
                let mut remove_it = false;
                if let Some(ent) = orders.get_mut(&o) {
                    let take = z.min(ent.2);
                    ent.2 -= take;
                    if ent.4 && take > 0 {
                        push_ev!(t_rel, KIND_CANCEL, o, 0, ent.0, ent.1, take, ORD_LIMIT);
                    }
                    if ent.2 <= 0 {
                        remove_it = true;
                    }
                }
                if remove_it {
                    orders.remove(&o);
                }
            }
            3 => {
                if o <= 0 || z <= 0 {
                    continue;
                }
                let mut remove_it = false;
                if let Some(ent) = orders.get_mut(&o) {
                    let take = z.min(ent.2);
                    ent.2 -= take;
                    if ent.4 && take > 0 {
                        let resting_sd = ent.0;
                        let agg = -resting_sd;
                        let bid_id = if resting_sd == BID { o } else { 0 };
                        let ask_id = if resting_sd == ASK { o } else { 0 };
                        live_ref_tick = ent.1;
                        push_ev!(t_rel, KIND_FILL, bid_id, ask_id, agg, ent.1, take, ORD_LIMIT);
                    }
                    if ent.2 <= 0 {
                        remove_it = true;
                    }
                }
                if remove_it {
                    orders.remove(&o);
                }
            }
            4 => {
                if emit_t_as_fill != 0 && z > 0 && in_causal_band(p, live_ref_tick) {
                    push_ev!(t_rel, KIND_FILL, 0, 0, s, p, z, ORD_LIMIT);
                }
            }
            _ => {}
        }
    }

    if !seeded {
        emit_opening_seed!();
    }
    let _ = seeded;
    Box::into_raw(res)
}

// =========================================================================
// 4. Native Rust Exact Event-Bar / Volume-Bar Microstructure Feature Builder
//
// Replays L2 full-depth deltas (`level_qty` / `opp_level_qty` + `cage_releases`)
// in a single linear O(N) pass so every `event_bar` / `volume_bar` gets
// 100% exact bar-close Top-1/Top-5/Top-10 depth, exact bar-to-bar OFI-1 & OFI-5,
// weighted_mid, book_slope, bar_vwap, realized_vol, and flow counts with ZERO
// 100ms lag or sub-100ms burst freeze!
// =========================================================================

#[repr(C)]
pub struct EventBarView {
    pub n: usize,
    pub price_scale: i32,
    pub big_fill_qty: i64,
    pub limit_up_tick: i32,
    pub limit_down_tick: i32,
    pub kind: *const u8,
    pub side: *const i8,
    pub aggressor: *const i8,
    pub tick: *const i32,
    pub qty: *const i64,
    pub level_qty: *const i64,
    pub opp_tick: *const i32,
    pub opp_level_qty: *const i64,
    pub is_far_cancel: *const u8,
    pub mid_tick: *const f64,
    pub cage_rel_len: usize,
    pub cage_rel_ev_idx: *const i32,
    pub cage_rel_side: *const i8,
    pub cage_rel_tick: *const i32,
    pub cage_rel_qty: *const i64,
}

#[repr(C)]
pub struct EventBarOutputs {
    pub bid1_px: *mut f64,
    pub ask1_px: *mut f64,
    pub bid1_qty: *mut f64,
    pub ask1_qty: *mut f64,
    pub bid5_qty: *mut f64,
    pub ask5_qty: *mut f64,
    pub bid10_qty: *mut f64,
    pub ask10_qty: *mut f64,
    pub mid: *mut f64,
    pub micro_price: *mut f64,
    pub weighted_mid: *mut f64,
    pub spread: *mut f64,
    pub bar_vwap: *mut f64,
    pub m4_high: *mut f64,
    pub m4_low: *mut f64,
    pub ofi_1: *mut f64,
    pub ofi_5: *mut f64,
    pub depth_imb_1: *mut f64,
    pub depth_imb_5: *mut f64,
    pub depth_imb_10: *mut f64,
    pub book_slope: *mut f64,
    pub buy_vol: *mut f64,
    pub sell_vol: *mut f64,
    pub big_buy_vol: *mut f64,
    pub big_sell_vol: *mut f64,
    pub add_bid_vol: *mut f64,
    pub add_ask_vol: *mut f64,
    pub cancel_bid_vol: *mut f64,
    pub cancel_ask_vol: *mut f64,
    pub cancel_to_add_ratio: *mut f64,
    pub absorb_ratio: *mut f64,
    pub far_cancel_ask: *mut f64,
    pub far_cancel_bid: *mut f64,
    pub seal_cancel_bid: *mut f64,
    pub seal_cancel_ask: *mut f64,
    pub realized_vol: *mut f64,
    pub trade_count: *mut f64,
    pub buy_trade_count: *mut f64,
    pub sell_trade_count: *mut f64,
    pub add_count: *mut f64,
    pub cancel_count: *mut f64,
}

#[no_mangle]
pub unsafe extern "C" fn ta_build_event_bars(
    view_ptr: *const EventBarView,
    n_bars: usize,
    stops_ptr: *const i64,
    seg_ids_ptr: *const i8,
    out_ptr: *const EventBarOutputs,
) {
    let v = &*view_ptr;
    let o = &*out_ptr;
    if v.n == 0 || n_bars == 0 {
        return;
    }

    let px_scale = if v.price_scale > 0 { v.price_scale as f64 } else { 100.0 };
    let two_px_scale = 2.0 * px_scale;
    let big_th = v.big_fill_qty.max(1);

    let kind = slice::from_raw_parts(v.kind, v.n);
    let side = slice::from_raw_parts(v.side, v.n);
    let agg = slice::from_raw_parts(v.aggressor, v.n);
    let tick = slice::from_raw_parts(v.tick, v.n);
    let qty = slice::from_raw_parts(v.qty, v.n);
    let lvl_q = slice::from_raw_parts(v.level_qty, v.n);
    let opp_tk = slice::from_raw_parts(v.opp_tick, v.n);
    let opp_q = slice::from_raw_parts(v.opp_level_qty, v.n);
    let far = slice::from_raw_parts(v.is_far_cancel, v.n);
    let mid_tk = slice::from_raw_parts(v.mid_tick, v.n);

    let has_cr = v.cage_rel_len > 0 && !v.cage_rel_ev_idx.is_null();
    let cr_ev = if has_cr { slice::from_raw_parts(v.cage_rel_ev_idx, v.cage_rel_len) } else { &[] };
    let cr_sd = if has_cr { slice::from_raw_parts(v.cage_rel_side, v.cage_rel_len) } else { &[] };
    let cr_tk = if has_cr { slice::from_raw_parts(v.cage_rel_tick, v.cage_rel_len) } else { &[] };
    let cr_qy = if has_cr { slice::from_raw_parts(v.cage_rel_qty, v.cage_rel_len) } else { &[] };
    let mut cr_ptr = 0usize;

    let stops = slice::from_raw_parts(stops_ptr, n_bars);
    let segs = slice::from_raw_parts(seg_ids_ptr, n_bars);

    let o_b1p = slice::from_raw_parts_mut(o.bid1_px, n_bars);
    let o_a1p = slice::from_raw_parts_mut(o.ask1_px, n_bars);
    let o_b1q = slice::from_raw_parts_mut(o.bid1_qty, n_bars);
    let o_a1q = slice::from_raw_parts_mut(o.ask1_qty, n_bars);
    let o_b5q = slice::from_raw_parts_mut(o.bid5_qty, n_bars);
    let o_a5q = slice::from_raw_parts_mut(o.ask5_qty, n_bars);
    let o_b10q = slice::from_raw_parts_mut(o.bid10_qty, n_bars);
    let o_a10q = slice::from_raw_parts_mut(o.ask10_qty, n_bars);
    let o_mid = slice::from_raw_parts_mut(o.mid, n_bars);
    let o_micro = slice::from_raw_parts_mut(o.micro_price, n_bars);
    let o_wmid = slice::from_raw_parts_mut(o.weighted_mid, n_bars);
    let o_sp = slice::from_raw_parts_mut(o.spread, n_bars);
    let o_bvwap = slice::from_raw_parts_mut(o.bar_vwap, n_bars);
    let o_hi = slice::from_raw_parts_mut(o.m4_high, n_bars);
    let o_lo = slice::from_raw_parts_mut(o.m4_low, n_bars);
    let o_ofi1 = slice::from_raw_parts_mut(o.ofi_1, n_bars);
    let o_ofi5 = slice::from_raw_parts_mut(o.ofi_5, n_bars);
    let o_i1 = slice::from_raw_parts_mut(o.depth_imb_1, n_bars);
    let o_i5 = slice::from_raw_parts_mut(o.depth_imb_5, n_bars);
    let o_i10 = slice::from_raw_parts_mut(o.depth_imb_10, n_bars);
    let o_slope = slice::from_raw_parts_mut(o.book_slope, n_bars);
    let o_bv = slice::from_raw_parts_mut(o.buy_vol, n_bars);
    let o_sv = slice::from_raw_parts_mut(o.sell_vol, n_bars);
    let o_bbv = slice::from_raw_parts_mut(o.big_buy_vol, n_bars);
    let o_bsv = slice::from_raw_parts_mut(o.big_sell_vol, n_bars);
    let o_ab = slice::from_raw_parts_mut(o.add_bid_vol, n_bars);
    let o_aa = slice::from_raw_parts_mut(o.add_ask_vol, n_bars);
    let o_cb = slice::from_raw_parts_mut(o.cancel_bid_vol, n_bars);
    let o_ca = slice::from_raw_parts_mut(o.cancel_ask_vol, n_bars);
    let o_car = slice::from_raw_parts_mut(o.cancel_to_add_ratio, n_bars);
    let o_abs = slice::from_raw_parts_mut(o.absorb_ratio, n_bars);
    let o_fa = slice::from_raw_parts_mut(o.far_cancel_ask, n_bars);
    let o_fb = slice::from_raw_parts_mut(o.far_cancel_bid, n_bars);
    let o_sb = slice::from_raw_parts_mut(o.seal_cancel_bid, n_bars);
    let o_sa = slice::from_raw_parts_mut(o.seal_cancel_ask, n_bars);
    let o_rv = slice::from_raw_parts_mut(o.realized_vol, n_bars);
    let o_tc = slice::from_raw_parts_mut(o.trade_count, n_bars);
    let o_btc = slice::from_raw_parts_mut(o.buy_trade_count, n_bars);
    let o_stc = slice::from_raw_parts_mut(o.sell_trade_count, n_bars);
    let o_ac = slice::from_raw_parts_mut(o.add_count, n_bars);
    let o_cc = slice::from_raw_parts_mut(o.cancel_count, n_bars);

    let mut bids: BTreeMap<i32, i64> = BTreeMap::new();
    let mut asks: BTreeMap<i32, i64> = BTreeMap::new();
    let mut prev_b5: [(i32, i64); 5] = [(0, 0); 5];
    let mut prev_a5: [(i32, i64); 5] = [(0, 0); 5];
    let mut prev_seg: i8 = -1;
    let mut ev_cursor: usize = 0;

    for b in 0..n_bars {
        let stop = (stops[b].max(0) as usize).min(v.n);
        let seg = segs[b];
        if seg != prev_seg {
            prev_b5 = [(0, 0); 5];
            prev_a5 = [(0, 0); 5];
            prev_seg = seg;
        }

        let mut bv = 0.0f64;
        let mut sv = 0.0f64;
        let mut bbv = 0.0f64;
        let mut bsv = 0.0f64;
        let mut ab = 0.0f64;
        let mut aa = 0.0f64;
        let mut cb = 0.0f64;
        let mut ca = 0.0f64;
        let mut fa = 0.0f64;
        let mut fb = 0.0f64;
        let mut sb = 0.0f64;
        let mut sa = 0.0f64;
        let mut pv_sum = 0.0f64;
        let mut vol_sum = 0.0f64;
        let mut hi_px = 0.0f64;
        let mut lo_px = f64::INFINITY;
        let mut tc = 0.0f64;
        let mut btc = 0.0f64;
        let mut stc = 0.0f64;
        let mut ac = 0.0f64;
        let mut cc = 0.0f64;
        let mut rv_acc = 0.0f64;
        let mut last_m = 0.0f64;

        while ev_cursor < stop {
            let j = ev_cursor;
            let kd = kind[j];
            let sd = side[j];
            let tk = tick[j];
            let q = qty[j];

            // Maintain exact L2 full depth directly from verified tape delta log
            let lq = lvl_q[j];
            if lq >= 0 && tk > 0 {
                let target = if sd == BID { &mut bids } else { &mut asks };
                if lq > 0 {
                    target.insert(tk, lq);
                } else {
                    target.remove(&tk);
                }
            }
            let olq = opp_q[j];
            if olq >= 0 {
                let otk = opp_tk[j];
                if otk > 0 {
                    let opp = if sd == BID { &mut asks } else { &mut bids };
                    if olq > 0 {
                        opp.insert(otk, olq);
                    } else {
                        opp.remove(&otk);
                    }
                }
            }
            while cr_ptr < cr_ev.len() && (cr_ev[cr_ptr] as usize) == j {
                let cq = cr_qy[cr_ptr];
                let ctk = cr_tk[cr_ptr];
                if cq > 0 && ctk > 0 {
                    let target = if cr_sd[cr_ptr] == BID { &mut bids } else { &mut asks };
                    *target.entry(ctk).or_insert(0) += cq;
                }
                cr_ptr += 1;
            }

            // Accumulate exact flow & realized vol inside bar
            if kd == KIND_ADD && lq >= 0 {
                if sd == BID {
                    ab += q as f64;
                } else if sd == ASK {
                    aa += q as f64;
                }
                ac += 1.0;
            } else if kd == KIND_CANCEL && lq >= 0 {
                let qf = q as f64;
                if sd == BID {
                    cb += qf;
                    if v.limit_up_tick > 0 && tk == v.limit_up_tick {
                        sb += qf;
                    }
                    if far[j] == 1 {
                        fb += qf;
                    }
                } else if sd == ASK {
                    ca += qf;
                    if v.limit_down_tick > 0 && tk == v.limit_down_tick {
                        sa += qf;
                    }
                    if far[j] == 1 {
                        fa += qf;
                    }
                }
                cc += 1.0;
            } else if kd == KIND_FILL && tk > 0 {
                let qf = q as f64;
                let px = (tk as f64) / px_scale;
                pv_sum += (tk as f64) * qf;
                vol_sum += qf;
                if px > hi_px {
                    hi_px = px;
                }
                if px < lo_px {
                    lo_px = px;
                }
                tc += 1.0;
                let ag = agg[j];
                if ag == BID {
                    bv += qf;
                    btc += 1.0;
                    if q >= big_th {
                        bbv += qf;
                    }
                } else if ag == ASK {
                    sv += qf;
                    stc += 1.0;
                    if q >= big_th {
                        bsv += qf;
                    }
                }
            }

            let m_cur = mid_tk[j];
            if m_cur > 0.0 {
                if last_m > 0.0 && (m_cur - last_m).abs() > 1e-9 {
                    let rb = ((m_cur - last_m) / last_m) * 10_000.0;
                    rv_acc += rb * rb;
                }
                last_m = m_cur;
            }
            ev_cursor += 1;
        }

        // Extract exact bar-close Top-5 / Top-10 depth
        let mut top_b5 = [(0i32, 0i64); 5];
        let mut b5q: i64 = 0;
        let mut b10q: i64 = 0;
        for (idx, (&p, &q)) in bids.iter().rev().take(10).enumerate() {
            if idx < 5 {
                top_b5[idx] = (p, q);
                b5q += q;
            }
            b10q += q;
        }
        let mut top_a5 = [(0i32, 0i64); 5];
        let mut a5q: i64 = 0;
        let mut a10q: i64 = 0;
        for (idx, (&p, &q)) in asks.iter().take(10).enumerate() {
            if idx < 5 {
                top_a5[idx] = (p, q);
                a5q += q;
            }
            a10q += q;
        }

        let (b1p, b1q) = top_b5[0];
        let (a1p, a1q) = top_a5[0];
        o_b1p[b] = (b1p as f64) / px_scale;
        o_a1p[b] = (a1p as f64) / px_scale;
        o_b1q[b] = b1q as f64;
        o_a1q[b] = a1q as f64;
        o_b5q[b] = b5q as f64;
        o_a5q[b] = a5q as f64;
        o_b10q[b] = b10q as f64;
        o_a10q[b] = a10q as f64;

        let mid_v = if b1p > 0 && a1p > 0 && a1p > b1p {
            let m = ((b1p + a1p) as f64) / two_px_scale;
            o_mid[b] = m;
            o_sp[b] = ((a1p - b1p) as f64) / px_scale;
            let t1 = b1q + a1q;
            o_micro[b] = if t1 > 0 {
                (((b1p as f64) * (a1q as f64) + (a1p as f64) * (b1q as f64)) / (t1 as f64)) / px_scale
            } else {
                m
            };
            o_wmid[b] = compute_weighted_mid5(&top_b5, &top_a5, px_scale, m);
            m
        } else {
            o_mid[b] = f64::NAN;
            o_sp[b] = f64::NAN;
            o_micro[b] = f64::NAN;
            o_wmid[b] = f64::NAN;
            f64::NAN
        };

        o_bvwap[b] = if vol_sum > 0.0 && pv_sum > 0.0 {
            (pv_sum / vol_sum) / px_scale
        } else {
            mid_v
        };
        o_hi[b] = if hi_px > 0.0 { hi_px } else { mid_v };
        o_lo[b] = if lo_px.is_finite() { lo_px } else { mid_v };

        // Exact bar-to-bar Level-1 & Level-5 CKS OFI
        let mut ofi1 = 0.0f64;
        let (pb_p, pb_q) = prev_b5[0];
        let (pa_p, pa_q) = prev_a5[0];
        if pb_p > 0 && b1p > 0 {
            if b1p > pb_p {
                ofi1 += b1q as f64;
            } else if b1p == pb_p {
                ofi1 += (b1q - pb_q) as f64;
            } else {
                ofi1 -= pb_q as f64;
            }
        }
        if pa_p > 0 && a1p > 0 {
            if a1p < pa_p {
                ofi1 -= a1q as f64;
            } else if a1p == pa_p {
                ofi1 -= (a1q - pa_q) as f64;
            } else {
                ofi1 += pa_q as f64;
            }
        }
        o_ofi1[b] = ofi1;
        o_ofi5[b] = compute_multi_level_ofi5(&prev_b5, &top_b5, &prev_a5, &top_a5);
        prev_b5 = top_b5;
        prev_a5 = top_a5;

        o_i1[b] = if b1q + a1q > 0 { ((b1q - a1q) as f64) / ((b1q + a1q) as f64) } else { 0.0 };
        o_i5[b] = if b5q + a5q > 0 { ((b5q - a5q) as f64) / ((b5q + a5q) as f64) } else { 0.0 };
        o_i10[b] = if b10q + a10q > 0 { ((b10q - a10q) as f64) / ((b10q + a10q) as f64) } else { 0.0 };
        o_slope[b] = ((b5q - b1q) as f64) / ((b1q as f64) + 1.0) - ((a5q - a1q) as f64) / ((a1q as f64) + 1.0);
        o_bv[b] = bv;
        o_sv[b] = sv;
        o_bbv[b] = bbv;
        o_bsv[b] = bsv;
        o_ab[b] = ab;
        o_aa[b] = aa;
        o_cb[b] = cb;
        o_ca[b] = ca;
        o_car[b] = (cb + ca) / (ab + aa + 1.0);
        let buy_abs = if bv > 0.0 { bv / ((a1q as f64) + 1.0) } else { 0.0 };
        let sell_abs = if sv > 0.0 { sv / ((b1q as f64) + 1.0) } else { 0.0 };
        o_abs[b] = buy_abs - sell_abs;
        o_fa[b] = fa;
        o_fb[b] = fb;
        o_sb[b] = sb;
        o_sa[b] = sa;
        o_rv[b] = rv_acc.sqrt();
        o_tc[b] = tc;
        o_btc[b] = btc;
        o_stc[b] = stc;
        o_ac[b] = ac;
        o_cc[b] = cc;
    }
}
