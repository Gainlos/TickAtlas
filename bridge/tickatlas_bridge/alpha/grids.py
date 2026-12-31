"""Strictly causal multi-grid feature matrix builder for Alpha runtime: 1s, 100ms, 500ms, event_bar, volume_bar.

Quant Rigor Guarantees (v0.8):
  - Zero look-ahead bias: `event_bar` and `volume_bar` NEVER use full-day `n` or `traded_cum[n]`
    to pick bar step sizes, and map any auxiliary 100ms primitives strictly via closed bars
    `p100.ts_us[k] <= ts` (`k = ts // 100_000 - 1`).
  - Atomic timestamp boundaries: `event_bar` / `volume_bar` always close at the end of an
    exchange atomic timestamp matching group so transient SZSE aggressive-add crossings never
    produce inverted `bid1_px >= ask1_px` bar closes.
  - Consistent feature definitions: 100ms & 500ms use native Rust multi-level `ofi_5`, `vwap`,
    `twap`, `add_bid/ask_vol`, `depth_imb_10`, and symmetric `absorb_ratio` (no silent column aliasing).
  - Segment isolation: every grid emits `segment_ids` separating open auction, morning continuous,
    afternoon continuous (across CN lunch break), and close auction.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np

from ..adapters.schema import ASK, BID, KIND_ADD, KIND_CANCEL, KIND_FILL
from ..engine.clock import SECOND, get_calendar
from ..engine.orderbook import MarketTape

VALID_GRIDS = ("1s", "100ms", "500ms", "event_bar", "volume_bar")


@dataclass
class FeatureGrid:
    grid: str
    n_bars: int
    ts_us: np.ndarray          # int64[n_bars] bar close timestamp
    is_continuous: np.ndarray  # bool[n_bars]
    segment_ids: np.ndarray    # int8[n_bars] trading session segment (isolates auction & lunch break)
    cols: dict[str, np.ndarray]
    bar_sec_approx: float
    calendar: str = "CN_ASHARE"
    end_event_idxs: np.ndarray | None = None  # int64[n_bars] exclusive stop event index for event/volume bars


def compute_segment_ids(ts_us: np.ndarray, calendar: str) -> np.ndarray:
    """Assign monotonic segment IDs so rolling operators never bleed across auction or lunch breaks."""
    cal = get_calendar(calendar)
    cont_start = cal.continuous_start_s * SECOND
    close_start = cal.close_auction_start_s * SECOND
    lunch_fold = cal.lunch_fold_s * SECOND

    seg = np.zeros(len(ts_us), dtype=np.int8)
    if lunch_fold > 0:
        # 0: pre-open/open auction (<= cont_start)
        # 1: morning continuous (cont_start < ts <= lunch_fold)
        # 2: afternoon continuous (lunch_fold < ts <= close_start)
        # 3: close auction (> close_start)
        seg[(ts_us > cont_start) & (ts_us <= lunch_fold)] = 1
        seg[(ts_us > lunch_fold) & (ts_us <= close_start)] = 2
        seg[ts_us > close_start] = 3
    else:
        if cont_start > 0:
            seg[(ts_us > cont_start) & (ts_us <= close_start)] = 1
            seg[ts_us > close_start] = 2
        else:
            seg[ts_us <= close_start] = 1
            seg[ts_us > close_start] = 2
    return seg


def _compute_cks_ofi1(
    b1p: np.ndarray,
    b1q: np.ndarray,
    a1p: np.ndarray,
    a1q: np.ndarray,
    segment_ids: np.ndarray,
) -> np.ndarray:
    """Exact Cont-Kukanov-Stoikov Level-1 OFI with segment boundary reset."""
    m = len(b1p)
    ofi = np.zeros(m, dtype=np.float64)
    if m <= 1:
        return ofi
    pb_p = b1p[:-1]
    cb_p = b1p[1:]
    pb_q = b1q[:-1]
    cb_q = b1q[1:]
    pa_p = a1p[:-1]
    ca_p = a1p[1:]
    pa_q = a1q[:-1]
    ca_q = a1q[1:]

    same_seg = segment_ids[1:] == segment_ids[:-1]
    b_ok = same_seg & (pb_p > 0) & (cb_p > 0)
    a_ok = same_seg & (pa_p > 0) & (ca_p > 0)

    eb = np.where(
        b_ok,
        np.where(cb_p > pb_p, cb_q, np.where(cb_p == pb_p, cb_q - pb_q, -pb_q)),
        0.0,
    )
    ea = np.where(
        a_ok,
        np.where(ca_p < pa_p, ca_q, np.where(ca_p == pa_p, ca_q - pa_q, -pa_q)),
        0.0,
    )
    ofi[1:] = eb - ea
    return ofi


def _snap_stops_to_atomic_ts(ts_all: np.ndarray, raw_stops: np.ndarray, n: int) -> np.ndarray:
    """Extend each bar stop index to the end of its contiguous atomic exchange timestamp group.

    Uses local linear advancement (immune to minor ApplSeqNum timestamp jitter and strictly
    invariant under stream suffix truncation).
    """
    if len(raw_stops) == 0:
        return raw_stops
    snapped: list[int] = []
    last_s = 0
    for s in raw_stops:
        s_i = min(n, max(1, int(s)))
        if s_i <= last_s:
            continue
        t_close = int(ts_all[s_i - 1])
        s_end = s_i
        while s_end < n and int(ts_all[s_end]) == t_close:
            s_end += 1
        if s_end > last_s:
            snapped.append(s_end)
            last_s = s_end
    if not snapped or snapped[-1] < n:
        snapped.append(n)
    return np.array(snapped, dtype=np.int64)


def _default_causal_bar_step(grid: str, calendar: str) -> int:
    """Static market-calendar bar step (NEVER inspects full-day total events or total volume)."""
    cal = get_calendar(calendar)
    if grid == "event_bar":
        if cal.is_cme or cal.is_crypto:
            return 150
        return 100
    # volume_bar default static threshold in raw tape qty units
    if cal.is_crypto:
        return max(1, cal.qty_scale)  # 1.0 base asset (e.g. 1.0 BTC)
    if cal.is_cme:
        return 100  # 100 contracts
    if cal.id == "US_NASDAQ":
        return 1_000  # 1,000 shares
    return 10_000  # 10,000 A-share shares (100 lots)


def build_feature_grid(
    tape: MarketTape,
    grid: str = "1s",
    bar_size: int | None = None,
    max_event_idx: int | None = None,
) -> FeatureGrid:
    """Return a strictly causal feature column matrix on the requested time/event/volume grid."""
    g = grid if grid in VALID_GRIDS else "1s"

    if g == "1s":
        p = tape.primitives
        return FeatureGrid(
            grid="1s",
            n_bars=p.n_bars,
            ts_us=p.ts_us,
            is_continuous=p.is_continuous,
            segment_ids=compute_segment_ids(p.ts_us, tape.calendar),
            cols=p.as_dict(),
            bar_sec_approx=1.0,
            calendar=tape.calendar,
        )

    if g == "100ms":
        p = tape.primitives_100ms
        return FeatureGrid(
            grid="100ms",
            n_bars=p.n_bars,
            ts_us=p.ts_us,
            is_continuous=p.is_continuous,
            segment_ids=compute_segment_ids(p.ts_us, tape.calendar),
            cols=p.as_dict(),
            bar_sec_approx=0.1,
            calendar=tape.calendar,
        )

    if g == "500ms":
        p = tape.primitives_100ms
        k = 5
        m = p.n_bars // k
        n_use = m * k

        def last_of(a: np.ndarray) -> np.ndarray:
            return a[:n_use].reshape(m, k)[:, -1].copy()

        def sum_of(a: np.ndarray) -> np.ndarray:
            return np.sum(a[:n_use].reshape(m, k), axis=1)

        ts = last_of(p.ts_us)
        cont = last_of(p.is_continuous).astype(bool)
        b1q = last_of(p.bid1_qty)
        a1q = last_of(p.ask1_qty)
        bv = sum_of(p.buy_vol)
        sv = sum_of(p.sell_vol)
        cols = {
            "ts_us": ts,
            "mid": last_of(p.mid),
            "micro_price": last_of(p.micro_price),
            "spread": last_of(p.spread),
            "vwap": last_of(p.vwap),
            "twap": last_of(p.twap),
            "bid1_px": last_of(p.bid1_px),
            "ask1_px": last_of(p.ask1_px),
            "bid1_qty": b1q,
            "ask1_qty": a1q,
            "bid5_qty": last_of(p.bid5_qty),
            "ask5_qty": last_of(p.ask5_qty),
            "bid10_qty": last_of(p.bid10_qty),
            "ask10_qty": last_of(p.ask10_qty),
            "buy_vol": bv,
            "sell_vol": sv,
            "total_vol": sum_of(p.total_vol),
            "cvd": last_of(p.cvd),
            "add_bid_vol": sum_of(p.add_bid_vol),
            "add_ask_vol": sum_of(p.add_ask_vol),
            "cancel_bid_vol": sum_of(p.cancel_bid_vol),
            "cancel_ask_vol": sum_of(p.cancel_ask_vol),
            "cancel_vol": sum_of(p.cancel_vol),
            "ofi_1": sum_of(p.ofi_1),
            "ofi_5": sum_of(p.ofi_5),
            "depth_imb_1": last_of(p.depth_imb_1),
            "depth_imb_5": last_of(p.depth_imb_5),
            "depth_imb_10": last_of(p.depth_imb_10),
            "absorb_ratio": np.where(bv > 0, bv / (a1q + 1.0), 0.0) - np.where(sv > 0, sv / (b1q + 1.0), 0.0),
            "far_cancel_ask": sum_of(p.far_cancel_ask),
            "far_cancel_bid": sum_of(p.far_cancel_bid),
            "seal_cancel_bid": sum_of(p.seal_cancel_bid),
            "seal_cancel_ask": sum_of(p.seal_cancel_ask),
        }
        return FeatureGrid(
            grid="500ms",
            n_bars=m,
            ts_us=ts,
            is_continuous=cont,
            segment_ids=compute_segment_ids(ts, tape.calendar),
            cols=cols,
            bar_sec_approx=0.5,
            calendar=tape.calendar,
        )

    # Event-bar or Volume-bar grids: strictly causal fixed step + atomic timestamp boundaries
    n = tape.n if max_event_idx is None else max(0, min(tape.n, int(max_event_idx)))
    if n == 0:
        return build_feature_grid(tape, "1s")

    ts_slice = tape.ts_us[:n]
    tr_cum_slice = tape.traded_cum[: n + 1]
    step = int(bar_size) if (bar_size is not None and bar_size > 0) else _default_causal_bar_step(g, tape.calendar)

    if g == "event_bar":
        raw_stops = np.arange(step, n + 1, step, dtype=np.int64)
        stops = _snap_stops_to_atomic_ts(ts_slice, raw_stops, n)
    else:
        tot_v = int(tr_cum_slice[n])
        if tot_v <= 0:
            return build_feature_grid(tape, "1s")
        # Strictly causal cumulative volume thresholds: step, 2*step, ... (zero full-day total dependence)
        targets = np.arange(step, tot_v + 1, step, dtype=np.int64)
        if len(targets) == 0:
            raw_stops = np.array([n], dtype=np.int64)
        else:
            raw_stops = np.unique(np.clip(np.searchsorted(tr_cum_slice, targets, side="left"), 1, n))
        stops = _snap_stops_to_atomic_ts(ts_slice, raw_stops, n)

    starts = np.empty_like(stops)
    starts[0] = 0
    if len(stops) > 1:
        starts[1:] = stops[:-1]

    m = len(stops)
    end_ev = np.clip(stops - 1, 0, n - 1)
    ts = ts_slice[end_ev].astype(np.int64)
    cal = get_calendar(tape.calendar)
    cont = (ts >= cal.continuous_start_s * SECOND) & (ts < cal.close_auction_start_s * SECOND)
    seg_ids = compute_segment_ids(ts, tape.calendar)

    # STRICTLY CAUSAL 100ms mapping: k = (ts // 100_000) - 1 guarantees p100.ts_us[k] <= ts (0 us lookahead!)
    p100 = tape.primitives_100ms
    has_closed_100 = ts >= 100_000
    b100 = np.clip((ts // 100_000) - 1, 0, p100.n_bars - 1)
    b100_prev = np.empty_like(b100)
    b100_prev[0] = -1
    if m > 1:
        b100_prev[1:] = np.where(has_closed_100[:-1], b100[:-1], -1)

    # Exact flow sums via prefix sums on raw events [0..n)
    kind_s = tape.kind[:n]
    side_s = tape.side[:n]
    agg_s = tape.aggressor[:n]
    qty_s = tape.qty[:n]
    far_s = tape.is_far_cancel[:n]

    is_add = kind_s == KIND_ADD
    is_fill = kind_s == KIND_FILL
    is_can = kind_s == KIND_CANCEL
    ab_ev = np.where(is_add & (side_s == BID), qty_s, 0).astype(np.float64)
    aa_ev = np.where(is_add & (side_s == ASK), qty_s, 0).astype(np.float64)
    buy_ev = np.where(is_fill & (agg_s == BID), qty_s, 0).astype(np.float64)
    sell_ev = np.where(is_fill & (agg_s == ASK), qty_s, 0).astype(np.float64)
    cb_ev = np.where(is_can & (side_s == BID), qty_s, 0).astype(np.float64)
    ca_ev = np.where(is_can & (side_s == ASK), qty_s, 0).astype(np.float64)
    fa_ev = np.where((far_s == 1) & (side_s == ASK), qty_s, 0).astype(np.float64)
    fb_ev = np.where((far_s == 1) & (side_s == BID), qty_s, 0).astype(np.float64)

    def range_sum(arr: np.ndarray) -> np.ndarray:
        cs = np.concatenate(([0.0], np.cumsum(arr)))
        return cs[stops] - cs[starts]

    ab = range_sum(ab_ev)
    aa = range_sum(aa_ev)
    bv = range_sum(buy_ev)
    sv = range_sum(sell_ev)
    cb = range_sum(cb_ev)
    ca = range_sum(ca_ev)
    fa = range_sum(fa_ev)
    fb = range_sum(fb_ev)

    # Exact event-end BBO (atomic transaction close -> zero inversion in continuous trading!)
    b1_tk = tape.best_bid_tick[end_ev]
    a1_tk = tape.best_ask_tick[end_ev]
    b1p = np.where(b1_tk > 0, b1_tk / 100.0, np.where(has_closed_100, p100.bid1_px[b100], 0.0))
    a1p = np.where(a1_tk > 0, a1_tk / 100.0, np.where(has_closed_100, p100.ask1_px[b100], 0.0))
    valid_book = (b1p > 0) & (a1p > 0) & (a1p > b1p)
    mid = np.where(
        tape.mid_tick[end_ev] > 0,
        tape.mid_tick[end_ev] / 100.0,
        np.where(valid_book, (b1p + a1p) * 0.5, np.where(has_closed_100, p100.mid[b100], np.nan)),
    )
    sp = np.where(valid_book, a1p - b1p, np.nan)

    # Depth columns come strictly from last closed 100ms bar (zero lookahead)
    b1q = np.where(has_closed_100, p100.bid1_qty[b100], 0.0)
    a1q = np.where(has_closed_100, p100.ask1_qty[b100], 0.0)
    b5q = np.where(has_closed_100, p100.bid5_qty[b100], 0.0)
    a5q = np.where(has_closed_100, p100.ask5_qty[b100], 0.0)
    b10q = np.where(has_closed_100, p100.bid10_qty[b100], 0.0)
    a10q = np.where(has_closed_100, p100.ask10_qty[b100], 0.0)

    # Causal microprice computed from current exact BBO + last closed top-of-book depth
    t1q = b1q + a1q
    micro_px = np.where(
        valid_book & (t1q > 0),
        (b1p * a1q + a1p * b1q) / np.maximum(1.0, t1q),
        mid,
    )

    # Exact causal TWAP at end_ev
    tw_cov = tape.twap_covered[end_ev]
    twap = np.where(tw_cov > 0, (tape.twap_area[end_ev] / np.maximum(1.0, tw_cov)) / 100.0, mid)

    # Causal multi-level OFI-5 summed strictly over closed 100ms intervals (b100_prev, b100]
    ofi5_cs = np.concatenate(([0.0], np.cumsum(p100.ofi_5)))
    hi_c = np.where(has_closed_100, b100 + 1, 0)
    lo_c = np.where(b100_prev >= 0, b100_prev + 1, 0)
    lo_c = np.minimum(lo_c, hi_c)
    ofi5_bar = ofi5_cs[hi_c] - ofi5_cs[lo_c]
    # Zero out multi-level OFI across segment boundaries
    if m > 1:
        ofi5_bar[1:] = np.where(seg_ids[1:] == seg_ids[:-1], ofi5_bar[1:], 0.0)

    # Exact CKS Level-1 OFI on bar-close BBO + closed depth
    ofi1_bar = _compute_cks_ofi1(b1p, b1q, a1p, a1q, seg_ids)

    cvd = tape.cvd_cum[stops].astype(np.float64)
    tot_v_bar = (tr_cum_slice[stops] - tr_cum_slice[starts]).astype(np.float64)

    # Seal cancels over closed 100ms intervals
    sb_cs = np.concatenate(([0.0], np.cumsum(p100.seal_cancel_bid)))
    sa_cs = np.concatenate(([0.0], np.cumsum(p100.seal_cancel_ask)))

    # Approximate avg seconds per bar during continuous session
    cont_ts = ts[cont]
    avg_sec = float(np.median(np.diff(cont_ts)) / SECOND) if len(cont_ts) > 2 else 1.0
    avg_sec = max(0.05, avg_sec)

    cols = {
        "ts_us": ts,
        "mid": mid,
        "micro_price": micro_px,
        "spread": sp,
        "vwap": np.where(tr_cum_slice[stops] > 0, (tape.vwap_pv_cum[stops] / np.maximum(1, tr_cum_slice[stops])) / 100.0, mid),
        "twap": twap,
        "bid1_px": b1p,
        "ask1_px": a1p,
        "bid1_qty": b1q,
        "ask1_qty": a1q,
        "bid5_qty": b5q,
        "ask5_qty": a5q,
        "bid10_qty": b10q,
        "ask10_qty": a10q,
        "buy_vol": bv,
        "sell_vol": sv,
        "total_vol": tot_v_bar,
        "cvd": cvd,
        "add_bid_vol": ab,
        "add_ask_vol": aa,
        "cancel_bid_vol": cb,
        "cancel_ask_vol": ca,
        "cancel_vol": cb + ca,
        "ofi_1": ofi1_bar,
        "ofi_5": ofi5_bar,
        "depth_imb_1": np.where(b1q + a1q > 0, (b1q - a1q) / np.maximum(1.0, b1q + a1q), 0.0),
        "depth_imb_5": np.where(b5q + a5q > 0, (b5q - a5q) / np.maximum(1.0, b5q + a5q), 0.0),
        "depth_imb_10": np.where(b10q + a10q > 0, (b10q - a10q) / np.maximum(1.0, b10q + a10q), 0.0),
        "absorb_ratio": np.where(bv > 0, bv / (a1q + 1.0), 0.0) - np.where(sv > 0, sv / (b1q + 1.0), 0.0),
        "far_cancel_ask": fa,
        "far_cancel_bid": fb,
        "seal_cancel_bid": sb_cs[hi_c] - sb_cs[lo_c],
        "seal_cancel_ask": sa_cs[hi_c] - sa_cs[lo_c],
    }
    return FeatureGrid(
        grid=g,
        n_bars=m,
        ts_us=ts,
        is_continuous=cont,
        segment_ids=seg_ids,
        cols=cols,
        bar_sec_approx=avg_sec,
        calendar=tape.calendar,
        end_event_idxs=stops,
    )
