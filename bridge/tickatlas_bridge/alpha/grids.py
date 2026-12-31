"""Strictly causal multi-grid feature matrix builder for Alpha runtime: 1s, 100ms, 500ms, event_bar, volume_bar.

Quant Rigor Guarantees (v0.9):
  - Zero look-ahead bias: `event_bar` and `volume_bar` NEVER use full-day `n` or `traded_cum[n]`
    to pick bar step sizes, and reconstruct exact bar-end Top-1/5/10 depth, OFI-1/5, weighted_mid,
    book_slope, bar_vwap, realized_vol, and flow counts in a single O(N) native Rust pass
    (`ta_build_event_bars`) — zero 100ms lag between BBO prices and depth.
  - Physical asset units: when `calendar.qty_scale > 1` (e.g. Binance BTCUSDT `qty_scale = 100_000`),
    quantity/volume/OFI feature columns exposed to Alpha formulas are normalized into true physical
    units (e.g. BTC), while keeping dimensionless ratios (`absorb_ratio`, `book_slope`, `cancel_to_add_ratio`,
    `depth_imb_*`) exact.
  - Atomic timestamp boundaries: `event_bar` / `volume_bar` always close at the end of an
    exchange atomic timestamp matching group so transient SZSE aggressive-add crossings never
    produce inverted `bid1_px >= ask1_px` bar closes.
  - Segment isolation: every grid emits `segment_ids` separating open auction, morning continuous,
    afternoon continuous (across CN lunch break), and close auction.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np

from ..engine.clock import SECOND, get_calendar
from ..engine.orderbook import MarketTape
from ..engine.rust_backend import build_event_bars_rust

VALID_GRIDS = ("1s", "100ms", "500ms", "event_bar", "volume_bar")

_QTY_COLS = frozenset({
    "bid1_qty", "ask1_qty", "bid5_qty", "ask5_qty", "bid10_qty", "ask10_qty",
    "buy_vol", "sell_vol", "total_vol", "big_buy_vol", "big_sell_vol", "cvd",
    "add_bid_vol", "add_ask_vol", "cancel_bid_vol", "cancel_ask_vol", "cancel_vol",
    "ofi_1", "ofi_5",
    "far_cancel_ask", "far_cancel_bid", "seal_cancel_bid", "seal_cancel_ask",
})


def _finalize_grid_cols(cols: dict[str, np.ndarray], qty_scale: int) -> dict[str, np.ndarray]:
    """Attach `rel_spread_bps` and normalize physical quantity columns by `qty_scale`."""
    out = dict(cols)
    mid = out.get("mid")
    sp = out.get("spread")
    if mid is not None and sp is not None:
        valid_ms = np.isfinite(mid) & np.isfinite(sp) & (mid > 0.0)
        safe_mid = np.where(valid_ms, mid, 1.0)
        safe_sp = np.where(valid_ms, sp, 0.0)
        out["rel_spread_bps"] = np.where(valid_ms, (safe_sp / safe_mid) * 10_000.0, np.nan)
    qs = max(1, int(qty_scale))
    if qs > 1:
        inv = 1.0 / float(qs)
        for k in _QTY_COLS:
            if k in out:
                out[k] = np.asarray(out[k], dtype=np.float64) * inv
    return out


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
    cal = get_calendar(tape.calendar)
    px_scale = float(max(1, cal.price_scale))

    if g == "1s":
        p = tape.primitives
        return FeatureGrid(
            grid="1s",
            n_bars=p.n_bars,
            ts_us=p.ts_us,
            is_continuous=p.is_continuous,
            segment_ids=compute_segment_ids(p.ts_us, tape.calendar),
            cols=_finalize_grid_cols(p.as_dict(), cal.qty_scale),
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
            cols=_finalize_grid_cols(p.as_dict(), cal.qty_scale),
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
        tv = sum_of(p.total_vol)
        ab = sum_of(p.add_bid_vol)
        aa = sum_of(p.add_ask_vol)
        ct = sum_of(p.cancel_vol)
        mid = last_of(p.mid)
        # Volume-weighted bar_vwap across 5x100ms sub-bars
        bvwap_sub = np.nan_to_num(p.bar_vwap[:n_use], nan=0.0).reshape(m, k)
        tv_sub = p.total_vol[:n_use].reshape(m, k)
        pv_500 = np.sum(bvwap_sub * tv_sub, axis=1)
        bar_vwap = np.where((tv > 0.0) & (pv_500 > 0.0), pv_500 / np.maximum(1e-12, tv), mid)
        rv_sub = np.nan_to_num(p.realized_vol[:n_use], nan=0.0).reshape(m, k)
        rvol = np.sqrt(np.sum(rv_sub * rv_sub, axis=1))

        cols = {
            "ts_us": ts,
            "mid": mid,
            "micro_price": last_of(p.micro_price),
            "weighted_mid": last_of(p.weighted_mid),
            "spread": last_of(p.spread),
            "vwap": last_of(p.vwap),
            "bar_vwap": bar_vwap,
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
            "total_vol": tv,
            "big_buy_vol": sum_of(p.big_buy_vol),
            "big_sell_vol": sum_of(p.big_sell_vol),
            "cvd": last_of(p.cvd),
            "add_bid_vol": ab,
            "add_ask_vol": aa,
            "cancel_bid_vol": sum_of(p.cancel_bid_vol),
            "cancel_ask_vol": sum_of(p.cancel_ask_vol),
            "cancel_vol": ct,
            "cancel_to_add_ratio": ct / (ab + aa + 1.0),
            "ofi_1": sum_of(p.ofi_1),
            "ofi_5": sum_of(p.ofi_5),
            "depth_imb_1": last_of(p.depth_imb_1),
            "depth_imb_5": last_of(p.depth_imb_5),
            "depth_imb_10": last_of(p.depth_imb_10),
            "book_slope": last_of(p.book_slope),
            "absorb_ratio": np.where(bv > 0, bv / (a1q + 1.0), 0.0) - np.where(sv > 0, sv / (b1q + 1.0), 0.0),
            "realized_vol": rvol,
            "trade_count": sum_of(p.trade_count),
            "buy_trade_count": sum_of(p.buy_trade_count),
            "sell_trade_count": sum_of(p.sell_trade_count),
            "add_count": sum_of(p.add_count),
            "cancel_count": sum_of(p.cancel_count),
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
            cols=_finalize_grid_cols(cols, cal.qty_scale),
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
    cont = (ts >= cal.continuous_start_s * SECOND) & (ts < cal.close_auction_start_s * SECOND)
    seg_ids = compute_segment_ids(ts, tape.calendar)

    # Single O(N) native Rust pass: exact bar-end depth, exact bar-to-bar OFI-1/5, weighted_mid,
    # book_slope, bar_vwap, m4_high/low, realized_vol, big_buy/sell_vol, flow counts (0 lag!)
    big_q = int(
        tape.stats.get(
            "bigQty",
            cal.qty_scale if cal.is_crypto else (40 if cal.is_cme else (1_000 if cal.id == "US_NASDAQ" else 2_000)),
        )
    )
    eb = build_event_bars_rust(tape, stops, seg_ids, n, big_fill_qty=big_q)

    mid = eb["mid"]
    tw_cov = tape.twap_covered[end_ev]
    twap = np.where(tw_cov > 0, (tape.twap_area[end_ev] / np.maximum(1.0, tw_cov)) / px_scale, mid)
    vwap = np.where(
        tr_cum_slice[stops] > 0,
        (tape.vwap_pv_cum[stops] / np.maximum(1, tr_cum_slice[stops])) / px_scale,
        mid,
    )
    cvd = tape.cvd_cum[stops].astype(np.float64)
    tot_v_bar = (tr_cum_slice[stops] - tr_cum_slice[starts]).astype(np.float64)
    cancel_vol = eb["cancel_bid_vol"] + eb["cancel_ask_vol"]

    cont_ts = ts[cont]
    avg_sec = float(np.median(np.diff(cont_ts)) / SECOND) if len(cont_ts) > 2 else 1.0
    avg_sec = max(0.05, avg_sec)

    cols = {
        "ts_us": ts,
        "mid": mid,
        "micro_price": eb["micro_price"],
        "weighted_mid": eb["weighted_mid"],
        "spread": eb["spread"],
        "vwap": vwap,
        "bar_vwap": eb["bar_vwap"],
        "twap": twap,
        "m4_high": eb["m4_high"],
        "m4_low": eb["m4_low"],
        "bid1_px": eb["bid1_px"],
        "ask1_px": eb["ask1_px"],
        "bid1_qty": eb["bid1_qty"],
        "ask1_qty": eb["ask1_qty"],
        "bid5_qty": eb["bid5_qty"],
        "ask5_qty": eb["ask5_qty"],
        "bid10_qty": eb["bid10_qty"],
        "ask10_qty": eb["ask10_qty"],
        "buy_vol": eb["buy_vol"],
        "sell_vol": eb["sell_vol"],
        "total_vol": tot_v_bar,
        "big_buy_vol": eb["big_buy_vol"],
        "big_sell_vol": eb["big_sell_vol"],
        "cvd": cvd,
        "add_bid_vol": eb["add_bid_vol"],
        "add_ask_vol": eb["add_ask_vol"],
        "cancel_bid_vol": eb["cancel_bid_vol"],
        "cancel_ask_vol": eb["cancel_ask_vol"],
        "cancel_vol": cancel_vol,
        "cancel_to_add_ratio": eb["cancel_to_add_ratio"],
        "ofi_1": eb["ofi_1"],
        "ofi_5": eb["ofi_5"],
        "depth_imb_1": eb["depth_imb_1"],
        "depth_imb_5": eb["depth_imb_5"],
        "depth_imb_10": eb["depth_imb_10"],
        "book_slope": eb["book_slope"],
        "absorb_ratio": eb["absorb_ratio"],
        "realized_vol": eb["realized_vol"],
        "trade_count": eb["trade_count"],
        "buy_trade_count": eb["buy_trade_count"],
        "sell_trade_count": eb["sell_trade_count"],
        "add_count": eb["add_count"],
        "cancel_count": eb["cancel_count"],
        "far_cancel_ask": eb["far_cancel_ask"],
        "far_cancel_bid": eb["far_cancel_bid"],
        "seal_cancel_bid": eb["seal_cancel_bid"],
        "seal_cancel_ask": eb["seal_cancel_ask"],
    }
    return FeatureGrid(
        grid=g,
        n_bars=m,
        ts_us=ts,
        is_continuous=cont,
        segment_ids=seg_ids,
        cols=_finalize_grid_cols(cols, cal.qty_scale),
        bar_sec_approx=avg_sec,
        calendar=tape.calendar,
        end_event_idxs=stops,
    )
