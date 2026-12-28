"""Multi-grid feature matrix builder for Alpha runtime: 1s, 100ms, 500ms, event_bar, volume_bar."""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np

from ..adapters.schema import ASK, BID, KIND_CANCEL, KIND_FILL
from ..engine.clock import SECOND, get_calendar
from ..engine.orderbook import MarketTape

VALID_GRIDS = ("1s", "100ms", "500ms", "event_bar", "volume_bar")


@dataclass
class FeatureGrid:
    grid: str
    n_bars: int
    ts_us: np.ndarray          # int64[n_bars] bar close timestamp
    is_continuous: np.ndarray  # bool[n_bars]
    cols: dict[str, np.ndarray]
    bar_sec_approx: float
    calendar: str = "CN_ASHARE"


def build_feature_grid(tape: MarketTape, grid: str = "1s") -> FeatureGrid:
    """Return a strictly causal feature column matrix on the requested time/event/volume grid."""
    g = grid if grid in VALID_GRIDS else "1s"

    if g == "1s":
        p = tape.primitives
        return FeatureGrid(
            grid="1s",
            n_bars=p.n_bars,
            ts_us=p.ts_us,
            is_continuous=p.is_continuous,
            cols=p.as_dict(),
            bar_sec_approx=1.0,
            calendar=tape.calendar,
        )

    if g == "100ms":
        p = tape.primitives_100ms
        d = p.as_dict()
        # Provide derived convenience aliases so 1s formulas also run cleanly on 100ms!
        d.setdefault("vwap", p.mid)
        d.setdefault("twap", p.mid)
        d.setdefault("add_bid_vol", np.zeros_like(p.buy_vol))
        d.setdefault("add_ask_vol", np.zeros_like(p.sell_vol))
        d.setdefault("ofi_5", p.ofi_1)
        d.setdefault(
            "depth_imb_1",
            np.where(p.bid1_qty + p.ask1_qty > 0, (p.bid1_qty - p.ask1_qty) / np.maximum(1.0, p.bid1_qty + p.ask1_qty), 0.0),
        )
        d.setdefault("depth_imb_10", p.depth_imb_5)
        d.setdefault("absorb_ratio", np.where(p.buy_vol > 0, p.buy_vol / (p.ask1_qty + 1.0), 0.0))
        return FeatureGrid(
            grid="100ms",
            n_bars=p.n_bars,
            ts_us=p.ts_us,
            is_continuous=p.is_continuous,
            cols=d,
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
            "vwap": last_of(p.mid),
            "twap": last_of(p.mid),
            "bid1_px": last_of(p.bid1_px),
            "ask1_px": last_of(p.ask1_px),
            "bid1_qty": b1q,
            "ask1_qty": a1q,
            "bid5_qty": last_of(p.bid5_qty),
            "ask5_qty": last_of(p.ask5_qty),
            "buy_vol": bv,
            "sell_vol": sv,
            "total_vol": sum_of(p.total_vol),
            "cvd": last_of(p.cvd),
            "cancel_bid_vol": sum_of(p.cancel_bid_vol),
            "cancel_ask_vol": sum_of(p.cancel_ask_vol),
            "cancel_vol": sum_of(p.cancel_vol),
            "ofi_1": sum_of(p.ofi_1),
            "ofi_5": sum_of(p.ofi_1),
            "depth_imb_1": np.where(b1q + a1q > 0, (b1q - a1q) / np.maximum(1.0, b1q + a1q), 0.0),
            "depth_imb_5": last_of(p.depth_imb_5),
            "depth_imb_10": last_of(p.depth_imb_5),
            "absorb_ratio": np.where(bv > 0, bv / (a1q + 1.0), 0.0) - np.where(sv > 0, sv / (b1q + 1.0), 0.0),
            "far_cancel_ask": sum_of(p.far_cancel_ask),
            "far_cancel_bid": sum_of(p.far_cancel_bid),
            "seal_cancel_bid": sum_of(p.seal_cancel_bid),
            "seal_cancel_ask": sum_of(p.seal_cancel_ask),
        }
        return FeatureGrid(grid="500ms", n_bars=m, ts_us=ts, is_continuous=cont, cols=cols, bar_sec_approx=0.5, calendar=tape.calendar)

    # Event-bar or Volume-bar grids: partition raw event indices cleanly
    n = tape.n
    if n == 0:
        return build_feature_grid(tape, "1s")

    if g == "event_bar":
        step = max(20, min(200, n // 3000))
        stops = np.arange(step, n + 1, step, dtype=np.int64)
        if len(stops) == 0 or stops[-1] < n:
            stops = np.append(stops, n)
        starts = np.empty_like(stops)
        starts[0] = 0
        if len(stops) > 1:
            starts[1:] = stops[:-1]
    else:
        tot_v = int(tape.traded_cum[n])
        if tot_v <= 0:
            return build_feature_grid(tape, "1s")
        v_step = max(100, tot_v // 2000)
        targets = np.arange(v_step, tot_v + 1, v_step, dtype=np.int64)
        stops = np.searchsorted(tape.traded_cum, targets, side="left")
        stops = np.unique(np.clip(stops, 1, n))
        if len(stops) == 0 or stops[-1] < n:
            stops = np.append(stops, n)
        starts = np.empty_like(stops)
        starts[0] = 0
        if len(stops) > 1:
            starts[1:] = stops[:-1]

    m = len(stops)
    end_ev = np.clip(stops - 1, 0, n - 1)
    ts = tape.ts_us[end_ev].astype(np.int64)
    cal = get_calendar(tape.calendar)
    cont = (ts >= cal.continuous_start_s * SECOND) & (ts < cal.close_auction_start_s * SECOND)

    # Map closing event to 100ms bar for fast O(1) quote/depth lookup
    b100 = np.clip(ts // 100_000, 0, tape.primitives_100ms.n_bars - 1)
    p100 = tape.primitives_100ms

    # Exact flow sums via prefix sums on raw events
    is_fill = tape.kind == KIND_FILL
    is_can = tape.kind == KIND_CANCEL
    buy_ev = np.where(is_fill & (tape.aggressor == BID), tape.qty, 0).astype(np.float64)
    sell_ev = np.where(is_fill & (tape.aggressor == ASK), tape.qty, 0).astype(np.float64)
    cb_ev = np.where(is_can & (tape.side == BID), tape.qty, 0).astype(np.float64)
    ca_ev = np.where(is_can & (tape.side == ASK), tape.qty, 0).astype(np.float64)
    fa_ev = np.where((tape.is_far_cancel == 1) & (tape.side == ASK), tape.qty, 0).astype(np.float64)
    fb_ev = np.where((tape.is_far_cancel == 1) & (tape.side == BID), tape.qty, 0).astype(np.float64)

    def range_sum(arr: np.ndarray) -> np.ndarray:
        cs = np.concatenate(([0.0], np.cumsum(arr)))
        return cs[stops] - cs[starts]

    bv = range_sum(buy_ev)
    sv = range_sum(sell_ev)
    cb = range_sum(cb_ev)
    ca = range_sum(ca_ev)
    fa = range_sum(fa_ev)
    fb = range_sum(fb_ev)

    mid = np.where(tape.mid_tick[end_ev] > 0, tape.mid_tick[end_ev] / 100.0, p100.mid[b100])
    b1p = np.where(tape.best_bid_tick[end_ev] > 0, tape.best_bid_tick[end_ev] / 100.0, p100.bid1_px[b100])
    a1p = np.where(tape.best_ask_tick[end_ev] > 0, tape.best_ask_tick[end_ev] / 100.0, p100.ask1_px[b100])
    sp = np.maximum(0.0, a1p - b1p)
    b1q = p100.bid1_qty[b100]
    a1q = p100.ask1_qty[b100]
    cvd = tape.cvd_cum[stops].astype(np.float64)
    tot_v_bar = (tape.traded_cum[stops] - tape.traded_cum[starts]).astype(np.float64)

    # Approximate avg seconds per bar during continuous session
    cont_ts = ts[cont]
    avg_sec = float(np.median(np.diff(cont_ts)) / SECOND) if len(cont_ts) > 2 else 1.0
    avg_sec = max(0.05, avg_sec)

    cols = {
        "ts_us": ts,
        "mid": mid,
        "micro_price": p100.micro_price[b100],
        "spread": sp,
        "vwap": np.where(tape.traded_cum[stops] > 0, (tape.vwap_pv_cum[stops] / np.maximum(1, tape.traded_cum[stops])) / 100.0, mid),
        "twap": mid,
        "bid1_px": b1p,
        "ask1_px": a1p,
        "bid1_qty": b1q,
        "ask1_qty": a1q,
        "bid5_qty": p100.bid5_qty[b100],
        "ask5_qty": p100.ask5_qty[b100],
        "buy_vol": bv,
        "sell_vol": sv,
        "total_vol": tot_v_bar,
        "cvd": cvd,
        "cancel_bid_vol": cb,
        "cancel_ask_vol": ca,
        "cancel_vol": cb + ca,
        "ofi_1": bv - sv + (b1q - np.roll(b1q, 1)) - (a1q - np.roll(a1q, 1)),
        "ofi_5": bv - sv,
        "depth_imb_1": np.where(b1q + a1q > 0, (b1q - a1q) / np.maximum(1.0, b1q + a1q), 0.0),
        "depth_imb_5": p100.depth_imb_5[b100],
        "depth_imb_10": p100.depth_imb_5[b100],
        "absorb_ratio": np.where(bv > 0, bv / (a1q + 1.0), 0.0) - np.where(sv > 0, sv / (b1q + 1.0), 0.0),
        "far_cancel_ask": fa,
        "far_cancel_bid": fb,
        "seal_cancel_bid": p100.seal_cancel_bid[b100],
        "seal_cancel_ask": p100.seal_cancel_ask[b100],
    }
    cols["ofi_1"][0] = 0.0
    return FeatureGrid(grid=g, n_bars=m, ts_us=ts, is_continuous=cont, cols=cols, bar_sec_approx=avg_sec, calendar=tape.calendar)
