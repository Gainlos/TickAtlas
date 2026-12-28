"""Multi-scale faithful frame computation supporting Physical, Event, and Volume clocks.

Produces:
  - Dynamic-window compact heatmap texture matrix (RG8 encoded: intensity + side)
  - Genuine TW-Avg / Max (with peak timestamp) / Last aggregation modes
  - Genuine M4 price extremum envelope (first, min, max, last) per column
  - Far-depth (>Ask10 / <Bid10) net cancellation radar pulses
  - Synchronized subchart tracks (CVD, Buy/Sell Vol, Cancel Vol, OFI, Spread, Alpha)
  - Transparent Trust Contract metadata
"""

from __future__ import annotations

import base64
from typing import Any

import numpy as np

from ..adapters.schema import ASK, BID, KIND_ADD, KIND_CANCEL, KIND_FILL
from .clock import CONTINUOUS_START_US, DAY_BUFFER_END_S, SECOND, TRADING_END_US, format_session_us
from .orderbook import MarketTape

BUDGET_COLS = 640
PHYSICAL_STEPS_US = [
    1_000, 2_000, 5_000, 10_000, 20_000, 50_000, 100_000, 200_000, 500_000,
    1_000_000, 2_000_000, 5_000_000, 10_000_000, 15_000_000, 30_000_000,
    60_000_000, 120_000_000, 300_000_000,
]


def _encode_heatmap_rg8(
    cols_levels: list[dict[tuple[int, int], float]],
    low_tick: int,
    high_tick: int,
    log_cap: float,
) -> tuple[str, int, int]:
    """Pack [n_cols x n_ticks] into tightly packed RG8 (2 bytes/texel) base64 for WebGL2.

    Byte 0 (R): log-normalized intensity [0..255]
    Byte 1 (G): 255 = Ask, 1 = Bid, 0 = Empty, 128 = Both sides appeared in column
    """
    n_cols = len(cols_levels)
    n_ticks = max(1, high_tick - low_tick + 1)
    # Row-major: y=0 is low_tick (bottom in WebGL UV), x=0..n_cols-1
    tex = np.zeros((n_ticks, n_cols, 2), dtype=np.uint8)
    inv_log = 255.0 / max(1.0, log_cap)

    for c_idx, cell_map in enumerate(cols_levels):
        # Track if both sides exist at same tick within aggregated bin
        per_tick: dict[int, tuple[float, int]] = {}
        for (sd, tk), qty in cell_map.items():
            if tk < low_tick or tk > high_tick or qty <= 0:
                continue
            prev = per_tick.get(tk)
            if prev is None:
                per_tick[tk] = (qty, 255 if sd == ASK else 1)
            else:
                per_tick[tk] = (max(prev[0], qty), 128)
        for tk, (qty, side_code) in per_tick.items():
            y = tk - low_tick
            val = int(min(255.0, np.log1p(qty) * inv_log))
            if val == 0 and qty > 0:
                val = 1
            tex[y, c_idx, 0] = val
            tex[y, c_idx, 1] = side_code

    return base64.b64encode(tex.tobytes()).decode("ascii"), n_cols, n_ticks


def compute_frame(
    tape: MarketTape,
    clock: str = "physical",
    start: float | None = None,
    end: float | None = None,
    agg: str = "tw_avg",
    max_cols: int = BUDGET_COLS,
    focus_order_id: int | None = None,
    color_scale_max_qty: float | None = None,
    alpha_series: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Compute a complete, multi-scale faithful frame for the requested clock and range."""
    if tape.n == 0:
        return {"empty": True}

    clock = clock if clock in ("physical", "event", "volume") else "physical"
    agg = agg if agg in ("tw_avg", "max", "last") else "tw_avg"
    max_cols = max(64, min(960, int(max_cols)))

    # 1. Resolve viewport range in the active clock coordinate system
    if clock == "physical":
        domain_min, domain_max = 0.0, float(TRADING_END_US)
        c_start = float(CONTINUOUS_START_US if start is None else start)
        c_end = float(TRADING_END_US if end is None else end)
        c_start = max(domain_min, min(domain_max - 200_000, c_start))
        c_end = max(c_start + 200_000, min(float(DAY_BUFFER_END_S * SECOND), c_end))
        first_idx = max(0, tape.before(int(c_start)) + 1)
        stop_idx = min(tape.n, tape.before(int(c_end)) + 1)
    elif clock == "event":
        domain_min, domain_max = 0.0, float(tape.n)
        c_start = float(0 if start is None else start)
        c_end = float(tape.n if end is None else end)
        c_start = max(0.0, min(max(0.0, tape.n - 20.0), c_start))
        c_end = max(c_start + min(20.0, float(tape.n)), min(float(tape.n), c_end))
        first_idx = int(np.floor(c_start))
        stop_idx = int(np.ceil(c_end))
    else:
        total_vol = int(tape.traded_cum[tape.n])
        domain_min, domain_max = 0.0, float(max(1, total_vol))
        c_start = float(0 if start is None else start)
        c_end = float(max(1, total_vol) if end is None else end)
        c_start = max(0.0, min(max(0.0, domain_max - 100.0), c_start))
        c_end = max(c_start + min(100.0, domain_max), min(domain_max, c_end))
        first_idx = int(np.searchsorted(tape.traded_cum, c_start, side="left"))
        first_idx = max(0, min(tape.n - 1, first_idx - 1 if first_idx > 0 else 0))
        stop_idx = int(np.searchsorted(tape.traded_cum, c_end, side="right"))
        stop_idx = max(first_idx + 1, min(tape.n, stop_idx))

    visible_events = max(0, stop_idx - first_idx)
    raw_mode = visible_events <= max_cols and (
        clock == "event"
        or (clock == "physical" and (c_end - c_start) <= 15 * SECOND)
        or (clock == "volume" and visible_events <= 320)
    )

    cols_levels: list[dict[tuple[int, int], float]] = []
    col_meta: list[dict[str, Any]] = []
    m4_o: list[float] = []
    m4_h: list[float] = []
    m4_l: list[float] = []
    m4_c: list[float] = []
    mid_line: list[float] = []
    vwap_line: list[float] = []
    twap_line: list[float] = []
    best_bid_line: list[float] = []
    best_ask_line: list[float] = []
    cvd_line: list[float] = []
    buy_vol_col: list[float] = []
    sell_vol_col: list[float] = []
    cancel_vol_col: list[float] = []
    ofi_col: list[float] = []
    spread_col: list[float] = []
    far_ask_col: list[float] = []
    far_bid_col: list[float] = []
    col_starts: list[float] = []
    col_ends: list[float] = []
    col_end_idxs: list[int] = []

    low_tick = 10**9
    high_tick = -10**9
    step_label = "1:1 逐笔"

    def _update_tick_bounds(level_map: dict[tuple[int, int], float], tk_a: int = 0, tk_b: int = 0) -> None:
        nonlocal low_tick, high_tick
        # Track bounds across top 12 bids & top 12 asks to keep Y-axis focused on active core book
        b_ticks = sorted([tk for (sd, tk), q in level_map.items() if sd == BID and q > 0], reverse=True)[:12]
        a_ticks = sorted([tk for (sd, tk), q in level_map.items() if sd == ASK and q > 0])[:12]
        for tk in b_ticks + a_ticks:
            if tk < low_tick:
                low_tick = tk
            if tk > high_tick:
                high_tick = tk
        for tk in (tk_a, tk_b):
            if tk > 0:
                if tk < low_tick:
                    low_tick = tk
                if tk > high_tick:
                    high_tick = tk

    pyr = tape.pyramid
    prim = tape.primitives

    def _merge_seconds_range(s0: int, s1: int) -> tuple[dict[tuple[int, int], float], dict[str, Any]]:
        """Merge pre-computed 1s pyramid cells over [s0, s1) with exact TW-Avg / Max / Last."""
        s0 = max(0, min(pyr.n_seconds - 1, s0))
        s1 = max(s0 + 1, min(pyr.n_seconds, s1))
        # Aggregate cells
        agg_area: dict[tuple[int, int], float] = {}
        agg_dur: dict[tuple[int, int], int] = {}
        agg_peak: dict[tuple[int, int], int] = {}
        agg_last: dict[tuple[int, int], int] = {}
        tot_add = 0
        tot_fill = 0
        tot_cancel = 0

        off0 = int(pyr.sec_offsets[s0])
        off1 = int(pyr.sec_offsets[s1])
        p_side = pyr.side
        p_tick = pyr.tick
        p_area = pyr.tw_area
        p_dur = pyr.active_us
        p_pk = pyr.peak_qty
        p_last = pyr.last_qty
        p_add = pyr.add_qty
        p_fill = pyr.fill_qty
        p_can = pyr.cancel_qty

        for j in range(off0, off1):
            key = (int(p_side[j]), int(p_tick[j]))
            agg_area[key] = agg_area.get(key, 0.0) + float(p_area[j])
            agg_dur[key] = agg_dur.get(key, 0) + int(p_dur[j])
            pk = int(p_pk[j])
            if pk > agg_peak.get(key, 0):
                agg_peak[key] = pk
            agg_last[key] = int(p_last[j])
            tot_add += int(p_add[j])
            tot_fill += int(p_fill[j])
            tot_cancel += int(p_can[j])

        span_us = (s1 - s0) * SECOND
        level_map: dict[tuple[int, int], float] = {}
        if agg == "tw_avg":
            for key, area_v in agg_area.items():
                if area_v > 0:
                    level_map[key] = area_v / span_us
        elif agg == "max":
            for key, pk_v in agg_peak.items():
                if pk_v > 0:
                    level_map[key] = float(pk_v)
        else:
            for key, lq_v in agg_last.items():
                if lq_v > 0:
                    level_map[key] = float(lq_v)

        # M4 price points over [s0, s1)
        tr_slice = prim.has_trade[s0:s1]
        if np.any(tr_slice):
            idxs = np.nonzero(tr_slice)[0] + s0
            fo = float(prim.m4_open[idxs[0]])
            fh = float(np.max(prim.m4_high[idxs]))
            fl = float(np.min(prim.m4_low[idxs]))
            fc = float(prim.m4_close[idxs[-1]])
        else:
            ref = float(prim.m4_close[s1 - 1])
            fo = fh = fl = fc = ref

        ev_cnt = int(np.sum(prim.event_count[s0:s1]))
        buy_v = float(np.sum(prim.buy_vol[s0:s1]))
        sell_v = float(np.sum(prim.sell_vol[s0:s1]))
        can_v = float(np.sum(prim.cancel_vol[s0:s1]))
        ofi_v = float(np.sum(prim.ofi_1[s0:s1]))
        f_ask = float(np.sum(prim.far_cancel_ask[s0:s1]))
        f_bid = float(np.sum(prim.far_cancel_bid[s0:s1]))

        return level_map, {
            "m4": (fo, fh, fl, fc),
            "mid": float(prim.mid[s1 - 1]),
            "vwap": float(prim.vwap[s1 - 1]),
            "twap": float(prim.twap[s1 - 1]),
            "bid1": float(prim.bid1_px[s1 - 1]),
            "ask1": float(prim.ask1_px[s1 - 1]),
            "spread": float(prim.spread[s1 - 1]),
            "cvd": float(prim.cvd[s1 - 1]),
            "buyVol": buy_v,
            "sellVol": sell_v,
            "cancelVol": can_v,
            "ofi": ofi_v,
            "farAsk": f_ask,
            "farBid": f_bid,
            "events": ev_cnt,
            "addQty": tot_add,
            "fillQty": tot_fill,
            "cancelQty": tot_cancel,
            "endIdx": int(prim.event_end_idx[s1 - 1]),
        }

    def _emit_from_event_slice(l_coord: float, r_coord: float, i0: int, i1: int, t_end_us: int) -> None:
        """Exact book + M4 + flow computation over event indices [i0, i1)."""
        ref_idx = max(0, i1 - 1) if i1 > 0 else 0
        bk = tape.book_l2_at(i1 - 1, depth=15)
        level_map: dict[tuple[int, int], float] = {}
        for p, q in bk["bids"]:
            level_map[(BID, p)] = float(q)
        for p, q in bk["asks"]:
            level_map[(ASK, p)] = float(q)

        b1 = bk["bids"][0][0] if bk["bids"] else 0
        a1 = bk["asks"][0][0] if bk["asks"] else 0
        _update_tick_bounds(level_map, b1, a1)

        # Trade prices inside [i0, i1) for M4
        buy_v = 0.0
        sell_v = 0.0
        can_v = 0.0
        f_ask = 0.0
        f_bid = 0.0
        fo = fh = fl = fc = 0.0
        for j in range(i0, i1):
            kd = int(tape.kind[j])
            q = float(tape.qty[j])
            if kd == KIND_FILL and tape.tick[j] > 0:
                px = int(tape.tick[j]) / 100.0
                if fo == 0.0:
                    fo = fh = fl = fc = px
                else:
                    if px > fh:
                        fh = px
                    if px < fl:
                        fl = px
                    fc = px
                ag = int(tape.aggressor[j])
                if ag == BID:
                    buy_v += q
                elif ag == ASK:
                    sell_v += q
            elif kd == KIND_CANCEL:
                can_v += q
                if tape.is_far_cancel[j]:
                    if int(tape.side[j]) == ASK:
                        f_ask += q
                    else:
                        f_bid += q

        mid_px = (b1 + a1) / 200.0 if (b1 > 0 and a1 > 0) else (b1 / 100.0 if b1 else a1 / 100.0)
        if fo == 0.0:
            fo = fh = fl = fc = mid_px

        sec_end = min(prim.n_bars - 1, max(0, t_end_us // SECOND))
        cols_levels.append(level_map)
        col_starts.append(l_coord)
        col_ends.append(r_coord)
        col_end_idxs.append(i1)
        m4_o.append(fo)
        m4_h.append(fh)
        m4_l.append(fl)
        m4_c.append(fc)
        mid_line.append(mid_px)
        vwap_line.append(tape.vwap_at(i1) if i1 > 0 else mid_px)
        twap_val = tape.twap_at(t_end_us)
        twap_line.append(twap_val if np.isfinite(twap_val) else mid_px)
        best_bid_line.append(b1 / 100.0)
        best_ask_line.append(a1 / 100.0)
        cvd_line.append(float(tape.cvd_cum[i1]))
        buy_vol_col.append(buy_v)
        sell_vol_col.append(sell_v)
        cancel_vol_col.append(can_v)
        ofi_col.append(float(prim.ofi_1[sec_end]) if raw_mode is False else (buy_v - sell_v))
        spread_col.append((a1 - b1) / 100.0 if (a1 > 0 and b1 > 0) else 0.0)
        far_ask_col.append(f_ask)
        far_bid_col.append(f_bid)
        col_meta.append({
            "tStart": format_session_us(int(tape.ts_us[i0]) if i0 < tape.n else t_end_us, 3),
            "tEnd": format_session_us(t_end_us, 3),
            "events": i1 - i0,
            "firstIdx": i0,
            "stopIdx": i1,
        })

    # 2. Build columns according to clock & raw/aggregated mode
    if raw_mode:
        step_label = "1:1 无损逐笔"
        if clock == "event":
            for j in range(first_idx, stop_idx):
                _emit_from_event_slice(float(j), float(j + 1), j, j + 1, int(tape.ts_us[j]))
        elif clock == "physical":
            # Group co-timestamped events into exact timestamp intervals
            l_t = int(c_start)
            j = first_idx
            if j < stop_idx and int(tape.ts_us[j]) > l_t:
                _emit_from_event_slice(float(l_t), float(tape.ts_us[j]), j, j, int(tape.ts_us[j]))
                l_t = int(tape.ts_us[j])
            while l_t < int(c_end):
                nxt = min(tape.after(l_t), stop_idx)
                r_t = int(tape.ts_us[nxt]) if nxt < stop_idx else int(c_end)
                if r_t > l_t:
                    _emit_from_event_slice(float(l_t), float(r_t), j, nxt, r_t)
                l_t = r_t
                j = nxt
                if j >= stop_idx and l_t >= int(c_end):
                    break
        else:
            # Volume clock raw mode: assign tiny equal sub-width inside identical traded_cum runs
            for j in range(first_idx, stop_idx):
                v0 = float(tape.traded_cum[j])
                v1 = float(tape.traded_cum[j + 1])
                _emit_from_event_slice(v0, max(v0 + 0.01, v1), j, j + 1, int(tape.ts_us[j]))
    else:
        if clock == "physical":
            span = c_end - c_start
            step = next((s for s in PHYSICAL_STEPS_US if span / s <= max_cols), PHYSICAL_STEPS_US[-1])
            step_label = f"{step // SECOND}s/列" if step >= SECOND else f"{step // 1000}ms/列"
            if step >= SECOND:
                step_s = step // SECOND
                cur_t = int(c_start)
                while cur_t < int(c_end):
                    nxt_t = min(int(c_end), ((cur_t // step) + 1) * step)
                    s0 = cur_t // SECOND
                    s1 = max(s0 + 1, (nxt_t + SECOND - 1) // SECOND)
                    lmap, info = _merge_seconds_range(s0, s1)
                    _update_tick_bounds(lmap, int(round(info["bid1"] * 100)), int(round(info["ask1"] * 100)))
                    cols_levels.append(lmap)
                    col_starts.append(float(cur_t))
                    col_ends.append(float(nxt_t))
                    col_end_idxs.append(info["endIdx"])
                    fo, fh, fl, fc = info["m4"]
                    m4_o.append(fo)
                    m4_h.append(fh)
                    m4_l.append(fl)
                    m4_c.append(fc)
                    mid_line.append(info["mid"])
                    vwap_line.append(info["vwap"])
                    twap_line.append(info["twap"])
                    best_bid_line.append(info["bid1"])
                    best_ask_line.append(info["ask1"])
                    cvd_line.append(info["cvd"])
                    buy_vol_col.append(info["buyVol"])
                    sell_vol_col.append(info["sellVol"])
                    cancel_vol_col.append(info["cancelVol"])
                    ofi_col.append(info["ofi"])
                    spread_col.append(info["spread"])
                    far_ask_col.append(info["farAsk"])
                    far_bid_col.append(info["farBid"])
                    col_meta.append({
                        "tStart": format_session_us(cur_t, 0),
                        "tEnd": format_session_us(nxt_t, 0, closing=(nxt_t == 8100 * SECOND)),
                        "events": info["events"],
                        "addQty": info["addQty"],
                        "fillQty": info["fillQty"],
                        "cancelQty": info["cancelQty"],
                        "stopIdx": info["endIdx"],
                    })
                    cur_t = nxt_t
            else:
                cur_t = int(c_start)
                i_cur = first_idx
                while cur_t < int(c_end):
                    nxt_t = min(int(c_end), ((cur_t // step) + 1) * step)
                    i_nxt = min(tape.n, tape.before(nxt_t) + 1)
                    _emit_from_event_slice(float(cur_t), float(nxt_t), i_cur, i_nxt, nxt_t)
                    cur_t = nxt_t
                    i_cur = i_nxt
        elif clock == "event":
            ev_span = max(1, stop_idx - first_idx)
            step_ev = max(1, int(np.ceil(ev_span / max_cols)))
            step_label = f"{step_ev} 笔/列"
            for i0 in range(first_idx, stop_idx, step_ev):
                i1 = min(stop_idx, i0 + step_ev)
                t_end = int(tape.ts_us[i1 - 1])
                _emit_from_event_slice(float(i0), float(i1), i0, i1, t_end)
        else:
            v_span = max(1.0, c_end - c_start)
            step_v = v_span / max_cols
            step_label = f"{int(round(step_v)):,} 手/列"
            for c_k in range(max_cols):
                v0 = c_start + c_k * step_v
                v1 = c_start + (c_k + 1) * step_v
                i0 = int(np.searchsorted(tape.traded_cum, v0, side="left"))
                i0 = max(first_idx, min(stop_idx, i0))
                i1 = int(np.searchsorted(tape.traded_cum, v1, side="right"))
                i1 = max(i0, min(stop_idx, i1))
                t_end = int(tape.ts_us[max(0, i1 - 1)])
                _emit_from_event_slice(v0, v1, i0, i1, t_end)

    # 3. Collect foreground discrete event markers (trades, cancels, big adds, focus order)
    markers: list[dict[str, Any]] = []
    seen_ev: set[int] = set()

    def _coord_of_event(idx: int) -> float:
        if clock == "physical":
            return float(tape.ts_us[idx])
        if clock == "event":
            return float(idx) + 0.5
        return float(tape.traded_cum[idx + 1])

    def _push_marker(idx: int, tag: str = "") -> None:
        if idx in seen_ev or idx < first_idx or idx >= stop_idx:
            return
        tk = int(tape.tick[idx])
        if tk <= 0:
            return
        seen_ev.add(idx)
        markers.append({
            "idx": int(idx),
            "x": _coord_of_event(idx),
            "tsUs": int(tape.ts_us[idx]),
            "timeStr": format_session_us(int(tape.ts_us[idx]), 6),
            "tick": tk,
            "price": tk / 100.0,
            "qty": int(tape.qty[idx]),
            "kind": int(tape.kind[idx]),
            "side": int(tape.side[idx]),
            "aggressor": int(tape.aggressor[idx]),
            "orderId": int(tape.order_id[idx]),
            "left": int(tape.order_left[idx]),
            "tag": tag,
        })

    if raw_mode:
        for j in range(first_idx, stop_idx):
            _push_marker(j, "raw")
    else:
        # Threshold pass-through: big adds, big cancels, big fills, far cancels (bounded cleanly)
        for arr, tag, limit in (
            (tape.big_cancels, "big_cancel", 320),
            (tape.big_adds, "big_add", 320),
            (tape.big_fills, "big_fill", 480),
        ):
            lo = int(np.searchsorted(arr, first_idx, side="left"))
            hi = int(np.searchsorted(arr, stop_idx, side="left"))
            cnt = hi - lo
            if cnt <= 0:
                continue
            stride = max(1, cnt // limit)
            for k in range(lo, hi, stride):
                _push_marker(int(arr[k]), tag)

    # Always preserve all visible events of focused order
    if focus_order_id is not None and focus_order_id > 0:
        for idx in tape.order_events_of(int(focus_order_id)):
            _push_marker(int(idx), "focus")

    markers.sort(key=lambda m: m["idx"])

    # Ensure valid tick bounds with margin
    if low_tick > high_tick:
        ref_t = int(round(tape.stats["close"] * 100)) or 2500
        low_tick, high_tick = ref_t - 10, ref_t + 10
    margin = max(2, int(np.ceil((high_tick - low_tick) * 0.08)))
    low_tick = max(1, low_tick - margin)
    high_tick = high_tick + margin

    # Encode dynamic-window WebGL2 RG8 texture using locked log color scale
    log_cap = float(np.log1p(color_scale_max_qty)) if color_scale_max_qty and color_scale_max_qty > 0 else tape.stats["maxLogQty"]
    tex_b64, tex_w, tex_h = _encode_heatmap_rg8(cols_levels, low_tick, high_tick, log_cap)

    # Align active Alpha factor series (supports ANY grid: 1s, 100ms, 500ms, event_bar, volume_bar!)
    alpha_payload = None
    if alpha_series is not None:
        vals_arr: np.ndarray = alpha_series["values"]
        sig_arr: np.ndarray | None = alpha_series.get("signals")
        ts_arr: np.ndarray = alpha_series["ts_us"]
        aligned_vals: list[float | None] = []
        aligned_sigs: list[int] = []
        for idx_end in col_end_idxs:
            ev_i = max(0, min(tape.n - 1, idx_end - 1))
            t_ev = int(tape.ts_us[ev_i])
            pos = int(np.searchsorted(ts_arr, t_ev, side="right")) - 1
            if pos < 0:
                aligned_vals.append(None)
                aligned_sigs.append(0)
            else:
                v = float(vals_arr[pos])
                aligned_vals.append(v if np.isfinite(v) else None)
                aligned_sigs.append(int(sig_arr[pos]) if sig_arr is not None else 0)
        alpha_payload = {
            "id": alpha_series["id"],
            "name": alpha_series["name"],
            "grid": alpha_series.get("grid", "1s"),
            "render": alpha_series["render"],
            "threshold": alpha_series["threshold"],
            "values": aligned_vals,
            "signals": aligned_sigs,
        }

    return {
        "empty": False,
        "clock": clock,
        "agg": agg,
        "range": {"start": c_start, "end": c_end, "domainMin": domain_min, "domainMax": domain_max},
        "eventRange": {"first": first_idx, "stop": stop_idx, "visible": visible_events},
        "priceBounds": {
            "lowTick": low_tick,
            "highTick": high_tick,
            "low": low_tick / 100.0,
            "high": high_tick / 100.0,
            "limitUp": tape.limit_up_tick / 100.0 if tape.limit_up_tick else 0.0,
            "limitDown": tape.limit_down_tick / 100.0 if tape.limit_down_tick else 0.0,
        },
        "heatmap": {
            "width": tex_w,
            "height": tex_h,
            "encoding": "rg8_base64",
            "logCap": log_cap,
            "data": tex_b64,
        },
        "columns": {
            "starts": col_starts,
            "ends": col_ends,
            "endIdxs": col_end_idxs,
            "m4Open": m4_o,
            "m4High": m4_h,
            "m4Low": m4_l,
            "m4Close": m4_c,
            "mid": mid_line,
            "vwap": vwap_line,
            "twap": twap_line,
            "bestBid": best_bid_line,
            "bestAsk": best_ask_line,
            "cvd": cvd_line,
            "buyVol": buy_vol_col,
            "sellVol": sell_vol_col,
            "cancelVol": cancel_vol_col,
            "ofi": ofi_col,
            "spread": spread_col,
            "farCancelAsk": far_ask_col,
            "farCancelBid": far_bid_col,
            "meta": col_meta,
        },
        "markers": markers,
        "alpha": alpha_payload,
        "trust": {
            "isLossless": raw_mode,
            "clock": clock,
            "aggMode": "raw_1_to_1" if raw_mode else agg,
            "stepLabel": step_label,
            "timeStandard": "ExchangeTime (t-Δt, t]",
            "hasAggressor": tape.capabilities.has_aggressor,
            "visibleEvents": visible_events,
            "colCount": tex_w,
        },
    }
