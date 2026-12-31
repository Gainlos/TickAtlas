"""Single-Sided Execution Alpha (Arrival/TWAP) & Stateful Intraday Portfolio/Inventory Simulator (v0.9).

Bridges microstructure Alpha research to real institutional execution desks & intraday trading:
  1. `simulate_execution_alpha`:
     Evaluates an Alpha factor as a single-sided parent-order execution signal (e.g. A-share
     institutional rebalance / algorithmic TWAP replacement) — NO round-trip stamp duty!
     Compares Alpha-timed passive/aggressive order routing against passive-only and TWAP
     benchmarks on both Buy and Sell schedules (`vsTwapBps`, `vsArrivalBps`, `passiveRatioPct`).
  2. `simulate_portfolio`:
     Stateful event-driven intraday inventory & portfolio simulator with market-aware rules:
       - CN A-share equities: T0 base-inventory mode (`base_inventory_lots > 0`, exact 5bp sell
         stamp duty, respects intraday T+1 sell cap) or Long-Only mode.
       - CN ETFs / US Equities / CME Futures / Crypto: full Long-Short inventory simulator.
     Enforces max position limits, signal-reversal flips, max holding horizon, lunch/EOD
     flattening, and computes true Net PnL, Sharpe, Max Drawdown, Turnover, and Equity Curve.
"""

from __future__ import annotations

import math
from typing import Any

import numpy as np

from ..engine.clock import SECOND, format_session_us, get_calendar
from ..engine.orderbook import MarketTape


def _quotes_on_bars(tape: MarketTape, bar_ts: np.ndarray, latency_ms: int) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    px_scale = float(max(1, get_calendar(tape.calendar).price_scale))
    target_us = bar_ts + max(0, int(latency_ms)) * 1000
    idxs = np.searchsorted(tape.ts_us, target_us, side="right") - 1
    valid = (idxs >= 0) & (idxs < tape.n)
    safe = np.clip(idxs, 0, max(0, tape.n - 1))
    b1 = np.where(valid, tape.best_bid_tick[safe] / px_scale, np.nan)
    a1 = np.where(valid, tape.best_ask_tick[safe] / px_scale, np.nan)
    ok = valid & (b1 > 0) & (a1 > 0) & (a1 > b1)
    mid = np.where(ok, (b1 + a1) * 0.5, np.nan)
    return np.where(ok, b1, np.nan), np.where(ok, a1, np.nan), mid


def _sim_one_side_schedule(
    side: int,  # +1 buy parent order, -1 sell parent order
    cont_idxs: np.ndarray,
    bar_ts: np.ndarray,
    b1: np.ndarray,
    a1: np.ndarray,
    mid: np.ndarray,
    signals: np.ndarray,
    values: np.ndarray,
    direction: int,
    n_slices: int,
    maker_fee_bps: float,
    taker_fee_bps: float,
) -> dict[str, Any]:
    """Simulate splitting a parent order across `n_slices` equal windows using Alpha timing vs TWAP."""
    m = len(cont_idxs)
    if m < max(12, n_slices * 2):
        return {"available": False, "slices": 0}

    dir_mult = 1.0 if direction >= 0 else -1.0
    arrival_mid = float(mid[cont_idxs[0]])
    if not math.isfinite(arrival_mid) or arrival_mid <= 0:
        return {"available": False, "slices": 0}

    # Split continuous indices into n_slices equal chunks
    edges = np.linspace(0, m, n_slices + 1).round().astype(int)
    twap_pxs: list[float] = []
    alpha_pxs: list[float] = []
    alpha_fees: list[float] = []
    twap_fees: list[float] = []
    passive_cnt = 0
    wait_ms_list: list[float] = []

    for s_i in range(n_slices):
        lo, hi = int(edges[s_i]), int(edges[s_i + 1])
        if hi <= lo:
            continue
        sl = cont_idxs[lo:hi]
        sl_b1 = b1[sl]
        sl_a1 = a1[sl]
        sl_mid = mid[sl]
        sl_sig = signals[sl]
        sl_val = values[sl] * dir_mult
        sl_ts = bar_ts[sl]

        # Baseline TWAP: crosses the spread at slice midpoint
        mid_k = len(sl) // 2
        tw_px = float(sl_a1[mid_k] if side > 0 else sl_b1[mid_k])
        if not math.isfinite(tw_px) or tw_px <= 0:
            continue
        twap_pxs.append(tw_px)
        twap_fees.append(max(0.0, taker_fee_bps))

        # Alpha-timed execution inside slice [0..len(sl)-1]:
        # - Buy parent (+1): if signal == +1 (price predicted to rise), cross immediately at a1!
        #   Otherwise post passive at slice-start b1; fills passively if future market asks <= lim
        #   or mid drops strictly below lim (price moves through queue); else cross at slice end.
        # - Sell parent (-1): symmetric (signal == -1 crosses immediately at b1; else passive at a1).
        filled_px = 0.0
        filled_fee = max(0.0, taker_fee_bps)
        used_passive = False
        t0 = int(sl_ts[0])
        t_fill = int(sl_ts[-1])

        lim_px = float(sl_b1[0] if side > 0 else sl_a1[0])
        deadline_k = max(1, int(len(sl) * 0.85))

        for k in range(len(sl)):
            sig_k = int(sl_sig[k])
            val_k = float(sl_val[k]) if math.isfinite(sl_val[k]) else 0.0
            # Urgent alpha trigger in same direction as parent order -> cross immediately before adverse move
            if sig_k == side:
                px_cross = float(sl_a1[k] if side > 0 else sl_b1[k])
                if math.isfinite(px_cross) and px_cross > 0:
                    filled_px = px_cross
                    filled_fee = max(0.0, taker_fee_bps)
                    t_fill = int(sl_ts[k])
                    break
            # Check conservative passive fill (market traded/stepped through our passive limit price)
            if k > 0 and math.isfinite(lim_px) and lim_px > 0:
                if (side > 0 and sl_a1[k] <= lim_px) or (side < 0 and sl_b1[k] >= lim_px):
                    filled_px = lim_px
                    filled_fee = maker_fee_bps
                    used_passive = True
                    t_fill = int(sl_ts[k])
                    break
                # Or price moved strictly through our resting quote (b1 < lim for buy / a1 > lim for sell)
                if (side > 0 and sl_b1[k] < lim_px) or (side < 0 and sl_a1[k] > lim_px):
                    filled_px = lim_px
                    filled_fee = maker_fee_bps
                    used_passive = True
                    t_fill = int(sl_ts[k])
                    break
            # If alpha strongly opposes crossing (wait longer), hold until deadline_k; else cross at deadline_k
            if k >= deadline_k and not (val_k * side < 0 and k < len(sl) - 1):
                px_cross = float(sl_a1[k] if side > 0 else sl_b1[k])
                if math.isfinite(px_cross) and px_cross > 0:
                    filled_px = px_cross
                    filled_fee = max(0.0, taker_fee_bps)
                    t_fill = int(sl_ts[k])
                    break

        if filled_px <= 0.0:
            fallback_px = float(sl_a1[-1] if side > 0 else sl_b1[-1])
            filled_px = fallback_px if (math.isfinite(fallback_px) and fallback_px > 0) else tw_px
            filled_fee = max(0.0, taker_fee_bps)

        if used_passive:
            passive_cnt += 1
        alpha_pxs.append(filled_px)
        alpha_fees.append(filled_fee)
        wait_ms_list.append(max(0.0, (t_fill - t0) / 1000.0))

    n_exec = len(alpha_pxs)
    if n_exec == 0:
        return {"available": False, "slices": 0}

    avg_twap = float(np.mean(twap_pxs))
    avg_alpha = float(np.mean(alpha_pxs))
    # Savings (bps): positive means Alpha execution got a BETTER price than benchmark!
    # Buy (+1): lower price is better => (bench - alpha) / bench
    # Sell (-1): higher price is better => (alpha - bench) / bench
    price_vs_twap = ((avg_twap - avg_alpha) / avg_twap * 10_000.0) if side > 0 else ((avg_alpha - avg_twap) / avg_twap * 10_000.0)
    price_vs_arr = ((arrival_mid - avg_alpha) / arrival_mid * 10_000.0) if side > 0 else ((avg_alpha - arrival_mid) / arrival_mid * 10_000.0)
    fee_saved = float(np.mean(twap_fees) - np.mean(alpha_fees))
    net_vs_twap = price_vs_twap + fee_saved

    return {
        "available": True,
        "slices": n_exec,
        "vsTwapBps": round(net_vs_twap, 2),
        "priceVsTwapBps": round(price_vs_twap, 2),
        "feeSavedBps": round(fee_saved, 2),
        "vsArrivalBps": round(price_vs_arr - float(np.mean(alpha_fees)), 2),
        "passiveRatioPct": round((passive_cnt / n_exec) * 100.0, 1),
        "avgWaitMs": round(float(np.mean(wait_ms_list)), 1),
    }


def simulate_execution_alpha(
    tape: MarketTape,
    bar_ts: np.ndarray,
    cont_mask: np.ndarray,
    values: np.ndarray,
    signals: np.ndarray,
    direction: int = 1,
    latency_ms: int = 0,
    n_slices: int = 24,
    maker_fee_bps: float | None = None,
    taker_fee_bps: float | None = None,
    warmup_exclude_s: int = 0,
) -> dict[str, Any]:
    """Single-sided Execution Alpha report (Buy & Sell parent schedules vs TWAP & Arrival, zero stamp duty)."""
    cal = get_calendar(tape.calendar)
    m_fee = float(cal.default_maker_fee_bps if maker_fee_bps is None else maker_fee_bps)
    t_fee = float(cal.default_taker_fee_bps if taker_fee_bps is None else taker_fee_bps)

    b1, a1, mid = _quotes_on_bars(tape, bar_ts, latency_ms)
    eff_mask = cont_mask & np.isfinite(b1) & np.isfinite(a1) & np.isfinite(mid)
    if warmup_exclude_s > 0:
        eff_mask = eff_mask & (bar_ts >= (cal.continuous_start_s + int(warmup_exclude_s)) * SECOND)

    cont_idxs = np.nonzero(eff_mask)[0]
    if len(cont_idxs) < 20:
        return {"available": False, "reason": "连续竞价有效 bar 数量不足"}

    buy_res = _sim_one_side_schedule(
        +1, cont_idxs, bar_ts, b1, a1, mid, signals, values, direction, n_slices, m_fee, t_fee
    )
    sell_res = _sim_one_side_schedule(
        -1, cont_idxs, bar_ts, b1, a1, mid, signals, values, direction, n_slices, m_fee, t_fee
    )
    if not buy_res.get("available") and not sell_res.get("available"):
        return {"available": False, "reason": "切片盘口不足"}

    legs = [x for x in (buy_res, sell_res) if x.get("available")]
    return {
        "available": True,
        "stampDutyExcluded": True,
        "slices": max(x["slices"] for x in legs),
        "vsTwapBps": round(float(np.mean([x["vsTwapBps"] for x in legs])), 2),
        "priceVsTwapBps": round(float(np.mean([x["priceVsTwapBps"] for x in legs])), 2),
        "feeSavedBps": round(float(np.mean([x["feeSavedBps"] for x in legs])), 2),
        "vsArrivalBps": round(float(np.mean([x["vsArrivalBps"] for x in legs])), 2),
        "passiveRatioPct": round(float(np.mean([x["passiveRatioPct"] for x in legs])), 1),
        "avgWaitMs": round(float(np.mean([x["avgWaitMs"] for x in legs])), 1),
        "buyVsTwapBps": buy_res.get("vsTwapBps", 0.0),
        "sellVsTwapBps": sell_res.get("vsTwapBps", 0.0),
        "buy": buy_res,
        "sell": sell_res,
    }


def simulate_portfolio(
    tape: MarketTape,
    bar_ts: np.ndarray,
    cont_mask: np.ndarray,
    signals: np.ndarray,
    horizon_s: int = 30,
    latency_ms: int = 0,
    max_position_lots: int = 3,
    allow_short: bool | None = None,
    base_inventory_lots: int | None = None,
    maker_fee_bps: float | None = None,
    taker_fee_bps: float | None = None,
    stamp_duty_bps: float | None = None,
    signal_exit: bool = True,
    warmup_exclude_s: int = 0,
) -> dict[str, Any]:
    """Stateful intraday portfolio & inventory simulator with market-aware T0/Long-Only/Long-Short rules."""
    cal = get_calendar(tape.calendar)
    t_fee = float(cal.default_taker_fee_bps if taker_fee_bps is None else taker_fee_bps)
    s_duty = float(cal.default_stamp_duty_bps if stamp_duty_bps is None else stamp_duty_bps)
    max_pos = max(1, int(max_position_lots))

    # Market-aware default short/T0 rules:
    # - A-share equities (with stamp duty): default to T0 base inventory = max_pos (can sell base inventory & buy back)
    # - US / CME / Crypto / A-share ETF: full long-short
    is_cn_stock = cal.is_ashare and cal.default_stamp_duty_bps > 0
    if allow_short is None:
        if is_cn_stock:
            base_inv = max_pos if base_inventory_lots is None else max(0, int(base_inventory_lots))
            eff_allow_short = base_inv > 0
            mode = "cn_t0_inventory" if base_inv > 0 else "cn_long_only"
        else:
            base_inv = 0 if base_inventory_lots is None else max(0, int(base_inventory_lots))
            eff_allow_short = True
            mode = "long_short"
    else:
        eff_allow_short = bool(allow_short)
        base_inv = (max_pos if (is_cn_stock and eff_allow_short) else 0) if base_inventory_lots is None else max(0, int(base_inventory_lots))
        mode = ("cn_t0_inventory" if is_cn_stock else "long_short") if eff_allow_short else "cn_long_only"

    min_pos = -min(max_pos, base_inv) if (is_cn_stock and eff_allow_short) else (-max_pos if eff_allow_short else 0)

    b1, a1, mid = _quotes_on_bars(tape, bar_ts, latency_ms)
    eff_mask = cont_mask & np.isfinite(b1) & np.isfinite(a1) & np.isfinite(mid)
    if warmup_exclude_s > 0:
        eff_mask = eff_mask & (bar_ts >= (cal.continuous_start_s + int(warmup_exclude_s)) * SECOND)

    idxs = np.nonzero(eff_mask)[0]
    if len(idxs) < 10:
        return {
            "available": False,
            "mode": mode,
            "reason": "连续竞价有效行情不足",
        }

    lunch_u = cal.lunch_fold_s * SECOND
    close_u = cal.close_auction_start_s * SECOND
    hor_us = max(1, int(horizon_s)) * SECOND

    # Track normalized 1-lot position & mark-to-market cash in bps relative to initial mid
    ref_mid = float(mid[idxs[0]])
    if ref_mid <= 0:
        return {"available": False, "mode": mode, "reason": "无效初始中价"}

    pos = 0
    avg_entry_px = 0.0
    entry_ts = 0
    realized_gross_bps = 0.0
    total_cost_bps = 0.0
    trade_count = 0
    round_trips = 0
    win_rt = 0
    turnover_lots = 0
    max_abs_pos = 0
    pos_abs_sum = 0.0

    mtm_ts: list[int] = []
    mtm_net: list[float] = []
    mtm_pos: list[int] = []

    def _exec_delta(delta: int, exec_px: float, cur_ts: int) -> None:
        nonlocal pos, avg_entry_px, entry_ts, realized_gross_bps, total_cost_bps
        nonlocal trade_count, round_trips, win_rt, turnover_lots, max_abs_pos
        if delta == 0:
            return
        abs_d = abs(delta)
        trade_count += 1
        turnover_lots += abs_d
        # Commission on every leg; stamp duty ONLY on sell legs (delta < 0)
        leg_cost = (max(0.0, t_fee) + (max(0.0, s_duty) if delta < 0 else 0.0)) * abs_d
        total_cost_bps += leg_cost

        # Case 1: Opening from flat or adding to same-side position
        if pos == 0 or (pos > 0 and delta > 0) or (pos < 0 and delta < 0):
            new_pos = pos + delta
            if pos == 0:
                avg_entry_px = exec_px
                entry_ts = cur_ts
            else:
                avg_entry_px = (abs(pos) * avg_entry_px + abs_d * exec_px) / abs(new_pos)
            pos = new_pos
        else:
            # Closing part/all of existing position (and possibly flipping)
            close_qty = min(abs(pos), abs_d)
            pos_sign = 1 if pos > 0 else -1
            pnl_bps = ((exec_px - avg_entry_px) / max(1e-9, avg_entry_px)) * 10_000.0 * pos_sign * close_qty
            realized_gross_bps += pnl_bps
            round_trips += 1
            rt_est_cost = (2.0 * max(0.0, t_fee) + max(0.0, s_duty)) * close_qty
            if pnl_bps - rt_est_cost > 0:
                win_rt += 1
            rem = abs_d - close_qty
            if rem == 0:
                pos = pos + delta
                if pos == 0:
                    avg_entry_px = 0.0
                    entry_ts = 0
            else:
                pos = (1 if delta > 0 else -1) * rem
                avg_entry_px = exec_px
                entry_ts = cur_ts

        max_abs_pos = max(max_abs_pos, abs(pos))

    n_iter = len(idxs)
    for k_i, idx in enumerate(idxs):
        t = int(bar_ts[idx])
        bp = float(b1[idx])
        ap = float(a1[idx])
        mp = float(mid[idx])
        sig = int(signals[idx])

        # Mandatory flatten before lunch break or close auction
        next_t = int(bar_ts[idxs[k_i + 1]]) if k_i + 1 < n_iter else close_u
        near_lunch = lunch_u > 0 and t <= lunch_u and (next_t > lunch_u or (lunch_u - t) <= 10 * SECOND)
        near_close = (k_i == n_iter - 1) or (close_u - t <= 10 * SECOND)

        if pos != 0 and (near_lunch or near_close):
            flat_px = bp if pos > 0 else ap
            _exec_delta(-pos, flat_px, t)
        else:
            # Time-based horizon exit if held >= horizon_s and signal no longer confirms current side
            if pos != 0 and entry_ts > 0 and (t - entry_ts) >= hor_us:
                pos_sign = 1 if pos > 0 else -1
                if sig != pos_sign:
                    flat_px = bp if pos > 0 else ap
                    _exec_delta(-pos, flat_px, t)

            # Signal-driven entry / scaling / reversal (blocked during final flatten buffer)
            if sig != 0 and not near_lunch and not near_close:
                if sig > 0:
                    if pos < 0 and signal_exit:
                        # Flatten short (and optionally flip +1)
                        target = min(max_pos, 1)
                        _exec_delta(target - pos, ap, t)
                    elif pos < max_pos:
                        # Add 1 lot long (cooldown >= horizon_s / 2 when scaling same side)
                        if pos == 0 or (t - entry_ts) >= max(5 * SECOND, hor_us // 2):
                            _exec_delta(1, ap, t)
                else:  # sig < 0
                    if pos > 0 and signal_exit:
                        target = max(min_pos, -1) if eff_allow_short else 0
                        _exec_delta(target - pos, bp, t)
                    elif pos > min_pos:
                        if pos == 0 or (t - entry_ts) >= max(5 * SECOND, hor_us // 2):
                            _exec_delta(-1, bp, t)

        # Mark-to-market equity at bar close
        unrealized = 0.0
        if pos != 0 and avg_entry_px > 0:
            liq_px = bp if pos > 0 else ap
            pos_sign = 1 if pos > 0 else -1
            unrealized = ((liq_px - avg_entry_px) / avg_entry_px) * 10_000.0 * pos_sign * abs(pos)
        net_now = realized_gross_bps + unrealized - total_cost_bps
        mtm_ts.append(t)
        mtm_net.append(net_now)
        mtm_pos.append(pos)
        pos_abs_sum += abs(pos)

    eq = np.asarray(mtm_net, dtype=np.float64)
    peaks = np.maximum.accumulate(np.concatenate(([0.0], eq)))[1:]
    dd = peaks - eq
    max_dd = float(np.max(dd)) if len(dd) else 0.0

    # Compute 1-minute bucketed returns for stable intraday Sharpe (annualized by 240 trading days)
    ts_arr = np.asarray(mtm_ts, dtype=np.int64)
    min_buckets = ts_arr // (60 * SECOND)
    _, last_in_min = np.unique(min_buckets[::-1], return_index=True)
    last_in_min = (len(min_buckets) - 1) - np.sort(last_in_min)
    last_in_min = np.sort(last_in_min)
    min_eq = eq[last_in_min]
    if len(min_eq) >= 5:
        min_rets = np.diff(np.concatenate(([0.0], min_eq)))
        sd = float(np.std(min_rets, ddof=1))
        bars_per_day = max(1.0, float(len(min_rets)))
        sharpe = (float(np.mean(min_rets)) / sd) * math.sqrt(bars_per_day * 240.0) if sd > 1e-8 else 0.0
    else:
        sharpe = 0.0

    # Downsample equity curve to <= 120 points for UI chart
    step = max(1, len(mtm_ts) // 120)
    curve = [
        {
            "tsUs": int(mtm_ts[i]),
            "timeStr": format_session_us(int(mtm_ts[i]), 0, calendar=cal.id),
            "pnlBps": round(float(mtm_net[i]), 2),
            "pos": int(mtm_pos[i]),
        }
        for i in range(0, len(mtm_ts), step)
    ]
    if curve and curve[-1]["tsUs"] != int(mtm_ts[-1]):
        curve.append({
            "tsUs": int(mtm_ts[-1]),
            "timeStr": format_session_us(int(mtm_ts[-1]), 0, calendar=cal.id),
            "pnlBps": round(float(mtm_net[-1]), 2),
            "pos": int(mtm_pos[-1]),
        })

    return {
        "available": True,
        "mode": mode,
        "allowShort": eff_allow_short,
        "baseInventoryLots": base_inv,
        "maxPositionLots": max_pos,
        "netPnlBps": round(float(eq[-1]), 2) if len(eq) else 0.0,
        "grossPnlBps": round(realized_gross_bps, 2),
        "totalCostBps": round(total_cost_bps, 2),
        "maxDrawdownBps": round(max_dd, 2),
        "sharpe": round(sharpe, 2),
        "winRatePct": round((win_rt / round_trips) * 100.0, 1) if round_trips > 0 else 0.0,
        "tradeCount": trade_count,
        "roundTrips": round_trips,
        "turnoverLots": turnover_lots,
        "maxAbsPosition": max_abs_pos,
        "avgCapitalUtilPct": round((pos_abs_sum / max(1, len(idxs)) / max_pos) * 100.0, 1),
        "equityCurve": curve,
    }
