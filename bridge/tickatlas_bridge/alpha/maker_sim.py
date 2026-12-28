"""Real L3 FIFO Queue Maker v2 Execution Simulator (v0.7).

Powered by native Rust (`ta_simulate_maker_v2`) with pure-Python fallback.
Models real A-share execution physics:
  - Exact L3 FIFO queue-position & pre-existing queue fill/cancel deductions
  - A-share round-trip transaction costs (commission + transfer fee + sell-side stamp duty)
  - 100-share lot sizing
  - Cancel-Race latency window (`cancel_latency_ms` after timeout where adverse flow can still sweep you)
  - Maker-to-Taker Hybrid Timeout Chase (`chase_on_timeout`)
  - +1s / +5s Post-Fill Adverse Selection Markouts
"""

from __future__ import annotations

from typing import Any

import numpy as np

from ..adapters.schema import ASK, BID, KIND_CANCEL, KIND_FILL
from ..engine.clock import SECOND, get_calendar
from ..engine.orderbook import MarketTape
from ..engine.rust_backend import is_rust_available, simulate_maker_v2_rust


def _empty_maker(
    available: bool,
    reason: str = "",
    fee_bps: float = 1.5,
    stamp_duty_bps: float = 5.0,
    max_wait_ms: int = 10_000,
    cancel_latency_ms: int = 20,
    chase_on_timeout: bool = False,
    sim_qty: int = 100,
) -> dict[str, Any]:
    rt_cost = round(2.0 * max(0.0, fee_bps) + max(0.0, stamp_duty_bps), 2)
    out: dict[str, Any] = {
        "available": available,
        "engine": "rust-maker-v2" if is_rust_available() else "python-maker-v2",
        "simulatedSignals": 0,
        "filledCount": 0,
        "filledPassive": 0,
        "filledCancelRace": 0,
        "filledChase": 0,
        "unfilledCount": 0,
        "fillRatePct": 0.0,
        "totalExecRatePct": 0.0,
        "avgWaitMs": 0.0,
        "avgQueueAhead": 0,
        "makerMidBps": 0.0,
        "makerNetBps": 0.0,
        "makerAfterFeeBps": 0.0,
        "hybridAfterFeeBps": 0.0,
        "roundTripCostBps": rt_cost,
        "adverseSel1sBps": 0.0,
        "adverseSel5sBps": 0.0,
        "execConfig": {
            "feeBps": fee_bps,
            "stampDutyBps": stamp_duty_bps,
            "maxWaitMs": max_wait_ms,
            "cancelLatencyMs": cancel_latency_ms,
            "chaseOnTimeout": chase_on_timeout,
            "simQty": sim_qty,
        },
    }
    if reason:
        out["reason"] = reason
    return out


def simulate_maker_fills(
    tape: MarketTape,
    bar_ts: np.ndarray,
    cont_mask: np.ndarray,
    signals: np.ndarray,
    horizon_s: int = 30,
    latency_ms: int = 0,
    sim_qty: int = 100,
    max_wait_ms: int = 10_000,
    cancel_latency_ms: int = 20,
    chase_on_timeout: bool = False,
    fee_bps: float = 1.5,
    stamp_duty_bps: float = 5.0,
    max_signals: int = 400,
) -> dict[str, Any]:
    """Simulate realistic A-share passive Maker + Cancel-Race + Timeout-Chase execution on real L3 order events."""
    sim_qty = max(100, (int(sim_qty) // 100) * 100)
    if not tape.capabilities.has_order_lifecycle or tape.n == 0:
        return _empty_maker(
            False,
            "当前数据源不包含逐笔 OrderID，无法执行 L3 排队模拟",
            fee_bps,
            stamp_duty_bps,
            max_wait_ms,
            cancel_latency_ms,
            chase_on_timeout,
            sim_qty,
        )

    sig_idxs = np.nonzero(cont_mask & (signals != 0))[0]
    if len(sig_idxs) == 0:
        return _empty_maker(True, "", fee_bps, stamp_duty_bps, max_wait_ms, cancel_latency_ms, chase_on_timeout, sim_qty)

    cal = get_calendar(tape.calendar)
    close_u = cal.close_auction_start_s * SECOND
    min_gap = max(5 * SECOND, min(15 * SECOND, horizon_s * SECOND // 2))
    tail_guard = (int(max_wait_ms + cancel_latency_ms) * 1000) + horizon_s * SECOND
    chosen_ts: list[int] = []
    chosen_dir: list[int] = []
    last_t = -10**18
    for idx in sig_idxs:
        t = int(bar_ts[idx])
        if t - last_t >= min_gap and t + tail_guard < close_u:
            chosen_ts.append(t)
            chosen_dir.append(int(signals[idx]))
            last_t = t
            if len(chosen_ts) >= max_signals:
                break

    if not chosen_ts:
        return _empty_maker(True, "", fee_bps, stamp_duty_bps, max_wait_ms, cancel_latency_ms, chase_on_timeout, sim_qty)

    # Fast native Rust path (~50x faster than Python loop)
    if is_rust_available():
        return simulate_maker_v2_rust(
            tape,
            np.array(chosen_ts, dtype=np.int64),
            np.array(chosen_dir, dtype=np.int8),
            horizon_s=horizon_s,
            latency_ms=latency_ms,
            sim_qty=sim_qty,
            max_wait_ms=max_wait_ms,
            cancel_latency_ms=cancel_latency_ms,
            chase_on_timeout=chase_on_timeout,
            fee_bps=fee_bps,
            stamp_duty_bps=stamp_duty_bps,
        )

    # Pure Python fallback matching exact Rust Maker v2 semantics
    rt_cost = 2.0 * max(0.0, fee_bps) + max(0.0, stamp_duty_bps)
    kinds = tape.kind
    ticks = tape.tick
    qtys = tape.qty
    oids = tape.order_id
    buy_ids = tape.buy_id
    sell_ids = tape.sell_id
    ts_all = tape.ts_us
    b1_arr = tape.best_bid_tick
    a1_arr = tape.best_ask_tick
    mid_arr = tape.mid_tick

    filled_passive = 0
    filled_race = 0
    filled_chase = 0
    unfilled = 0
    wait_ms_list: list[float] = []
    q_ahead_list: list[int] = []
    maker_mid_bps: list[float] = []
    maker_gross_bps: list[float] = []
    hybrid_after_bps: list[float] = []
    adv_1s_bps: list[float] = []
    adv_5s_bps: list[float] = []

    def _quote_at(t_us: int) -> tuple[float, float, float]:
        i = int(np.searchsorted(ts_all, t_us, side="right")) - 1
        if i < 0 or i >= tape.n:
            return 0.0, 0.0, 0.0
        b1 = b1_arr[i] / 100.0
        a1 = a1_arr[i] / 100.0
        m = mid_arr[i] / 100.0 if mid_arr[i] > 0 else ((b1 + a1) * 0.5 if b1 > 0 and a1 > 0 else 0.0)
        return b1, a1, m

    sim_n = 0
    for t_sig, s_dir in zip(chosen_ts, chosen_dir):
        t_arr = t_sig + latency_ms * 1000
        arr_idx = int(np.searchsorted(ts_all, t_arr, side="right")) - 1
        if arr_idx < 0 or arr_idx >= tape.n - 1:
            continue
        my_side = BID if s_dir > 0 else ASK
        limit_tk = int(b1_arr[arr_idx] if my_side == BID else a1_arr[arr_idx])
        if limit_tk <= 0:
            continue
        sim_n += 1

        active = tape.reconstruct_l3_state(arr_idx)
        ahead: dict[int, int] = {}
        q_ahead = 0
        for a_oid, (sd, tk, rem_q, _) in active.items():
            if sd == my_side and tk == limit_tk and rem_q > 0:
                ahead[a_oid] = rem_q
                q_ahead += rem_q
        q_ahead_list.append(q_ahead)

        t_deadline = t_arr + max_wait_ms * 1000
        t_cancel_done = t_deadline + cancel_latency_ms * 1000
        end_idx = min(tape.n, int(np.searchsorted(ts_all, t_cancel_done, side="right")))

        rem_me = sim_qty
        fill_ts: int | None = None
        is_race = False
        for j in range(arr_idx + 1, end_idx):
            kd = int(kinds[j])
            tk = int(ticks[j])
            q = int(qtys[j])
            if kd == KIND_CANCEL:
                oid = int(oids[j])
                prev_q = ahead.get(oid)
                if prev_q is not None:
                    actual = min(q, prev_q)
                    q_ahead -= actual
                    if prev_q - actual <= 0:
                        del ahead[oid]
                    else:
                        ahead[oid] = prev_q - actual
            elif kd == KIND_FILL:
                if tk > 0 and ((my_side == BID and tk < limit_tk) or (my_side == ASK and tk > limit_tk)):
                    fill_ts = int(ts_all[j])
                    is_race = fill_ts > t_deadline
                    break
                if tk == limit_tk:
                    p_oid = int(buy_ids[j] if my_side == BID else sell_ids[j])
                    prev_q = ahead.get(p_oid)
                    if prev_q is not None:
                        actual = min(q, prev_q)
                        q_ahead -= actual
                        if prev_q - actual <= 0:
                            del ahead[p_oid]
                        else:
                            ahead[p_oid] = prev_q - actual
                    elif q_ahead <= 0:
                        rem_me -= q
                        if rem_me <= 0:
                            fill_ts = int(ts_all[j])
                            is_race = fill_ts > t_deadline
                            break

        if fill_ts is not None:
            if is_race:
                filled_race += 1
            else:
                filled_passive += 1
            wait_ms_list.append((fill_ts - t_arr) / 1000.0)
            limit_px = limit_tk / 100.0
            b1_ex, a1_ex, mid_ex = _quote_at(fill_ts + horizon_s * SECOND)
            _, _, mid_1s = _quote_at(fill_ts + 1 * SECOND)
            _, _, mid_5s = _quote_at(fill_ts + 5 * SECOND)
            if mid_ex > 0:
                exit_px = b1_ex if s_dir > 0 else a1_ex
                if exit_px > 0:
                    gross = ((exit_px - limit_px) / limit_px) * 10_000.0 * s_dir
                    maker_mid_bps.append(((mid_ex - limit_px) / limit_px) * 10_000.0 * s_dir)
                    maker_gross_bps.append(gross)
                    hybrid_after_bps.append(gross - rt_cost)
            if mid_1s > 0:
                adv_1s_bps.append(((mid_1s - limit_px) / limit_px) * 10_000.0 * s_dir)
            if mid_5s > 0:
                adv_5s_bps.append(((mid_5s - limit_px) / limit_px) * 10_000.0 * s_dir)
        elif chase_on_timeout:
            b1_c, a1_c, _ = _quote_at(t_cancel_done)
            entry_px = a1_c if s_dir > 0 else b1_c
            b1_ex, a1_ex, _ = _quote_at(t_cancel_done + horizon_s * SECOND)
            exit_px = b1_ex if s_dir > 0 else a1_ex
            if entry_px > 0 and exit_px > 0:
                filled_chase += 1
                gross = ((exit_px - entry_px) / entry_px) * 10_000.0 * s_dir
                hybrid_after_bps.append(gross - rt_cost)
            else:
                unfilled += 1
        else:
            unfilled += 1

    filled_maker = filled_passive + filled_race
    tot_exec = filled_maker + filled_chase
    gross_mean = float(np.mean(maker_gross_bps)) if maker_gross_bps else 0.0
    return {
        "available": True,
        "engine": "python-maker-v2",
        "simulatedSignals": sim_n,
        "filledCount": filled_maker,
        "filledPassive": filled_passive,
        "filledCancelRace": filled_race,
        "filledChase": filled_chase,
        "unfilledCount": unfilled,
        "fillRatePct": round((filled_maker / max(1, sim_n)) * 100.0, 1),
        "totalExecRatePct": round((tot_exec / max(1, sim_n)) * 100.0, 1),
        "avgWaitMs": round(float(np.mean(wait_ms_list)), 1) if wait_ms_list else 0.0,
        "avgQueueAhead": int(round(float(np.mean(q_ahead_list)))) if q_ahead_list else 0,
        "makerMidBps": round(float(np.mean(maker_mid_bps)), 2) if maker_mid_bps else 0.0,
        "makerNetBps": round(gross_mean, 2),
        "makerAfterFeeBps": round(gross_mean - rt_cost, 2) if maker_gross_bps else 0.0,
        "hybridAfterFeeBps": round(float(np.mean(hybrid_after_bps)), 2) if hybrid_after_bps else 0.0,
        "roundTripCostBps": round(rt_cost, 2),
        "adverseSel1sBps": round(float(np.mean(adv_1s_bps)), 2) if adv_1s_bps else 0.0,
        "adverseSel5sBps": round(float(np.mean(adv_5s_bps)), 2) if adv_5s_bps else 0.0,
        "execConfig": {
            "feeBps": fee_bps,
            "stampDutyBps": stamp_duty_bps,
            "maxWaitMs": max_wait_ms,
            "cancelLatencyMs": cancel_latency_ms,
            "chaseOnTimeout": chase_on_timeout,
            "simQty": sim_qty,
        },
    }
