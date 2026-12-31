"""Real L3 FIFO Queue Maker v2 Execution Simulator (v0.8).

Powered by native Rust (`ta_simulate_maker_v2`) with bit-equivalent pure-Python fallback.
Quant Rigor Guarantees:
  - Per-market lot sizing (`cal.lot_size`: 100 shares CN A-share, 1 share/contract US/CME/Crypto)
    so CME `sim_qty=5` is respected exactly instead of clamped to 100.
  - Separate Maker fee (supports negative NASDAQ rebates) vs Taker fee + Stamp duty.
  - Lunch-break boundary isolation (`cal.lunch_fold_s * SECOND`): orders never queue or hold across lunch.
  - Partial-fill retention: timeout after partial fill retains weighted PnL & adverse selection
    instead of discarding adversely selected partial fills.
  - Multi-level order-book sweep exit slippage (explicitly labeled `exitModel = "taker_sweep_exit"`).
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
    maker_fee_bps: float = 1.5,
    taker_fee_bps: float = 1.5,
    stamp_duty_bps: float = 5.0,
    max_wait_ms: int = 10_000,
    cancel_latency_ms: int = 20,
    chase_on_timeout: bool = False,
    sim_qty: int = 100,
) -> dict[str, Any]:
    maker_rt = round(maker_fee_bps + max(0.0, taker_fee_bps) + max(0.0, stamp_duty_bps), 2)
    taker_rt = round(2.0 * max(0.0, taker_fee_bps) + max(0.0, stamp_duty_bps), 2)
    out: dict[str, Any] = {
        "available": available,
        "engine": "rust-maker-v2" if is_rust_available() else "python-maker-v2",
        "exitModel": "taker_sweep_exit",
        "simulatedSignals": 0,
        "filledCount": 0,
        "filledPassive": 0,
        "filledCancelRace": 0,
        "filledPartial": 0,
        "filledChase": 0,
        "unfilledCount": 0,
        "fillRatePct": 0.0,
        "avgFillRatioPct": 0.0,
        "totalExecRatePct": 0.0,
        "avgWaitMs": 0.0,
        "avgQueueAhead": 0,
        "makerMidBps": 0.0,
        "makerNetBps": 0.0,
        "makerAfterFeeBps": 0.0,
        "hybridAfterFeeBps": 0.0,
        "roundTripCostBps": maker_rt,
        "takerRoundTripCostBps": taker_rt,
        "avgExitSlipBps": 0.0,
        "adverseSel1sBps": 0.0,
        "adverseSel5sBps": 0.0,
        "execConfig": {
            "feeBps": taker_fee_bps,
            "makerFeeBps": maker_fee_bps,
            "takerFeeBps": taker_fee_bps,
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


def _sweep_book_py(tape: MarketTape, t_us: int, book_side: int, qty_needed: int) -> tuple[float, float, float]:
    if qty_needed <= 0 or tape.n == 0:
        return 0.0, 0.0, 0.0
    pos = int(np.searchsorted(tape.ts_us, t_us, side="right"))
    if pos == 0:
        return 0.0, 0.0, 0.0
    idx = min(pos - 1, tape.n - 1)
    active = tape.reconstruct_l3_state(idx)
    lvls: dict[int, int] = {}
    for _, (sd, tk, q, _) in active.items():
        if sd == book_side and tk > 0 and q > 0:
            lvls[tk] = lvls.get(tk, 0) + q
    if not lvls:
        return 0.0, 0.0, 0.0

    ordered = sorted(lvls.items(), key=lambda kv: -kv[0] if book_side == BID else kv[0])
    bbo_tk = ordered[0][0]
    last_tk = bbo_tk
    rem = qty_needed
    notional = 0.0
    for tk, q in ordered:
        last_tk = tk
        take = min(rem, q)
        notional += tk * take
        rem -= take
        if rem <= 0:
            break
    if rem > 0:
        pen_tk = max(1, last_tk - 1) if book_side == BID else (last_tk + 1)
        notional += pen_tk * rem

    vw_px = (notional / qty_needed) / 100.0
    bbo_px = bbo_tk / 100.0
    adverse = ((bbo_px - vw_px) / bbo_px) if book_side == BID else ((vw_px - bbo_px) / bbo_px)
    return vw_px, bbo_px, max(0.0, adverse * 10_000.0)


def simulate_maker_fills(
    tape: MarketTape,
    bar_ts: np.ndarray,
    cont_mask: np.ndarray,
    signals: np.ndarray,
    horizon_s: int = 30,
    latency_ms: int = 0,
    sim_qty: int | None = None,
    max_wait_ms: int = 10_000,
    cancel_latency_ms: int = 20,
    chase_on_timeout: bool = False,
    fee_bps: float = 1.5,
    stamp_duty_bps: float = 5.0,
    maker_fee_bps: float | None = None,
    taker_fee_bps: float | None = None,
    max_signals: int = 400,
    force_python: bool = False,
) -> dict[str, Any]:
    """Simulate realistic multi-market passive Maker + Partial Fill + Cancel-Race + Sweep Exit on real L3 events."""
    cal = get_calendar(tape.calendar)
    lot = max(1, int(cal.lot_size))
    raw_qty = cal.default_sim_qty if sim_qty is None else int(sim_qty)
    eff_qty = max(lot, (raw_qty // lot) * lot)

    eff_maker_fee = float(fee_bps if maker_fee_bps is None else maker_fee_bps)
    eff_taker_fee = float(fee_bps if taker_fee_bps is None else taker_fee_bps)
    lunch_u = cal.lunch_fold_s * SECOND

    if not tape.capabilities.has_order_lifecycle or tape.n == 0:
        return _empty_maker(
            False,
            "当前数据源不包含逐笔 OrderID，无法执行 L3 排队模拟",
            eff_maker_fee,
            eff_taker_fee,
            stamp_duty_bps,
            max_wait_ms,
            cancel_latency_ms,
            chase_on_timeout,
            eff_qty,
        )

    sig_idxs = np.nonzero(cont_mask & (signals != 0))[0]
    if len(sig_idxs) == 0:
        return _empty_maker(
            True, "", eff_maker_fee, eff_taker_fee, stamp_duty_bps, max_wait_ms, cancel_latency_ms, chase_on_timeout, eff_qty
        )

    close_u = cal.close_auction_start_s * SECOND
    # Non-overlapping minimum spacing >= horizon_s so signals do not stack concurrent positions
    min_gap = max(5 * SECOND, int(horizon_s) * SECOND)
    tail_guard = (int(latency_ms + max_wait_ms + cancel_latency_ms) * 1000) + int(horizon_s) * SECOND
    chosen_ts: list[int] = []
    chosen_dir: list[int] = []
    last_t = -10**18
    for idx in sig_idxs:
        t = int(bar_ts[idx])
        if t - last_t < min_gap:
            continue
        if t + tail_guard >= close_u:
            continue
        # Strictly exclude signals whose wait + holding window would cross the A-share lunch break
        if lunch_u > 0 and t <= lunch_u and (t + tail_guard) >= lunch_u:
            continue
        chosen_ts.append(t)
        chosen_dir.append(int(signals[idx]))
        last_t = t
        if len(chosen_ts) >= max_signals:
            break

    if not chosen_ts:
        return _empty_maker(
            True, "", eff_maker_fee, eff_taker_fee, stamp_duty_bps, max_wait_ms, cancel_latency_ms, chase_on_timeout, eff_qty
        )

    # Fast native Rust path (~50x faster than Python loop)
    if is_rust_available() and not force_python:
        return simulate_maker_v2_rust(
            tape,
            np.array(chosen_ts, dtype=np.int64),
            np.array(chosen_dir, dtype=np.int8),
            horizon_s=horizon_s,
            latency_ms=latency_ms,
            sim_qty=eff_qty,
            max_wait_ms=max_wait_ms,
            cancel_latency_ms=cancel_latency_ms,
            chase_on_timeout=chase_on_timeout,
            fee_bps=eff_taker_fee,
            stamp_duty_bps=stamp_duty_bps,
            maker_fee_bps=eff_maker_fee,
            taker_fee_bps=eff_taker_fee,
            lunch_fold_us=lunch_u,
        )

    # Pure Python fallback matching exact Rust Maker v2 semantics
    maker_rt_cost = eff_maker_fee + max(0.0, eff_taker_fee) + max(0.0, stamp_duty_bps)
    taker_rt_cost = 2.0 * max(0.0, eff_taker_fee) + max(0.0, stamp_duty_bps)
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
    filled_partial = 0
    filled_chase = 0
    unfilled = 0

    sum_wait_ms = 0.0
    sum_fill_ratio = 0.0
    cnt_any_maker = 0
    q_ahead_list: list[int] = []

    sum_maker_mid = 0.0
    sum_maker_gross = 0.0
    sum_exit_slip = 0.0
    sum_maker_w = 0.0

    sum_hybrid_after = 0.0
    sum_hybrid_w = 0.0

    sum_adv1 = 0.0
    sum_adv1_w = 0.0
    sum_adv5 = 0.0
    sum_adv5_w = 0.0

    def _quote_at(t_us: int) -> tuple[float, float, float]:
        i = int(np.searchsorted(ts_all, t_us, side="right")) - 1
        if i < 0 or i >= tape.n:
            return 0.0, 0.0, 0.0
        b1 = b1_arr[i] / 100.0
        a1 = a1_arr[i] / 100.0
        m = mid_arr[i] / 100.0 if mid_arr[i] > 0 else ((b1 + a1) * 0.5 if b1 > 0 and a1 > 0 and a1 > b1 else 0.0)
        return b1, a1, m

    def _crosses_lunch(t0: int, t1: int) -> bool:
        return lunch_u > 0 and t0 <= lunch_u <= t1

    sim_n = 0
    hor_us = int(horizon_s) * SECOND
    for t_sig, s_dir in zip(chosen_ts, chosen_dir):
        t_arr = t_sig + latency_ms * 1000
        t_deadline = t_arr + max_wait_ms * 1000
        t_cancel_done = t_deadline + cancel_latency_ms * 1000
        if _crosses_lunch(t_sig, t_cancel_done + hor_us):
            continue

        arr_idx = int(np.searchsorted(ts_all, t_arr, side="right")) - 1
        if arr_idx < 0 or arr_idx >= tape.n - 1:
            continue
        b1_now = int(b1_arr[arr_idx])
        a1_now = int(a1_arr[arr_idx])
        if b1_now <= 0 or a1_now <= 0 or a1_now <= b1_now:
            continue
        my_side = BID if s_dir > 0 else ASK
        limit_tk = b1_now if my_side == BID else a1_now
        sim_n += 1

        active = tape.reconstruct_l3_state(arr_idx)
        ahead: dict[int, int] = {}
        q_ahead = 0
        for a_oid, (sd, tk, rem_q, _) in active.items():
            if sd == my_side and tk == limit_tk and rem_q > 0:
                ahead[a_oid] = rem_q
                q_ahead += rem_q
        q_ahead_list.append(q_ahead)

        end_idx = min(tape.n, int(np.searchsorted(ts_all, t_cancel_done, side="right")))

        rem_me = eff_qty
        filled_qty = 0
        vw_fill_ts_acc = 0.0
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
                    take = rem_me
                    filled_qty += take
                    vw_fill_ts_acc += float(ts_all[j]) * take
                    rem_me = 0
                    is_race = int(ts_all[j]) > t_deadline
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
                        take = min(q, rem_me)
                        filled_qty += take
                        vw_fill_ts_acc += float(ts_all[j]) * take
                        rem_me -= take
                        if rem_me <= 0:
                            is_race = int(ts_all[j]) > t_deadline
                            break
                    elif p_oid == 0:
                        take_a = min(q, q_ahead)
                        q_ahead -= take_a
                        overflow = q - take_a
                        if overflow > 0:
                            take = min(overflow, rem_me)
                            filled_qty += take
                            vw_fill_ts_acc += float(ts_all[j]) * take
                            rem_me -= take
                            if rem_me <= 0:
                                is_race = int(ts_all[j]) > t_deadline
                                break

        exit_book_side = BID if s_dir > 0 else ASK
        entry_book_side = ASK if s_dir > 0 else BID

        if filled_qty > 0:
            vw_fill_ts = int(round(vw_fill_ts_acc / filled_qty))
            fill_ratio = filled_qty / eff_qty
            if rem_me <= 0:
                if is_race:
                    filled_race += 1
                else:
                    filled_passive += 1
            else:
                filled_partial += 1
            cnt_any_maker += 1
            sum_fill_ratio += fill_ratio
            sum_wait_ms += max(0.0, (vw_fill_ts - t_arr) / 1000.0)

            limit_px = limit_tk / 100.0
            _, _, mid_ex = _quote_at(vw_fill_ts + hor_us)
            _, _, mid_1s = _quote_at(vw_fill_ts + 1 * SECOND)
            _, _, mid_5s = _quote_at(vw_fill_ts + 5 * SECOND)
            exit_px, _, exit_slip = _sweep_book_py(tape, vw_fill_ts + hor_us, exit_book_side, filled_qty)
            if mid_ex > 0 and exit_px > 0:
                gross = ((exit_px - limit_px) / limit_px) * 10_000.0 * s_dir
                sum_maker_mid += (((mid_ex - limit_px) / limit_px) * 10_000.0 * s_dir) * fill_ratio
                sum_maker_gross += gross * fill_ratio
                sum_exit_slip += exit_slip * fill_ratio
                sum_maker_w += fill_ratio
                sum_hybrid_after += (gross - maker_rt_cost) * fill_ratio
                sum_hybrid_w += fill_ratio
            if mid_1s > 0 and not _crosses_lunch(vw_fill_ts, vw_fill_ts + SECOND):
                sum_adv1 += (((mid_1s - limit_px) / limit_px) * 10_000.0 * s_dir) * fill_ratio
                sum_adv1_w += fill_ratio
            if mid_5s > 0 and not _crosses_lunch(vw_fill_ts, vw_fill_ts + 5 * SECOND):
                sum_adv5 += (((mid_5s - limit_px) / limit_px) * 10_000.0 * s_dir) * fill_ratio
                sum_adv5_w += fill_ratio

            if rem_me > 0 and chase_on_timeout:
                rem_ratio = rem_me / eff_qty
                entry_px, _, _ = _sweep_book_py(tape, t_cancel_done, entry_book_side, rem_me)
                ch_exit_px, _, _ = _sweep_book_py(tape, t_cancel_done + hor_us, exit_book_side, rem_me)
                if entry_px > 0 and ch_exit_px > 0:
                    filled_chase += 1
                    gross = ((ch_exit_px - entry_px) / entry_px) * 10_000.0 * s_dir
                    sum_hybrid_after += (gross - taker_rt_cost) * rem_ratio
                    sum_hybrid_w += rem_ratio
        elif chase_on_timeout:
            entry_px, _, _ = _sweep_book_py(tape, t_cancel_done, entry_book_side, eff_qty)
            exit_px, _, _ = _sweep_book_py(tape, t_cancel_done + hor_us, exit_book_side, eff_qty)
            if entry_px > 0 and exit_px > 0:
                filled_chase += 1
                gross = ((exit_px - entry_px) / entry_px) * 10_000.0 * s_dir
                sum_hybrid_after += gross - taker_rt_cost
                sum_hybrid_w += 1.0
            else:
                unfilled += 1
        else:
            unfilled += 1

    filled_maker = filled_passive + filled_race + filled_partial
    tot_exec = min(sim_n, filled_maker + (filled_chase if filled_partial == 0 else max(0, sim_n - filled_maker - unfilled)))
    gross_mean = (sum_maker_gross / sum_maker_w) if sum_maker_w > 0 else 0.0
    return {
        "available": True,
        "engine": "python-maker-v2",
        "exitModel": "taker_sweep_exit",
        "simulatedSignals": sim_n,
        "filledCount": filled_maker,
        "filledPassive": filled_passive,
        "filledCancelRace": filled_race,
        "filledPartial": filled_partial,
        "filledChase": filled_chase,
        "unfilledCount": unfilled,
        "fillRatePct": round((filled_maker / max(1, sim_n)) * 100.0, 1),
        "avgFillRatioPct": round((sum_fill_ratio / max(1, cnt_any_maker)) * 100.0, 1) if cnt_any_maker else 0.0,
        "totalExecRatePct": round((tot_exec / max(1, sim_n)) * 100.0, 1),
        "avgWaitMs": round(sum_wait_ms / cnt_any_maker, 1) if cnt_any_maker else 0.0,
        "avgQueueAhead": int(round(float(np.mean(q_ahead_list)))) if q_ahead_list else 0,
        "makerMidBps": round(sum_maker_mid / sum_maker_w, 2) if sum_maker_w > 0 else 0.0,
        "makerNetBps": round(gross_mean, 2),
        "makerAfterFeeBps": round(gross_mean - maker_rt_cost, 2) if sum_maker_w > 0 else 0.0,
        "hybridAfterFeeBps": round(sum_hybrid_after / sum_hybrid_w, 2) if sum_hybrid_w > 0 else 0.0,
        "roundTripCostBps": round(maker_rt_cost, 2),
        "takerRoundTripCostBps": round(taker_rt_cost, 2),
        "avgExitSlipBps": round(sum_exit_slip / sum_maker_w, 2) if sum_maker_w > 0 else 0.0,
        "adverseSel1sBps": round(sum_adv1 / sum_adv1_w, 2) if sum_adv1_w > 0 else 0.0,
        "adverseSel5sBps": round(sum_adv5 / sum_adv5_w, 2) if sum_adv5_w > 0 else 0.0,
        "execConfig": {
            "feeBps": eff_taker_fee,
            "makerFeeBps": eff_maker_fee,
            "takerFeeBps": eff_taker_fee,
            "stampDutyBps": stamp_duty_bps,
            "maxWaitMs": max_wait_ms,
            "cancelLatencyMs": cancel_latency_ms,
            "chaseOnTimeout": chase_on_timeout,
            "simQty": eff_qty,
        },
    }
