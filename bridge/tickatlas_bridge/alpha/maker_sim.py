"""Real L3 FIFO Queue Maker v2 Execution Simulator (v0.9).

Powered by native Rust (`ta_simulate_maker_v2`) with bit-equivalent pure-Python fallback.
Quant Rigor Guarantees:
  - Zero early-morning prefix truncation: simulates ALL non-overlapping signals by default
    (and uses uniform full-day stratified sampling if `max_signals` cap is explicitly set).
  - Mutually exclusive outcome accounting (`filledPassive`, `filledCancelRace`, `filledPartialOnly`,
    `filledPartialChase`, `filledChaseOnly`, `unfilledCount` sum strictly to `simulatedSignals`).
  - Fill-weighted `totalFilledWeight`, `totalHybridWeight`, and `expectedMakerAfterFeeBps`.
  - Supports both Taker-Sweep Exit (`exit_mode="taker_sweep"`) and Maker-to-Maker Passive Exit
    with timeout sweep fallback (`exit_mode="maker_passive"`).
  - NASDAQ Type 5 hidden fill isolation (`allow_anon_queue_decay=False` default prevents hidden
    `p_oid==0` fills from artificially draining visible FIFO `q_ahead`).
  - Dynamic `price_scale` (supports ¥0.001 ETFs, 4-decimal FX/Treasuries/altcoins, and ¥0.01 stocks).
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
    exit_mode: str = "taker_sweep",
    exit_max_wait_ms: int = 5_000,
    sim_qty: int = 100,
) -> dict[str, Any]:
    is_m2m = exit_mode == "maker_passive"
    maker_rt = round(
        (2.0 * maker_fee_bps if is_m2m else (maker_fee_bps + max(0.0, taker_fee_bps))) + max(0.0, stamp_duty_bps),
        2,
    )
    taker_rt = round(2.0 * max(0.0, taker_fee_bps) + max(0.0, stamp_duty_bps), 2)
    out: dict[str, Any] = {
        "available": available,
        "engine": "rust-maker-v2" if is_rust_available() else "python-maker-v2",
        "exitModel": "maker_passive_exit" if is_m2m else "taker_sweep_exit",
        "simulatedSignals": 0,
        "executedSignals": 0,
        "filledCount": 0,
        "filledPassive": 0,
        "filledCancelRace": 0,
        "filledPartial": 0,
        "filledPartialOnly": 0,
        "filledPartialChase": 0,
        "filledChase": 0,
        "filledChaseOnly": 0,
        "unfilledCount": 0,
        "makerExitPassiveCount": 0,
        "fillRatePct": 0.0,
        "avgFillRatioPct": 0.0,
        "totalFilledWeight": 0.0,
        "totalHybridWeight": 0.0,
        "totalExecRatePct": 0.0,
        "avgWaitMs": 0.0,
        "avgQueueAhead": 0,
        "makerMidBps": 0.0,
        "makerNetBps": 0.0,
        "makerAfterFeeBps": 0.0,
        "expectedMakerAfterFeeBps": 0.0,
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
            "exitMode": "maker_passive" if is_m2m else "taker_sweep",
            "exitMaxWaitMs": exit_max_wait_ms,
            "simQty": sim_qty,
        },
    }
    if reason:
        out["reason"] = reason
    return out


def _sweep_book_py(
    tape: MarketTape,
    t_us: int,
    book_side: int,
    qty_needed: int,
    px_scale: float,
) -> tuple[float, float, float]:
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
        # 2-tick conservative residual impact penalty when book depth is exhausted (matches Rust)
        pen_tk = max(1, last_tk - 2) if book_side == BID else (last_tk + 2)
        notional += pen_tk * rem

    vw_px = (notional / qty_needed) / px_scale
    bbo_px = bbo_tk / px_scale
    adverse = ((bbo_px - vw_px) / bbo_px) if book_side == BID else ((vw_px - bbo_px) / bbo_px)
    return vw_px, bbo_px, max(0.0, adverse * 10_000.0)


def _run_passive_fifo_py(
    tape: MarketTape,
    t_arr: int,
    t_deadline: int,
    t_cancel_done: int,
    my_side: int,
    order_qty: int,
    allow_anon_queue_decay: bool,
) -> tuple[int, int, bool, int, int] | None:
    """Bit-equivalent Python mirror of Rust `run_passive_fifo_order`."""
    ts_all = tape.ts_us
    arr_idx = int(np.searchsorted(ts_all, t_arr, side="right")) - 1
    if arr_idx < 0 or arr_idx >= tape.n - 1:
        return None
    b1_now = int(tape.best_bid_tick[arr_idx])
    a1_now = int(tape.best_ask_tick[arr_idx])
    if b1_now <= 0 or a1_now <= 0 or a1_now <= b1_now:
        return None
    limit_tk = b1_now if my_side == BID else a1_now

    active = tape.reconstruct_l3_state(arr_idx)
    ahead: dict[int, int] = {}
    q_ahead = 0
    for a_oid, (sd, tk, rem_q, _) in active.items():
        if sd == my_side and tk == limit_tk and rem_q > 0:
            ahead[a_oid] = rem_q
            q_ahead += rem_q
    q_ahead_init = q_ahead

    end_idx = min(tape.n, int(np.searchsorted(ts_all, t_cancel_done, side="right")))
    kinds = tape.kind
    ticks = tape.tick
    qtys = tape.qty
    oids = tape.order_id
    buy_ids = tape.buy_id
    sell_ids = tape.sell_id

    rem_me = order_qty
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
                if p_oid != 0:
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
                elif allow_anon_queue_decay:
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

    vw_ts = int(round(vw_fill_ts_acc / filled_qty)) if filled_qty > 0 else 0
    return filled_qty, vw_ts, is_race, limit_tk, q_ahead_init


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
    exit_mode: str = "taker_sweep",
    exit_max_wait_ms: int = 5_000,
    allow_anon_queue_decay: bool = False,
    warmup_exclude_s: int = 0,
    fee_bps: float | None = None,
    stamp_duty_bps: float | None = None,
    maker_fee_bps: float | None = None,
    taker_fee_bps: float | None = None,
    max_signals: int | None = None,
    force_python: bool = False,
) -> dict[str, Any]:
    """Simulate realistic multi-market passive Maker + Partial Fill + Cancel-Race + Sweep/Passive Exit on real L3 events."""
    cal = get_calendar(tape.calendar)
    lot = max(1, int(cal.lot_size))
    raw_qty = cal.default_sim_qty if sim_qty is None else int(sim_qty)
    eff_qty = max(lot, (raw_qty // lot) * lot)

    eff_maker_fee = float(
        maker_fee_bps
        if maker_fee_bps is not None
        else (fee_bps if fee_bps is not None else cal.default_maker_fee_bps)
    )
    eff_taker_fee = float(
        taker_fee_bps
        if taker_fee_bps is not None
        else (fee_bps if fee_bps is not None else cal.default_taker_fee_bps)
    )
    eff_stamp = float(cal.default_stamp_duty_bps if stamp_duty_bps is None else stamp_duty_bps)
    eff_exit_mode = "maker_passive" if exit_mode == "maker_passive" else "taker_sweep"
    lunch_u = cal.lunch_fold_s * SECOND
    px_scale = float(max(1, cal.price_scale))

    if not tape.capabilities.has_order_lifecycle or tape.n == 0:
        return _empty_maker(
            False,
            "当前数据源不包含逐笔 OrderID，无法执行 L3 排队模拟",
            eff_maker_fee,
            eff_taker_fee,
            eff_stamp,
            max_wait_ms,
            cancel_latency_ms,
            chase_on_timeout,
            eff_exit_mode,
            exit_max_wait_ms,
            eff_qty,
        )

    eff_mask = cont_mask.copy()
    if warmup_exclude_s > 0:
        warmup_cut = (cal.continuous_start_s + int(warmup_exclude_s)) * SECOND
        eff_mask = eff_mask & (bar_ts >= warmup_cut)

    sig_idxs = np.nonzero(eff_mask & (signals != 0))[0]
    if len(sig_idxs) == 0:
        return _empty_maker(
            True, "", eff_maker_fee, eff_taker_fee, eff_stamp, max_wait_ms, cancel_latency_ms,
            chase_on_timeout, eff_exit_mode, exit_max_wait_ms, eff_qty,
        )

    close_u = cal.close_auction_start_s * SECOND
    min_gap = max(5 * SECOND, int(horizon_s) * SECOND)
    exit_extra_us = ((int(exit_max_wait_ms) + int(cancel_latency_ms)) * 1000) if eff_exit_mode == "maker_passive" else 0
    tail_guard = (int(latency_ms + max_wait_ms + cancel_latency_ms) * 1000) + int(horizon_s) * SECOND + exit_extra_us

    chosen_ts: list[int] = []
    chosen_dir: list[int] = []
    last_t = -10**18
    for idx in sig_idxs:
        t = int(bar_ts[idx])
        if t - last_t < min_gap:
            continue
        if t + tail_guard >= close_u:
            continue
        if lunch_u > 0 and t <= lunch_u and (t + tail_guard) >= lunch_u:
            continue
        chosen_ts.append(t)
        chosen_dir.append(int(signals[idx]))
        last_t = t

    if not chosen_ts:
        return _empty_maker(
            True, "", eff_maker_fee, eff_taker_fee, eff_stamp, max_wait_ms, cancel_latency_ms,
            chase_on_timeout, eff_exit_mode, exit_max_wait_ms, eff_qty,
        )

    # Full-day uniform stratified cap ONLY when caller explicitly requests max_signals (never prefix-truncate!)
    if max_signals is not None and max_signals > 0 and len(chosen_ts) > max_signals:
        pick = np.unique(np.round(np.linspace(0, len(chosen_ts) - 1, max_signals)).astype(int))
        chosen_ts = [chosen_ts[i] for i in pick]
        chosen_dir = [chosen_dir[i] for i in pick]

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
            exit_mode=eff_exit_mode,
            exit_max_wait_ms=exit_max_wait_ms,
            allow_anon_queue_decay=allow_anon_queue_decay,
            fee_bps=eff_taker_fee,
            stamp_duty_bps=eff_stamp,
            maker_fee_bps=eff_maker_fee,
            taker_fee_bps=eff_taker_fee,
            lunch_fold_us=lunch_u,
        )

    # Pure Python fallback matching exact Rust Maker v2 v0.9 semantics
    maker_taker_rt = eff_maker_fee + max(0.0, eff_taker_fee) + max(0.0, eff_stamp)
    maker_maker_rt = 2.0 * eff_maker_fee + max(0.0, eff_stamp)
    taker_rt_cost = 2.0 * max(0.0, eff_taker_fee) + max(0.0, eff_stamp)
    is_m2m = eff_exit_mode == "maker_passive"
    ts_all = tape.ts_us
    b1_arr = tape.best_bid_tick
    a1_arr = tape.best_ask_tick
    mid_arr = tape.mid_tick

    filled_passive = 0
    filled_race = 0
    filled_partial_only = 0
    filled_partial_chase = 0
    filled_chase_only = 0
    unfilled = 0
    executed_signals = 0
    maker_exit_passive_count = 0

    sum_wait_ms = 0.0
    sum_fill_ratio = 0.0
    cnt_any_maker = 0
    q_ahead_list: list[int] = []

    sum_maker_mid = 0.0
    sum_maker_gross = 0.0
    sum_maker_after = 0.0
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
        b1 = b1_arr[i] / px_scale
        a1 = a1_arr[i] / px_scale
        m = mid_arr[i] / px_scale if mid_arr[i] > 0 else ((b1 + a1) * 0.5 if b1 > 0 and a1 > 0 and a1 > b1 else 0.0)
        return b1, a1, m

    def _crosses_lunch(t0: int, t1: int) -> bool:
        return lunch_u > 0 and t0 <= lunch_u <= t1

    sim_n = 0
    hor_us = int(horizon_s) * SECOND
    exit_wait_us = (max(500, int(exit_max_wait_ms)) * 1000) if is_m2m else 0
    cancel_lat_us = max(0, int(cancel_latency_ms)) * 1000

    for t_sig, s_dir in zip(chosen_ts, chosen_dir):
        t_arr = t_sig + max(0, int(latency_ms)) * 1000
        t_deadline = t_arr + max(100, int(max_wait_ms)) * 1000
        t_cancel_done = t_deadline + cancel_lat_us
        if _crosses_lunch(t_sig, t_cancel_done + hor_us + exit_wait_us + cancel_lat_us):
            continue

        my_side = BID if s_dir > 0 else ASK
        entry_res = _run_passive_fifo_py(
            tape, t_arr, t_deadline, t_cancel_done, my_side, eff_qty, allow_anon_queue_decay
        )
        if entry_res is None:
            continue

        filled_qty, vw_fill_ts, is_race, limit_tk, q_ahead_init = entry_res
        sim_n += 1
        q_ahead_list.append(q_ahead_init)

        rem_me = max(0, eff_qty - filled_qty)
        exit_book_side = BID if s_dir > 0 else ASK
        exit_passive_side = ASK if s_dir > 0 else BID
        entry_book_side = ASK if s_dir > 0 else BID

        if filled_qty > 0:
            fill_ratio = filled_qty / eff_qty
            cnt_any_maker += 1
            sum_fill_ratio += fill_ratio
            sum_wait_ms += max(0.0, (vw_fill_ts - t_arr) / 1000.0)

            limit_px = limit_tk / px_scale
            t_exit_start = vw_fill_ts + hor_us
            _, _, mid_ex = _quote_at(t_exit_start)
            _, _, mid_1s = _quote_at(vw_fill_ts + SECOND)
            _, _, mid_5s = _quote_at(vw_fill_ts + 5 * SECOND)

            exit_px_eff = 0.0
            exit_slip = 0.0
            eff_rt_cost = maker_taker_rt
            if is_m2m:
                ex_dl = t_exit_start + exit_wait_us
                ex_cd = ex_dl + cancel_lat_us
                ex_res = _run_passive_fifo_py(
                    tape, t_exit_start, ex_dl, ex_cd, exit_passive_side, filled_qty, allow_anon_queue_decay
                )
                if ex_res is not None:
                    ex_pf, _, _, ex_lim_tk, _ = ex_res
                    ex_rem = max(0, filled_qty - ex_pf)
                    if ex_pf > 0:
                        maker_exit_passive_count += 1
                    pass_px = ex_lim_tk / px_scale
                    if ex_rem == 0:
                        exit_px_eff = pass_px
                        eff_rt_cost = maker_maker_rt
                    else:
                        sw_px, _, sw_sl = _sweep_book_py(tape, ex_cd, exit_book_side, ex_rem, px_scale)
                        if sw_px > 0:
                            pf_w = ex_pf / filled_qty
                            sw_w = ex_rem / filled_qty
                            exit_px_eff = pf_w * pass_px + sw_w * sw_px
                            exit_slip = sw_w * sw_sl
                            eff_rt_cost = pf_w * maker_maker_rt + sw_w * maker_taker_rt
            if exit_px_eff <= 0.0:
                sw_px, _, sw_sl = _sweep_book_py(tape, t_exit_start, exit_book_side, filled_qty, px_scale)
                exit_px_eff = sw_px
                exit_slip = sw_sl
                eff_rt_cost = maker_taker_rt

            if mid_ex > 0 and exit_px_eff > 0:
                gross = ((exit_px_eff - limit_px) / limit_px) * 10_000.0 * s_dir
                net_after = gross - eff_rt_cost
                sum_maker_mid += (((mid_ex - limit_px) / limit_px) * 10_000.0 * s_dir) * fill_ratio
                sum_maker_gross += gross * fill_ratio
                sum_maker_after += net_after * fill_ratio
                sum_exit_slip += exit_slip * fill_ratio
                sum_maker_w += fill_ratio
                sum_hybrid_after += net_after * fill_ratio
                sum_hybrid_w += fill_ratio
            if mid_1s > 0 and not _crosses_lunch(vw_fill_ts, vw_fill_ts + SECOND):
                sum_adv1 += (((mid_1s - limit_px) / limit_px) * 10_000.0 * s_dir) * fill_ratio
                sum_adv1_w += fill_ratio
            if mid_5s > 0 and not _crosses_lunch(vw_fill_ts, vw_fill_ts + 5 * SECOND):
                sum_adv5 += (((mid_5s - limit_px) / limit_px) * 10_000.0 * s_dir) * fill_ratio
                sum_adv5_w += fill_ratio

            if rem_me <= 0:
                if is_race:
                    filled_race += 1
                else:
                    filled_passive += 1
            elif chase_on_timeout:
                rem_ratio = rem_me / eff_qty
                entry_px, _, _ = _sweep_book_py(tape, t_cancel_done, entry_book_side, rem_me, px_scale)
                ch_exit_px, _, _ = _sweep_book_py(tape, t_cancel_done + hor_us, exit_book_side, rem_me, px_scale)
                if entry_px > 0 and ch_exit_px > 0:
                    filled_partial_chase += 1
                    gross = ((ch_exit_px - entry_px) / entry_px) * 10_000.0 * s_dir
                    sum_hybrid_after += (gross - taker_rt_cost) * rem_ratio
                    sum_hybrid_w += rem_ratio
                else:
                    filled_partial_only += 1
            else:
                filled_partial_only += 1
            executed_signals += 1
        elif chase_on_timeout:
            entry_px, _, _ = _sweep_book_py(tape, t_cancel_done, entry_book_side, eff_qty, px_scale)
            exit_px, _, _ = _sweep_book_py(tape, t_cancel_done + hor_us, exit_book_side, eff_qty, px_scale)
            if entry_px > 0 and exit_px > 0:
                filled_chase_only += 1
                executed_signals += 1
                gross = ((exit_px - entry_px) / entry_px) * 10_000.0 * s_dir
                sum_hybrid_after += gross - taker_rt_cost
                sum_hybrid_w += 1.0
            else:
                unfilled += 1
        else:
            unfilled += 1

    filled_partial = filled_partial_only + filled_partial_chase
    filled_chase = filled_chase_only + filled_partial_chase
    filled_maker = filled_passive + filled_race + filled_partial
    gross_mean = (sum_maker_gross / sum_maker_w) if sum_maker_w > 0 else 0.0
    after_mean = (sum_maker_after / sum_maker_w) if sum_maker_w > 0 else 0.0
    exp_after = (sum_maker_after / sim_n) if (sum_maker_w > 0 and sim_n > 0) else 0.0
    return {
        "available": True,
        "engine": "python-maker-v2",
        "exitModel": "maker_passive_exit" if is_m2m else "taker_sweep_exit",
        "simulatedSignals": sim_n,
        "executedSignals": executed_signals,
        "filledCount": filled_maker,
        "filledPassive": filled_passive,
        "filledCancelRace": filled_race,
        "filledPartial": filled_partial,
        "filledPartialOnly": filled_partial_only,
        "filledPartialChase": filled_partial_chase,
        "filledChase": filled_chase,
        "filledChaseOnly": filled_chase_only,
        "unfilledCount": unfilled,
        "makerExitPassiveCount": maker_exit_passive_count,
        "fillRatePct": round((filled_maker / max(1, sim_n)) * 100.0, 1),
        "avgFillRatioPct": round((sum_fill_ratio / max(1, cnt_any_maker)) * 100.0, 1) if cnt_any_maker else 0.0,
        "totalFilledWeight": round(sum_maker_w, 4),
        "totalHybridWeight": round(sum_hybrid_w, 4),
        "totalExecRatePct": round((executed_signals / max(1, sim_n)) * 100.0, 1),
        "avgWaitMs": round(sum_wait_ms / cnt_any_maker, 1) if cnt_any_maker else 0.0,
        "avgQueueAhead": int(round(float(np.mean(q_ahead_list)))) if q_ahead_list else 0,
        "makerMidBps": round(sum_maker_mid / sum_maker_w, 2) if sum_maker_w > 0 else 0.0,
        "makerNetBps": round(gross_mean, 2),
        "makerAfterFeeBps": round(after_mean, 2),
        "expectedMakerAfterFeeBps": round(exp_after, 2),
        "hybridAfterFeeBps": round(sum_hybrid_after / sum_hybrid_w, 2) if sum_hybrid_w > 0 else 0.0,
        "roundTripCostBps": round(maker_maker_rt if is_m2m else maker_taker_rt, 2),
        "takerRoundTripCostBps": round(taker_rt_cost, 2),
        "avgExitSlipBps": round(sum_exit_slip / sum_maker_w, 2) if sum_maker_w > 0 else 0.0,
        "adverseSel1sBps": round(sum_adv1 / sum_adv1_w, 2) if sum_adv1_w > 0 else 0.0,
        "adverseSel5sBps": round(sum_adv5 / sum_adv5_w, 2) if sum_adv5_w > 0 else 0.0,
        "execConfig": {
            "feeBps": eff_taker_fee,
            "makerFeeBps": eff_maker_fee,
            "takerFeeBps": eff_taker_fee,
            "stampDutyBps": eff_stamp,
            "maxWaitMs": max_wait_ms,
            "cancelLatencyMs": cancel_latency_ms,
            "chaseOnTimeout": chase_on_timeout,
            "exitMode": eff_exit_mode,
            "exitMaxWaitMs": exit_max_wait_ms,
            "simQty": eff_qty,
        },
    }
