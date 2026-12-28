"""Real L3 FIFO Queue Maker Fill Simulator (v0.4).

Unlike naive mid-price or worst-case taker backtests, this simulator places a passive
limit order at the tail of the REAL L3 FIFO queue at `t_sig + latency_ms`, tracks EVERY
pre-existing order ahead of it (`enter_seq <= arr_idx`), deducts EXACT FIFO cancellations
and fills ahead of it, and computes:
  - Real Fill Rate (%) & Average Queue Wait Time (ms)
  - Adverse Selection Markout (+1s / +5s after fill)
  - Maker Net Return (bps) vs Taker Exec Return (bps)
"""

from __future__ import annotations

from typing import Any

import numpy as np

from ..adapters.schema import ASK, BID, KIND_CANCEL, KIND_FILL
from ..engine.clock import CLOSE_AUCTION_START_US, SECOND
from ..engine.orderbook import MarketTape


def simulate_maker_fills(
    tape: MarketTape,
    bar_ts: np.ndarray,
    cont_mask: np.ndarray,
    signals: np.ndarray,
    horizon_s: int = 30,
    latency_ms: int = 0,
    sim_qty: int = 100,
    max_wait_sec: int = 10,
    max_signals: int = 90,
) -> dict[str, Any]:
    """Simulate passive Maker queue-position execution on real L3 order events."""
    if not tape.capabilities.has_order_lifecycle or tape.n == 0:
        return {
            "available": False,
            "reason": "当前数据源不包含逐笔 OrderID，无法执行 L3 排队模拟",
            "simulatedSignals": 0,
            "filledCount": 0,
            "fillRatePct": 0.0,
            "avgWaitMs": 0.0,
            "avgQueueAhead": 0,
            "makerMidBps": 0.0,
            "makerNetBps": 0.0,
            "adverseSel1sBps": 0.0,
            "adverseSel5sBps": 0.0,
        }

    sig_idxs = np.nonzero(cont_mask & (signals != 0))[0]
    if len(sig_idxs) == 0:
        return {
            "available": True,
            "simulatedSignals": 0,
            "filledCount": 0,
            "fillRatePct": 0.0,
            "avgWaitMs": 0.0,
            "avgQueueAhead": 0,
            "makerMidBps": 0.0,
            "makerNetBps": 0.0,
            "adverseSel1sBps": 0.0,
            "adverseSel5sBps": 0.0,
        }

    # Deduplicate clustered consecutive signals (min 10s gap) and cap for sub-100ms response
    min_gap = max(5 * SECOND, min(15 * SECOND, horizon_s * SECOND // 2))
    chosen: list[tuple[int, int]] = []  # (ts_us, dir)
    last_t = -10**18
    for idx in sig_idxs:
        t = int(bar_ts[idx])
        if t - last_t >= min_gap and t + (max_wait_sec + horizon_s) * SECOND < CLOSE_AUCTION_START_US:
            chosen.append((t, int(signals[idx])))
            last_t = t
            if len(chosen) >= max_signals:
                break

    if not chosen:
        return {
            "available": True,
            "simulatedSignals": 0,
            "filledCount": 0,
            "fillRatePct": 0.0,
            "avgWaitMs": 0.0,
            "avgQueueAhead": 0,
            "makerMidBps": 0.0,
            "makerNetBps": 0.0,
            "adverseSel1sBps": 0.0,
            "adverseSel5sBps": 0.0,
        }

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

    filled_cnt = 0
    wait_ms_list: list[float] = []
    q_ahead_list: list[int] = []
    maker_mid_bps: list[float] = []
    maker_net_bps: list[float] = []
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

    for t_sig, s_dir in chosen:
        t_arr = t_sig + latency_ms * 1000
        arr_idx = int(np.searchsorted(ts_all, t_arr, side="right")) - 1
        if arr_idx < 0 or arr_idx >= tape.n - 1:
            continue
        my_side = BID if s_dir > 0 else ASK
        limit_tk = int(b1_arr[arr_idx] if my_side == BID else a1_arr[arr_idx])
        if limit_tk <= 0:
            continue

        # Exact pre-existing FIFO orders strictly ahead of our newly arriving order at `limit_tk`
        active = tape.reconstruct_l3_state(arr_idx)
        ahead: dict[int, int] = {}
        q_ahead = 0
        for a_oid, (sd, tk, rem_q, _) in active.items():
            if sd == my_side and tk == limit_tk and rem_q > 0:
                ahead[a_oid] = rem_q
                q_ahead += rem_q
        q_ahead_list.append(q_ahead)

        t_deadline = t_arr + max_wait_sec * SECOND
        end_idx = int(np.searchsorted(ts_all, t_deadline, side="right"))
        end_idx = min(tape.n, end_idx)

        rem_me = sim_qty
        fill_ts: int | None = None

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
                # 1. Price traded strictly through our limit price -> guaranteed full fill!
                if tk > 0 and ((my_side == BID and tk < limit_tk) or (my_side == ASK and tk > limit_tk)):
                    fill_ts = int(ts_all[j])
                    break
                # 2. Trade at our exact limit price consumes ahead orders, then consumes us!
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
                            break
                    elif p_oid == 0:
                        # Snapshot/unmatched passive fill at our tick
                        take_ahead = min(q, q_ahead)
                        q_ahead -= take_ahead
                        rem_me -= (q - take_ahead)
                        if rem_me <= 0:
                            fill_ts = int(ts_all[j])
                            break

        if fill_ts is not None:
            filled_cnt += 1
            wait_ms_list.append((fill_ts - t_arr) / 1000.0)
            limit_px = limit_tk / 100.0
            b1_ex, a1_ex, mid_ex = _quote_at(fill_ts + horizon_s * SECOND)
            _, _, mid_1s = _quote_at(fill_ts + 1 * SECOND)
            _, _, mid_5s = _quote_at(fill_ts + 5 * SECOND)
            if mid_ex > 0:
                maker_mid_bps.append(((mid_ex - limit_px) / limit_px) * 10_000.0 * s_dir)
                exit_px = b1_ex if s_dir > 0 else a1_ex
                if exit_px > 0:
                    maker_net_bps.append(((exit_px - limit_px) / limit_px) * 10_000.0 * s_dir)
            if mid_1s > 0:
                adv_1s_bps.append(((mid_1s - limit_px) / limit_px) * 10_000.0 * s_dir)
            if mid_5s > 0:
                adv_5s_bps.append(((mid_5s - limit_px) / limit_px) * 10_000.0 * s_dir)

    sim_n = len(chosen)
    return {
        "available": True,
        "simulatedSignals": sim_n,
        "filledCount": filled_cnt,
        "fillRatePct": round((filled_cnt / max(1, sim_n)) * 100.0, 1),
        "avgWaitMs": round(float(np.mean(wait_ms_list)), 1) if wait_ms_list else 0.0,
        "avgQueueAhead": int(round(float(np.mean(q_ahead_list)))) if q_ahead_list else 0,
        "makerMidBps": round(float(np.mean(maker_mid_bps)), 2) if maker_mid_bps else 0.0,
        "makerNetBps": round(float(np.mean(maker_net_bps)), 2) if maker_net_bps else 0.0,
        "adverseSel1sBps": round(float(np.mean(adv_1s_bps)), 2) if adv_1s_bps else 0.0,
        "adverseSel5sBps": round(float(np.mean(adv_5s_bps)), 2) if adv_5s_bps else 0.0,
    }
