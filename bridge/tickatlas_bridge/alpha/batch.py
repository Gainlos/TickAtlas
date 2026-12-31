"""Cross-day / multi-symbol Batch Alpha Runner with market-aware fee presets,
trade-count-weighted cumulative PnL curves, and same-day cross-sectional correlation warnings.
"""

from __future__ import annotations

import math
from typing import TYPE_CHECKING, Any

import numpy as np

from ..engine.clock import get_calendar
from .diagnostics import diagnose_factor
from .runtime import evaluate_alpha_formula

if TYPE_CHECKING:
    from .store import SessionStore


def run_batch_alpha(
    store: SessionStore,
    session_ids: list[str],
    code: str,
    name: str = "批量验证 Alpha",
    grid: str = "1s",
    threshold: float = 2.0,
    signal_mode: str = "upper",
    direction: int = 1,
    focus_horizon: int = 30,
    latency_ms: int = 0,
) -> dict[str, Any]:
    """Run a single causal formula across multiple sessions/days with per-market fees & weighted PnL curves."""
    if not session_ids:
        raise ValueError("请至少选择一个会话进行批量评估")

    per_session: list[dict[str, Any]] = []
    all_hits: list[dict[str, Any]] = []
    all_misses: list[dict[str, Any]] = []
    rank_ics: list[float] = []
    taker_bps_list: list[float] = []
    maker_bps_list: list[float] = []
    maker_after_bps_list: list[float] = []
    mid_bps_list: list[float] = []
    # Trade-count-weighted session total PnL (bps * non-overlapping/filled trades) for true equity curve
    session_taker_total_bps: list[float] = []
    session_maker_total_bps: list[float] = []
    session_sig_weights: list[int] = []
    session_mk_weights: list[int] = []
    dates_seen: set[str] = set()
    all_causal_ok = True

    for sid in session_ids:
        sess = store.get(sid)
        cal = get_calendar(sess.tape.calendar)
        dt = sess.tape.capabilities.dataset_date
        if dt:
            dates_seen.add(dt)

        ev = evaluate_alpha_formula(
            sess.tape,
            code=code,
            grid=grid,
            threshold=threshold,
            signal_mode=signal_mode,
            direction=direction,
            check_causality=True,
        )
        if not ev["causality"]["passed"]:
            all_causal_ok = False

        diag = diagnose_factor(
            sess.tape,
            ev["values"],
            ev["signals"],
            ts_us=ev["ts_us"],
            is_continuous=ev["is_continuous"],
            grid=ev["grid"],
            bar_sec_approx=ev["bar_sec_approx"],
            focus_horizon=focus_horizon,
            latency_ms=latency_ms,
            direction=direction,
            run_maker_sim=True,
            fee_bps=cal.default_taker_fee_bps,
            maker_fee_bps=cal.default_maker_fee_bps,
            taker_fee_bps=cal.default_taker_fee_bps,
            stamp_duty_bps=cal.default_stamp_duty_bps,
            sim_qty=cal.default_sim_qty,
        )
        fs = diag["focusSummary"] or {}
        mk = diag["maker"] or {}
        ric = float(fs.get("rankIc", 0.0))
        mb = float(fs.get("meanMidBps", 0.0))
        tb = float(fs.get("meanExecBps", 0.0))
        tb_after = float(fs.get("takerAfterFeeBps", tb))
        no_cnt = int(fs.get("nonOverlapSignals", 0))
        no_tb_after = float(fs.get("nonOverlapTakerAfterFeeBps", tb_after))
        mk_avail = bool(mk.get("available"))
        mkb = float(mk.get("makerNetBps", 0.0)) if mk_avail else tb
        mkb_after = float(mk.get("makerAfterFeeBps", 0.0)) if mk_avail else tb_after
        mk_fills = int(mk.get("filledCount", 0)) if mk_avail else no_cnt

        rank_ics.append(ric)
        mid_bps_list.append(mb)
        taker_bps_list.append(tb)
        maker_bps_list.append(mkb)
        maker_after_bps_list.append(mkb_after)

        session_sig_weights.append(no_cnt)
        session_mk_weights.append(mk_fills)
        session_taker_total_bps.append(no_tb_after * no_cnt)
        session_maker_total_bps.append(mkb_after * mk_fills)

        per_session.append({
            "sessionId": sid,
            "label": sess.label,
            "symbol": sess.tape.symbol,
            "exchange": sess.tape.exchange,
            "datasetDate": dt,
            "causalityPassed": ev["causality"]["passed"],
            "rankIc": round(ric, 4),
            "meanMidBps": round(mb, 2),
            "takerExecBps": round(tb, 2),
            "takerAfterFeeBps": round(tb_after, 2),
            "makerNetBps": round(mkb, 2),
            "makerAfterFeeBps": round(mkb_after, 2),
            "makerFillRatePct": mk.get("fillRatePct", 0.0),
            "signalCount": int(fs.get("signalCount", 0)),
            "nonOverlapSignals": no_cnt,
            "filledMakerCount": mk_fills,
            "hitRate": fs.get("hitRate", 0.0),
        })

        for c in diag["cases"]["bestHits"][:5]:
            all_hits.append({**c, "sessionId": sid, "label": sess.label, "symbol": sess.tape.symbol})
        for c in diag["cases"]["worstMisses"][:5]:
            all_misses.append({**c, "sessionId": sid, "label": sess.label, "symbol": sess.tape.symbol})

    k = len(rank_ics)
    mean_ic = float(np.mean(rank_ics)) if k else 0.0
    std_ic = float(np.std(rank_ics, ddof=1)) if k > 1 else 0.0
    icir = (mean_ic / std_ic) if std_ic > 1e-8 else 0.0
    t_stat = (mean_ic / (std_ic / math.sqrt(k))) if (k > 1 and std_ic > 1e-8) else 0.0

    tot_sig_w = sum(session_sig_weights)
    tot_mk_w = sum(session_mk_weights)
    weighted_taker_after = (sum(session_taker_total_bps) / tot_sig_w) if tot_sig_w > 0 else 0.0
    weighted_maker_after = (sum(session_maker_total_bps) / tot_mk_w) if tot_mk_w > 0 else 0.0

    same_day_only = k > 1 and len(dates_seen) == 1
    scope = "cross_symbol_same_day" if same_day_only else ("multi_day" if len(dates_seen) > 1 else "multi_session")
    scope_warning = (
        f"注意：当前 {k} 个会话全部来自同一交易日 ({next(iter(dates_seen))})，截面相关性高，ICIR/T-Stat 仅反映同日跨股一致性，不代表跨日稳健性。"
        if same_day_only
        else ""
    )

    all_hits.sort(key=lambda x: -x["execBps"])
    all_misses.sort(key=lambda x: x["execBps"])

    return {
        "name": name,
        "grid": grid,
        "focusHorizonSec": focus_horizon,
        "latencyMs": latency_ms,
        "sessionCount": k,
        "uniqueDates": sorted(dates_seen),
        "scope": scope,
        "scopeWarning": scope_warning,
        "allCausalityPassed": all_causal_ok,
        "aggregate": {
            "meanRankIc": round(mean_ic, 4),
            "stdRankIc": round(std_ic, 4),
            "icir": round(icir, 3),
            "tStat": round(t_stat, 2),
            "meanMidBps": round(float(np.mean(mid_bps_list)), 2) if k else 0.0,
            "meanTakerExecBps": round(float(np.mean(taker_bps_list)), 2) if k else 0.0,
            "meanMakerNetBps": round(float(np.mean(maker_bps_list)), 2) if k else 0.0,
            "weightedTakerAfterFeeBps": round(weighted_taker_after, 2),
            "weightedMakerAfterFeeBps": round(weighted_maker_after, 2),
            "totalNonOverlapSignals": tot_sig_w,
            "totalMakerFills": tot_mk_w,
            # Trade-count weighted cumulative AFTER-FEE PnL curves (true additive PnL in bps)
            "cumTakerCurve": [round(float(x), 1) for x in np.cumsum(session_taker_total_bps)],
            "cumMakerCurve": [round(float(x), 1) for x in np.cumsum(session_maker_total_bps)],
        },
        "sessions": per_session,
        "globalCases": {
            "worstMisses": all_misses[:12],
            "bestHits": all_hits[:12],
        },
    }
