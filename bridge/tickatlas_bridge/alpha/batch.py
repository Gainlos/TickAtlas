"""Cross-day / multi-symbol Batch Alpha Runner with ICIR, T-stat, and cross-session Hit/Miss drill-down."""

from __future__ import annotations

import math
from typing import TYPE_CHECKING, Any

import numpy as np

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
    """Run a single causal formula across multiple sessions/days and compute ICIR & global Hit/Miss cases."""
    if not session_ids:
        raise ValueError("请至少选择一个会话进行批量评估")

    per_session: list[dict[str, Any]] = []
    all_hits: list[dict[str, Any]] = []
    all_misses: list[dict[str, Any]] = []
    rank_ics: list[float] = []
    taker_bps_list: list[float] = []
    maker_bps_list: list[float] = []
    mid_bps_list: list[float] = []
    all_causal_ok = True

    for sid in session_ids:
        sess = store.get(sid)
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
        is_us = sess.tape.calendar == "US_NASDAQ"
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
            fee_bps=0.3 if is_us else 1.5,
            stamp_duty_bps=0.0 if is_us else 5.0,
        )
        fs = diag["focusSummary"] or {}
        mk = diag["maker"] or {}
        ric = float(fs.get("rankIc", 0.0))
        mb = float(fs.get("meanMidBps", 0.0))
        tb = float(fs.get("meanExecBps", 0.0))
        mkb = float(mk.get("makerNetBps", 0.0))
        rank_ics.append(ric)
        mid_bps_list.append(mb)
        taker_bps_list.append(tb)
        maker_bps_list.append(mkb)

        per_session.append({
            "sessionId": sid,
            "label": sess.label,
            "symbol": sess.tape.symbol,
            "exchange": sess.tape.exchange,
            "causalityPassed": ev["causality"]["passed"],
            "rankIc": round(ric, 4),
            "meanMidBps": round(mb, 2),
            "takerExecBps": round(tb, 2),
            "makerNetBps": round(mkb, 2),
            "makerFillRatePct": mk.get("fillRatePct", 0.0),
            "signalCount": int(fs.get("signalCount", 0)),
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

    all_hits.sort(key=lambda x: -x["execBps"])
    all_misses.sort(key=lambda x: x["execBps"])

    return {
        "name": name,
        "grid": grid,
        "focusHorizonSec": focus_horizon,
        "latencyMs": latency_ms,
        "sessionCount": k,
        "allCausalityPassed": all_causal_ok,
        "aggregate": {
            "meanRankIc": round(mean_ic, 4),
            "stdRankIc": round(std_ic, 4),
            "icir": round(icir, 3),
            "tStat": round(t_stat, 2),
            "meanMidBps": round(float(np.mean(mid_bps_list)), 2) if k else 0.0,
            "meanTakerExecBps": round(float(np.mean(taker_bps_list)), 2) if k else 0.0,
            "meanMakerNetBps": round(float(np.mean(maker_bps_list)), 2) if k else 0.0,
            "cumTakerCurve": [round(float(x), 2) for x in np.cumsum(taker_bps_list)],
            "cumMakerCurve": [round(float(x), 2) for x in np.cumsum(maker_bps_list)],
        },
        "sessions": per_session,
        "globalCases": {
            "worstMisses": all_misses[:12],
            "bestHits": all_hits[:12],
        },
    }
