"""QR Alpha factor diagnostic suite:
- Multi-horizon MidPrice & spread-adjusted Executable returns (Ask1 buy / Bid1 sell)
- Sub-second exact execution latency decay simulation (+0ms / +20ms / +100ms / +500ms / +1s / +3s)
- Pearson IC & Spearman RankIC, 5-quantile breakdown, autocorrelation & half-life
- Deduplicated Hit / Miss / Extreme episode navigator for instant microstructure drill-down
"""

from __future__ import annotations

import math
from typing import Any

import numpy as np

from ..engine.clock import SECOND, format_session_us
from ..engine.orderbook import MarketTape

DEFAULT_HORIZONS = (1, 5, 10, 30, 60, 300)
LATENCY_GRID_MS = (0, 20, 100, 500, 1000, 3000)


def _rankdata(x: np.ndarray) -> np.ndarray:
    """Fast average-tie rank without scipy dependency."""
    n = len(x)
    order = np.argsort(x, kind="mergesort")
    ranks = np.empty(n, dtype=np.float64)
    sorted_x = x[order]
    i = 0
    while i < n:
        j = i + 1
        while j < n and sorted_x[j] == sorted_x[i]:
            j += 1
        avg_r = 0.5 * (i + j - 1) + 1.0
        ranks[order[i:j]] = avg_r
        i = j
    return ranks


def _pearson(a: np.ndarray, b: np.ndarray) -> float:
    if len(a) < 5:
        return 0.0
    da = a - np.mean(a)
    db = b - np.mean(b)
    denom = float(np.sqrt(np.dot(da, da) * np.dot(db, db)))
    if denom <= 1e-12:
        return 0.0
    return float(np.dot(da, db) / denom)


def _spearman(a: np.ndarray, b: np.ndarray) -> float:
    if len(a) < 5:
        return 0.0
    return _pearson(_rankdata(a), _rankdata(b))


def _lookup_quotes_at(tape: MarketTape, target_us: np.ndarray) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Exact sub-second (bid1, ask1, mid) lookup in Yuan for an array of target timestamps."""
    idxs = np.searchsorted(tape.ts_us, target_us, side="right") - 1
    valid = (idxs >= 0) & (idxs < tape.n)
    safe_idx = np.clip(idxs, 0, max(0, tape.n - 1))
    b1 = np.where(valid, tape.best_bid_tick[safe_idx] / 100.0, np.nan)
    a1 = np.where(valid, tape.best_ask_tick[safe_idx] / 100.0, np.nan)
    mid = np.where(valid & (b1 > 0) & (a1 > 0), (b1 + a1) * 0.5, np.nan)
    return b1, a1, mid


def _compute_horizon_metrics(
    tape: MarketTape,
    bar_ts: np.ndarray,
    cont_mask: np.ndarray,
    values: np.ndarray,
    signals: np.ndarray,
    horizon_s: int,
    latency_ms: int,
    direction: int,
) -> dict[str, Any]:
    entry_us = bar_ts + int(latency_ms) * 1000
    exit_us = entry_us + int(horizon_s) * SECOND

    # Exclude exits that cross out of continuous trading window
    valid_window = cont_mask & (exit_us <= int(bar_ts[cont_mask][-1]) if np.any(cont_mask) else False)
    b1_in, a1_in, mid_in = _lookup_quotes_at(tape, entry_us)
    b1_out, a1_out, mid_out = _lookup_quotes_at(tape, exit_us)

    ok = valid_window & np.isfinite(values) & np.isfinite(mid_in) & np.isfinite(mid_out) & (mid_in > 0) & (b1_in > 0) & (a1_in > 0) & (b1_out > 0) & (a1_out > 0)
    if not np.any(ok):
        return {
            "horizonSec": horizon_s,
            "latencyMs": latency_ms,
            "samples": 0,
            "ic": 0.0,
            "rankIc": 0.0,
            "signalCount": 0,
            "meanMidBps": 0.0,
            "meanExecBps": 0.0,
            "hitRate": 0.0,
            "avgSpreadBps": 0.0,
            "_raw": None,
        }

    dir_mult = 1.0 if direction >= 0 else -1.0
    mid_ret_bps = ((mid_out - mid_in) / mid_in) * 10_000.0
    exec_long_bps = ((b1_out - a1_in) / mid_in) * 10_000.0
    exec_short_bps = ((b1_in - a1_out) / mid_in) * 10_000.0
    spread_bps = ((a1_in - b1_in) / mid_in) * 10_000.0

    ic = _pearson(values[ok] * dir_mult, mid_ret_bps[ok])
    rank_ic = _spearman(values[ok] * dir_mult, mid_ret_bps[ok])

    sig_ok = ok & (signals != 0)
    sig_cnt = int(np.count_nonzero(sig_ok))
    if sig_cnt > 0:
        s_dir = signals[sig_ok].astype(np.float64)
        s_mid = mid_ret_bps[sig_ok] * s_dir
        s_exec = np.where(s_dir > 0, exec_long_bps[sig_ok], exec_short_bps[sig_ok])
        mean_mid = float(np.mean(s_mid))
        mean_exec = float(np.mean(s_exec))
        hit_rate = float(np.mean(s_mid > 0))
        exec_hit_rate = float(np.mean(s_exec > 0))
        avg_sp = float(np.mean(spread_bps[sig_ok]))
    else:
        mean_mid = mean_exec = hit_rate = exec_hit_rate = 0.0
        avg_sp = float(np.mean(spread_bps[ok]))

    return {
        "horizonSec": horizon_s,
        "latencyMs": latency_ms,
        "samples": int(np.count_nonzero(ok)),
        "ic": round(ic, 4),
        "rankIc": round(rank_ic, 4),
        "signalCount": sig_cnt,
        "meanMidBps": round(mean_mid, 2),
        "meanExecBps": round(mean_exec, 2),
        "hitRate": round(hit_rate * 100.0, 1),
        "execHitRate": round(exec_hit_rate * 100.0, 1),
        "avgSpreadBps": round(avg_sp, 2),
        "_raw": {
            "ok": ok,
            "sig_ok": sig_ok,
            "mid_ret_bps": mid_ret_bps,
            "exec_long_bps": exec_long_bps,
            "exec_short_bps": exec_short_bps,
            "spread_bps": spread_bps,
            "mid_in": mid_in,
            "mid_out": mid_out,
            "entry_us": entry_us,
        },
    }


def _dedup_cases(
    indices: np.ndarray,
    scores: np.ndarray,
    descending: bool,
    bar_ts: np.ndarray,
    values: np.ndarray,
    signals: np.ndarray,
    raw: dict[str, Any],
    limit: int = 10,
    min_gap_us: int = 10 * SECOND,
) -> list[dict[str, Any]]:
    if len(indices) == 0:
        return []
    order = np.argsort(-scores if descending else scores)
    picked: list[int] = []
    picked_ts: list[int] = []
    for o in order:
        idx = int(indices[o])
        t = int(bar_ts[idx])
        if any(abs(t - pt) < min_gap_us for pt in picked_ts):
            continue
        picked.append(idx)
        picked_ts.append(t)
        if len(picked) >= limit:
            break

    out: list[dict[str, Any]] = []
    for idx in picked:
        sig = int(signals[idx])
        sgn = sig if sig != 0 else 1
        m_bps = float(raw["mid_ret_bps"][idx]) * sgn
        e_bps = float(raw["exec_long_bps"][idx] if sgn > 0 else raw["exec_short_bps"][idx])
        t = int(bar_ts[idx])
        out.append({
            "barIdx": idx,
            "tsUs": t,
            "timeStr": format_session_us(t, 0),
            "value": round(float(values[idx]), 4),
            "signal": sig,
            "entryMid": round(float(raw["mid_in"][idx]), 3),
            "exitMid": round(float(raw["mid_out"][idx]), 3),
            "midBps": round(m_bps, 2),
            "execBps": round(e_bps, 2),
            "spreadBps": round(float(raw["spread_bps"][idx]), 2),
        })
    return out


def diagnose_factor(
    tape: MarketTape,
    values: np.ndarray,
    signals: np.ndarray,
    horizons: tuple[int, ...] = DEFAULT_HORIZONS,
    focus_horizon: int = 30,
    latency_ms: int = 0,
    direction: int = 1,
) -> dict[str, Any]:
    """Run complete QR microstructure diagnostics on a 1s-aligned factor vector."""
    prim = tape.primitives
    bar_ts = prim.ts_us
    cont_mask = prim.is_continuous

    # 1. Multi-horizon matrix at requested latency
    horizon_rows: list[dict[str, Any]] = []
    focus_raw: dict[str, Any] | None = None
    focus_summary: dict[str, Any] | None = None
    for h in horizons:
        res = _compute_horizon_metrics(tape, bar_ts, cont_mask, values, signals, h, latency_ms, direction)
        raw = res.pop("_raw")
        horizon_rows.append(res)
        if h == focus_horizon:
            focus_raw = raw
            focus_summary = res

    if focus_raw is None:
        res = _compute_horizon_metrics(tape, bar_ts, cont_mask, values, signals, focus_horizon, latency_ms, direction)
        focus_raw = res.pop("_raw")
        focus_summary = res

    # 2. Sub-second Execution Latency Decay Curve at focus_horizon
    latency_curve: list[dict[str, Any]] = []
    for l_ms in LATENCY_GRID_MS:
        lr = _compute_horizon_metrics(tape, bar_ts, cont_mask, values, signals, focus_horizon, l_ms, direction)
        lr.pop("_raw", None)
        latency_curve.append({
            "latencyMs": l_ms,
            "rankIc": lr["rankIc"],
            "meanMidBps": lr["meanMidBps"],
            "meanExecBps": lr["meanExecBps"],
            "hitRate": lr["hitRate"],
        })

    # 3. 5-Quantile Breakdown & Case Navigator at focus_horizon
    quantiles: list[dict[str, Any]] = []
    best_hits: list[dict[str, Any]] = []
    worst_misses: list[dict[str, Any]] = []
    extremes: list[dict[str, Any]] = []

    if focus_raw is not None:
        ok = focus_raw["ok"]
        ok_idxs = np.nonzero(ok)[0]
        if len(ok_idxs) >= 25:
            fv = values[ok_idxs]
            mr = focus_raw["mid_ret_bps"][ok_idxs]
            el = focus_raw["exec_long_bps"][ok_idxs]
            es = focus_raw["exec_short_bps"][ok_idxs]
            edges = np.quantile(fv, [0.0, 0.2, 0.4, 0.6, 0.8, 1.0])
            for q_i in range(5):
                lo, hi = float(edges[q_i]), float(edges[q_i + 1])
                mask_q = (fv >= lo) & (fv <= hi if q_i == 4 else fv < hi)
                if not np.any(mask_q):
                    mask_q = (fv >= lo) & (fv <= hi)
                cnt = int(np.count_nonzero(mask_q))
                quantiles.append({
                    "label": f"Q{q_i + 1}",
                    "lo": round(lo, 4),
                    "hi": round(hi, 4),
                    "count": cnt,
                    "meanMidBps": round(float(np.mean(mr[mask_q])), 2) if cnt else 0.0,
                    "meanExecLongBps": round(float(np.mean(el[mask_q])), 2) if cnt else 0.0,
                    "meanExecShortBps": round(float(np.mean(es[mask_q])), 2) if cnt else 0.0,
                })

        # Deduplicated Hit / Miss / Extreme cases
        sig_idxs = np.nonzero(focus_raw["sig_ok"])[0]
        if len(sig_idxs) > 0:
            s_dir = signals[sig_idxs]
            exec_scores = np.where(s_dir > 0, focus_raw["exec_long_bps"][sig_idxs], focus_raw["exec_short_bps"][sig_idxs])
            best_hits = _dedup_cases(sig_idxs, exec_scores, True, bar_ts, values, signals, focus_raw, limit=8)
            worst_misses = _dedup_cases(sig_idxs, exec_scores, False, bar_ts, values, signals, focus_raw, limit=8)
        if len(ok_idxs) > 0:
            abs_scores = np.abs(values[ok_idxs])
            extremes = _dedup_cases(ok_idxs, abs_scores, True, bar_ts, values, signals, focus_raw, limit=8)

    # 4. Distribution, Autocorrelation & Half-Life
    cont_vals = values[cont_mask]
    finite_vals = cont_vals[np.isfinite(cont_vals)]
    n_cont = int(np.count_nonzero(cont_mask))
    if len(finite_vals) >= 10:
        ac1 = _pearson(finite_vals[:-1], finite_vals[1:])
        half_life = (-math.log(2.0) / math.log(ac1)) if (0.0 < ac1 < 0.9999) else (999.0 if ac1 >= 0.9999 else 0.0)
        hist_counts, hist_edges = np.histogram(finite_vals, bins=16)
        dist = {
            "finiteCount": len(finite_vals),
            "finitePct": round(len(finite_vals) / max(1, n_cont) * 100.0, 1),
            "mean": round(float(np.mean(finite_vals)), 4),
            "std": round(float(np.std(finite_vals)), 4),
            "p05": round(float(np.quantile(finite_vals, 0.05)), 4),
            "p50": round(float(np.quantile(finite_vals, 0.50)), 4),
            "p95": round(float(np.quantile(finite_vals, 0.95)), 4),
            "autocorr1": round(ac1, 4),
            "halfLifeSec": round(half_life, 1),
            "histogram": {
                "counts": [int(c) for c in hist_counts],
                "edges": [round(float(e), 4) for e in hist_edges],
            },
        }
    else:
        dist = {
            "finiteCount": len(finite_vals),
            "finitePct": 0.0,
            "mean": 0.0,
            "std": 0.0,
            "p05": 0.0,
            "p50": 0.0,
            "p95": 0.0,
            "autocorr1": 0.0,
            "halfLifeSec": 0.0,
            "histogram": {"counts": [], "edges": []},
        }

    return {
        "focusHorizonSec": focus_horizon,
        "latencyMs": latency_ms,
        "direction": direction,
        "focusSummary": focus_summary,
        "horizons": horizon_rows,
        "latencyCurve": latency_curve,
        "quantiles": quantiles,
        "distribution": dist,
        "cases": {
            "bestHits": best_hits,
            "worstMisses": worst_misses,
            "extremes": extremes,
        },
    }
