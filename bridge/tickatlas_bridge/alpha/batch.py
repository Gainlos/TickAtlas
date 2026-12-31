"""Cross-day / multi-symbol Batch Alpha Runner (v0.9):
- Full execution config pass-through (Maker/Taker fees, exitMode, chase, wait, cancel latency)
- Partial-fill-weighted PnL & cumulative curves (weights by `totalFilledWeight`, NOT raw fill count)
- Portfolio-level Session Sharpe, Max Drawdown & Win-Session Rate
- True Cross-Sectional RankIC / CS-ICIR (strictly separated from Time-Series RankIC)
- Chronological In-Sample / Out-of-Sample (IS/OOS) split comparison
"""

from __future__ import annotations

import math
from typing import TYPE_CHECKING, Any

import numpy as np

from ..engine.clock import SECOND, get_calendar
from ..engine.orderbook import MarketTape
from .diagnostics import _lookup_quotes_at, _spearman, diagnose_factor
from .runtime import evaluate_alpha_formula

if TYPE_CHECKING:
    from .store import SessionStore


def _extract_cs_slice(
    tape: MarketTape,
    bar_ts: np.ndarray,
    cont_mask: np.ndarray,
    values: np.ndarray,
    focus_horizon: int,
    latency_ms: int,
    direction: int,
    step_s: int = 5,
) -> dict[str, Any] | None:
    """Extract compact 5s aligned (ts_sec, directed_factor, fwd_ret_bps) for true Cross-Sectional IC."""
    cal = get_calendar(tape.calendar)
    lunch_u = cal.lunch_fold_s * SECOND
    dt = tape.capabilities.dataset_date
    if not dt or not np.any(cont_mask):
        return None
    cont_idxs = np.nonzero(cont_mask)[0]
    if len(cont_idxs) < 20:
        return None

    # Snap onto regular `step_s` second clock ticks for exact cross-symbol timestamp alignment
    t0_s = int(bar_ts[cont_idxs[0]] // SECOND)
    t1_s = int(bar_ts[cont_idxs[-1]] // SECOND)
    grid_s = np.arange(((t0_s // step_s) + 1) * step_s, t1_s, step_s, dtype=np.int64)
    if len(grid_s) < 10:
        return None
    grid_us = grid_s * SECOND
    src_i = np.searchsorted(bar_ts, grid_us, side="right") - 1
    valid_i = src_i >= 0
    if not np.any(valid_i):
        return None
    grid_s = grid_s[valid_i]
    grid_us = grid_us[valid_i]
    src_i = src_i[valid_i]

    # Never carry across lunch break
    if lunch_u > 0:
        ok_lunch = ~((bar_ts[src_i] <= lunch_u) & (grid_us > lunch_u))
        ok_fwd_lunch = ~((grid_us <= lunch_u) & (grid_us + focus_horizon * SECOND >= lunch_u))
        keep = ok_lunch & ok_fwd_lunch
        grid_s, grid_us, src_i = grid_s[keep], grid_us[keep], src_i[keep]
    if len(grid_s) < 10:
        return None

    dir_mult = 1.0 if direction >= 0 else -1.0
    fv = values[src_i] * dir_mult
    entry_us = grid_us + int(latency_ms) * 1000
    exit_us = entry_us + int(focus_horizon) * SECOND
    _, _, mid_in = _lookup_quotes_at(tape, entry_us)
    _, _, mid_out = _lookup_quotes_at(tape, exit_us)
    ok = np.isfinite(fv) & np.isfinite(mid_in) & np.isfinite(mid_out) & (mid_in > 0)
    if int(np.count_nonzero(ok)) < 10:
        return None
    ret = ((mid_out[ok] - mid_in[ok]) / mid_in[ok]) * 10_000.0
    return {
        "groupKey": (dt, tape.calendar),
        "symbol": tape.symbol,
        "ts_s": grid_s[ok],
        "fv": fv[ok],
        "ret": ret,
    }


def _compute_cross_sectional_ic(cs_slices: list[dict[str, Any]]) -> dict[str, Any]:
    """Compute true Cross-Sectional Spearman RankIC across >= 2 symbols sharing the same (date, calendar)."""
    groups: dict[tuple[str, str], dict[str, dict[str, Any]]] = {}
    for sl in cs_slices:
        gk = sl["groupKey"]
        sym = sl["symbol"]
        groups.setdefault(gk, {})[sym] = sl

    cs_ics: list[float] = []
    valid_groups = 0
    total_syms: set[str] = set()

    for _, sym_map in groups.items():
        if len(sym_map) < 2:
            continue
        valid_groups += 1
        total_syms.update(sym_map.keys())
        # Map each symbol's ts_s -> (fv, ret)
        per_ts: dict[int, list[tuple[float, float]]] = {}
        for sl in sym_map.values():
            ts_arr, fv_arr, ret_arr = sl["ts_s"], sl["fv"], sl["ret"]
            for t, v, r in zip(ts_arr, fv_arr, ret_arr):
                per_ts.setdefault(int(t), []).append((float(v), float(r)))
        for t in sorted(per_ts.keys()):
            pairs = per_ts[t]
            if len(pairs) < 2:
                continue
            fvs = np.array([p[0] for p in pairs], dtype=np.float64)
            rets = np.array([p[1] for p in pairs], dtype=np.float64)
            if len(pairs) == 2:
                # Exact 2-stock directional concordance (+1 / -1 / 0)
                df = fvs[1] - fvs[0]
                dr = rets[1] - rets[0]
                if abs(df) > 1e-12 and abs(dr) > 1e-12:
                    cs_ics.append(1.0 if (df * dr > 0) else -1.0)
            else:
                # Spearman across cross-section
                r_f = np.argsort(np.argsort(fvs)).astype(np.float64)
                r_r = np.argsort(np.argsort(rets)).astype(np.float64)
                df = r_f - np.mean(r_f)
                dr = r_r - np.mean(r_r)
                den = float(np.sqrt(np.dot(df, df) * np.dot(dr, dr)))
                if den > 1e-12:
                    cs_ics.append(float(np.dot(df, dr) / den))

    if not cs_ics:
        return {
            "available": False,
            "groupCount": valid_groups,
            "symbolCount": len(total_syms),
            "timestampCount": 0,
            "meanCsRankIc": 0.0,
            "stdCsRankIc": 0.0,
            "csIcir": 0.0,
            "csTStat": 0.0,
            "note": "需要同交易日 >= 2 只标的才能计算真实截面 RankIC",
        }

    arr = np.asarray(cs_ics, dtype=np.float64)
    mu = float(np.mean(arr))
    sd = float(np.std(arr, ddof=1)) if len(arr) > 1 else 0.0
    icir = (mu / sd) if sd > 1e-8 else 0.0
    t_stat = (mu / (sd / math.sqrt(len(arr)))) if (len(arr) > 1 and sd > 1e-8) else 0.0
    return {
        "available": True,
        "groupCount": valid_groups,
        "symbolCount": len(total_syms),
        "timestampCount": len(cs_ics),
        "meanCsRankIc": round(mu, 4),
        "stdCsRankIc": round(sd, 4),
        "csIcir": round(icir, 3),
        "csTStat": round(t_stat, 2),
        "note": f"基于 {valid_groups} 个同日截面组 ({len(total_syms)} 标的 · {len(cs_ics)} 同步截面点) 计算真实截面 RankIC",
    }


def _max_drawdown_from_cum(cum_curve: np.ndarray) -> float:
    if len(cum_curve) == 0:
        return 0.0
    peaks = np.maximum.accumulate(np.concatenate(([0.0], cum_curve)))[1:]
    return float(np.max(peaks - cum_curve))


def _summarize_subset(rows: list[dict[str, Any]]) -> dict[str, Any]:
    k = len(rows)
    if k == 0:
        return {
            "sessionCount": 0,
            "meanRankIc": 0.0,
            "icir": 0.0,
            "weightedTakerAfterFeeBps": 0.0,
            "weightedMakerAfterFeeBps": 0.0,
        }
    rics = [float(r["rankIc"]) for r in rows]
    mu = float(np.mean(rics))
    sd = float(np.std(rics, ddof=1)) if k > 1 else 0.0
    icir = (mu / sd) if sd > 1e-8 else 0.0
    t_w = sum(float(r["_takerWeight"]) for r in rows)
    m_w = sum(float(r["_makerWeight"]) for r in rows)
    t_tot = sum(float(r["_takerTotalBps"]) for r in rows)
    m_tot = sum(float(r["_makerTotalBps"]) for r in rows)
    return {
        "sessionCount": k,
        "meanRankIc": round(mu, 4),
        "icir": round(icir, 3),
        "weightedTakerAfterFeeBps": round(t_tot / t_w, 2) if t_w > 0 else 0.0,
        "weightedMakerAfterFeeBps": round(m_tot / m_w, 2) if m_w > 0 else 0.0,
    }


def evaluate_single_session_for_batch(
    sid: str,
    label: str,
    tape: MarketTape,
    code: str,
    grid: str,
    threshold: float,
    signal_mode: str,
    direction: int,
    focus_horizon: int,
    latency_ms: int,
    fee_bps: float | None = None,
    maker_fee_bps: float | None = None,
    taker_fee_bps: float | None = None,
    stamp_duty_bps: float | None = None,
    max_wait_ms: int = 10_000,
    cancel_latency_ms: int = 20,
    chase_on_timeout: bool = False,
    exit_mode: str = "taker_sweep",
    exit_max_wait_ms: int = 5_000,
    warmup_exclude_s: int = 0,
    sim_qty: int | None = None,
) -> dict[str, Any]:
    """Evaluate one tape and return compact metrics + Hit/Miss cases + CS slice (allows immediate memory release)."""
    cal = get_calendar(tape.calendar)
    dt = tape.capabilities.dataset_date
    ev = evaluate_alpha_formula(
        tape,
        code=code,
        grid=grid,
        threshold=threshold,
        signal_mode=signal_mode,
        direction=direction,
        check_causality=True,
    )
    eff_maker_fee = cal.default_maker_fee_bps if (maker_fee_bps is None and fee_bps is None) else (maker_fee_bps if maker_fee_bps is not None else fee_bps)
    eff_taker_fee = cal.default_taker_fee_bps if (taker_fee_bps is None and fee_bps is None) else (taker_fee_bps if taker_fee_bps is not None else fee_bps)
    eff_stamp = cal.default_stamp_duty_bps if stamp_duty_bps is None else stamp_duty_bps

    diag = diagnose_factor(
        tape,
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
        run_execution_alpha=False,
        run_portfolio_sim=False,
        fee_bps=eff_taker_fee,
        maker_fee_bps=eff_maker_fee,
        taker_fee_bps=eff_taker_fee,
        stamp_duty_bps=eff_stamp,
        max_wait_ms=max_wait_ms,
        cancel_latency_ms=cancel_latency_ms,
        chase_on_timeout=chase_on_timeout,
        exit_mode=exit_mode,
        exit_max_wait_ms=exit_max_wait_ms,
        warmup_exclude_s=warmup_exclude_s,
        sim_qty=sim_qty if sim_qty is not None else cal.default_sim_qty,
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
    # Weight by true filled-fraction weight (`totalFilledWeight`) instead of raw filledCount!
    mk_weight = float(mk.get("totalFilledWeight", 0.0)) if mk_avail else float(no_cnt)
    if mk_avail and chase_on_timeout:
        mkb_after = float(mk.get("hybridAfterFeeBps", mkb_after))
        mk_weight = float(mk.get("totalHybridWeight", mk_weight))

    cs_slice = _extract_cs_slice(
        tape, ev["ts_us"], ev["is_continuous"], ev["values"], focus_horizon, latency_ms, direction
    )
    hits = [{**c, "sessionId": sid, "label": label, "symbol": tape.symbol} for c in diag["cases"]["bestHits"][:5]]
    misses = [{**c, "sessionId": sid, "label": label, "symbol": tape.symbol} for c in diag["cases"]["worstMisses"][:5]]

    return {
        "row": {
            "sessionId": sid,
            "label": label,
            "symbol": tape.symbol,
            "exchange": tape.exchange,
            "datasetDate": dt,
            "causalityPassed": bool(ev["causality"]["passed"]),
            "rankIc": round(ric, 4),
            "meanMidBps": round(mb, 2),
            "takerExecBps": round(tb, 2),
            "takerAfterFeeBps": round(tb_after, 2),
            "makerNetBps": round(mkb, 2),
            "makerAfterFeeBps": round(mkb_after, 2),
            "expectedMakerAfterFeeBps": round(float(mk.get("expectedMakerAfterFeeBps", 0.0)), 2) if mk_avail else round(tb_after, 2),
            "makerFillRatePct": float(mk.get("fillRatePct", 0.0)),
            "totalFilledWeight": round(mk_weight, 4),
            "signalCount": int(fs.get("signalCount", 0)),
            "nonOverlapSignals": no_cnt,
            "filledMakerCount": mk_fills,
            "hitRate": fs.get("hitRate", 0.0),
            "_takerWeight": float(no_cnt),
            "_makerWeight": mk_weight,
            "_takerTotalBps": no_tb_after * float(no_cnt),
            "_makerTotalBps": mkb_after * mk_weight,
        },
        "hits": hits,
        "misses": misses,
        "csSlice": cs_slice,
    }


def aggregate_batch_results(
    results: list[dict[str, Any]],
    name: str,
    grid: str,
    focus_horizon: int,
    latency_ms: int,
    oos_split_ratio: float | None = None,
    oos_split_date: str | None = None,
    source: str = "active_sessions",
) -> dict[str, Any]:
    """Aggregate per-session batch/panel evaluations into TS-IC, CS-IC, IS/OOS, Sharpe & MaxDD."""
    # Sort chronologically by datasetDate (stable on label) for accurate cumulative PnL & IS/OOS split
    ordered = sorted(results, key=lambda item: (item["row"].get("datasetDate") or "9999-99-99", item["row"]["label"]))
    rows_internal = [item["row"] for item in ordered]
    cs_slices = [item["csSlice"] for item in ordered if item["csSlice"] is not None]

    all_hits: list[dict[str, Any]] = []
    all_misses: list[dict[str, Any]] = []
    for item in ordered:
        all_hits.extend(item["hits"])
        all_misses.extend(item["misses"])

    k = len(rows_internal)
    dates_seen = {r["datasetDate"] for r in rows_internal if r.get("datasetDate")}
    all_causal_ok = all(r["causalityPassed"] for r in rows_internal)

    rank_ics = [float(r["rankIc"]) for r in rows_internal]
    mid_bps = [float(r["meanMidBps"]) for r in rows_internal]
    taker_bps = [float(r["takerExecBps"]) for r in rows_internal]
    maker_bps = [float(r["makerNetBps"]) for r in rows_internal]
    sess_taker_tot = np.array([float(r["_takerTotalBps"]) for r in rows_internal], dtype=np.float64)
    sess_maker_tot = np.array([float(r["_makerTotalBps"]) for r in rows_internal], dtype=np.float64)
    tot_sig_w = sum(float(r["_takerWeight"]) for r in rows_internal)
    tot_mk_w = sum(float(r["_makerWeight"]) for r in rows_internal)
    tot_mk_fills = sum(int(r["filledMakerCount"]) for r in rows_internal)

    mean_ic = float(np.mean(rank_ics)) if k else 0.0
    std_ic = float(np.std(rank_ics, ddof=1)) if k > 1 else 0.0
    icir = (mean_ic / std_ic) if std_ic > 1e-8 else 0.0
    t_stat = (mean_ic / (std_ic / math.sqrt(k))) if (k > 1 and std_ic > 1e-8) else 0.0

    weighted_taker_after = (float(np.sum(sess_taker_tot)) / tot_sig_w) if tot_sig_w > 0 else 0.0
    weighted_maker_after = (float(np.sum(sess_maker_tot)) / tot_mk_w) if tot_mk_w > 0 else 0.0

    cum_taker = np.cumsum(sess_taker_tot)
    cum_maker = np.cumsum(sess_maker_tot)
    max_dd_taker = _max_drawdown_from_cum(cum_taker)
    max_dd_maker = _max_drawdown_from_cum(cum_maker)

    def _session_sharpe(arr: np.ndarray) -> float:
        if len(arr) < 2:
            return 0.0
        sd = float(np.std(arr, ddof=1))
        if sd <= 1e-8:
            return 0.0
        ann = math.sqrt(240.0) if len(dates_seen) > 1 else 1.0
        return (float(np.mean(arr)) / sd) * ann

    win_sess_pct = (
        float(np.mean(sess_maker_tot > 0)) * 100.0
        if k > 0
        else 0.0
    )

    same_day_only = k > 1 and len(dates_seen) == 1
    scope = "cross_symbol_same_day" if same_day_only else ("multi_day" if len(dates_seen) > 1 else "multi_session")
    scope_warning = (
        f"注意：当前 {k} 个会话全部来自同一交易日 ({next(iter(dates_seen))})，时序 ICIR/T-Stat 仅反映同日跨股一致性，请同时查看真实截面 RankIC 并扩展多日 OOS。"
        if same_day_only
        else ""
    )

    # Cross-sectional IC (strictly separated from Time-Series IC!)
    cross_sectional = _compute_cross_sectional_ic(cs_slices)

    # Chronological IS / OOS Split
    is_oos: dict[str, Any] = {"available": False}
    if k >= 2:
        if oos_split_date:
            is_rows = [r for r in rows_internal if (r.get("datasetDate") or "") < oos_split_date]
            oos_rows = [r for r in rows_internal if (r.get("datasetDate") or "") >= oos_split_date]
            split_desc = f"按日期切分 (< {oos_split_date} vs >= {oos_split_date})"
        else:
            r_oos = 0.3 if oos_split_ratio is None else max(0.1, min(0.6, float(oos_split_ratio)))
            n_oos = max(1, int(round(k * r_oos)))
            n_is = max(1, k - n_oos)
            is_rows = rows_internal[:n_is]
            oos_rows = rows_internal[n_is:]
            split_desc = f"按时间序切分 IS {n_is} 场 / OOS {len(oos_rows)} 场"
        if is_rows and oos_rows:
            is_sum = _summarize_subset(is_rows)
            oos_sum = _summarize_subset(oos_rows)
            is_oos = {
                "available": True,
                "splitRule": split_desc,
                "is": is_sum,
                "oos": oos_sum,
                "icRetentionPct": round((oos_sum["meanRankIc"] / is_sum["meanRankIc"]) * 100.0, 1)
                if abs(is_sum["meanRankIc"]) > 1e-4
                else 0.0,
            }

    all_hits.sort(key=lambda x: -x["execBps"])
    all_misses.sort(key=lambda x: x["execBps"])

    # Strip internal underscore helper keys before serialization
    clean_sessions = [
        {kk: vv for kk, vv in r.items() if not kk.startswith("_")}
        for r in rows_internal
    ]

    return {
        "name": name,
        "source": source,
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
            "meanMidBps": round(float(np.mean(mid_bps)), 2) if k else 0.0,
            "meanTakerExecBps": round(float(np.mean(taker_bps)), 2) if k else 0.0,
            "meanMakerNetBps": round(float(np.mean(maker_bps)), 2) if k else 0.0,
            "weightedTakerAfterFeeBps": round(weighted_taker_after, 2),
            "weightedMakerAfterFeeBps": round(weighted_maker_after, 2),
            "totalNonOverlapSignals": int(round(tot_sig_w)),
            "totalMakerFills": tot_mk_fills,
            "totalMakerFilledWeight": round(tot_mk_w, 3),
            "sessionSharpeTaker": round(_session_sharpe(sess_taker_tot), 2),
            "sessionSharpeMaker": round(_session_sharpe(sess_maker_tot), 2),
            "maxDrawdownTakerBps": round(max_dd_taker, 1),
            "maxDrawdownMakerBps": round(max_dd_maker, 1),
            "winSessionRatePct": round(win_sess_pct, 1),
            "cumTakerCurve": [round(float(x), 1) for x in cum_taker],
            "cumMakerCurve": [round(float(x), 1) for x in cum_maker],
        },
        "crossSectional": cross_sectional,
        "isOosSplit": is_oos,
        "sessions": clean_sessions,
        "globalCases": {
            "worstMisses": all_misses[:12],
            "bestHits": all_hits[:12],
        },
    }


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
    fee_bps: float | None = None,
    maker_fee_bps: float | None = None,
    taker_fee_bps: float | None = None,
    stamp_duty_bps: float | None = None,
    max_wait_ms: int = 10_000,
    cancel_latency_ms: int = 20,
    chase_on_timeout: bool = False,
    exit_mode: str = "taker_sweep",
    exit_max_wait_ms: int = 5_000,
    warmup_exclude_s: int = 0,
    sim_qty: int | None = None,
    oos_split_ratio: float | None = None,
    oos_split_date: str | None = None,
) -> dict[str, Any]:
    """Run a single causal formula across multiple active sessions with full exec config, CS-IC & IS/OOS."""
    if not session_ids:
        raise ValueError("请至少选择一个会话进行批量评估")

    results: list[dict[str, Any]] = []
    for sid in session_ids:
        sess = store.get(sid)
        results.append(
            evaluate_single_session_for_batch(
                sid=sid,
                label=sess.label,
                tape=sess.tape,
                code=code,
                grid=grid,
                threshold=threshold,
                signal_mode=signal_mode,
                direction=direction,
                focus_horizon=focus_horizon,
                latency_ms=latency_ms,
                fee_bps=fee_bps,
                maker_fee_bps=maker_fee_bps,
                taker_fee_bps=taker_fee_bps,
                stamp_duty_bps=stamp_duty_bps,
                max_wait_ms=max_wait_ms,
                cancel_latency_ms=cancel_latency_ms,
                chase_on_timeout=chase_on_timeout,
                exit_mode=exit_mode,
                exit_max_wait_ms=exit_max_wait_ms,
                warmup_exclude_s=warmup_exclude_s,
                sim_qty=sim_qty,
            )
        )

    return aggregate_batch_results(
        results,
        name=name,
        grid=grid,
        focus_horizon=focus_horizon,
        latency_ms=latency_ms,
        oos_split_ratio=oos_split_ratio,
        oos_split_date=oos_split_date,
        source="active_sessions",
    )
