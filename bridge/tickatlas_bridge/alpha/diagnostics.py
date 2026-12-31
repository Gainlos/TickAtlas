"""QR Alpha factor diagnostic suite (v0.8):
- Multi-grid support (1s, 100ms, 500ms, event_bar, volume_bar) with zero silent striding
- Lunch-break boundary isolation (never mixes 90-min lunch jump returns into forward horizons)
- Non-overlapping event-triggered signal metrics + Newey-West HAC autocorrelation-adjusted t-stat
- Real L3 FIFO Queue Maker v2 Simulation (separate Maker/Taker fees, partial fills, sweep exit)
- Causal Expanding-Window OLS Factor A/B Orthogonalization on highest common grid
- Multi-window proportional scaling & after-fee 5×5 Parameter Sensitivity Heatmap
"""

from __future__ import annotations

import math
import re
from typing import Any

import numpy as np

from ..engine.clock import SECOND, format_session_us, get_calendar
from ..engine.orderbook import MarketTape
from .grids import build_feature_grid
from .maker_sim import simulate_maker_fills
from .portfolio_sim import simulate_execution_alpha, simulate_portfolio
from .runtime import evaluate_alpha_formula

DEFAULT_HORIZONS = (1, 5, 10, 30, 60, 300)
LATENCY_GRID_MS = (0, 20, 100, 500, 1000, 3000)


def _rankdata(x: np.ndarray) -> np.ndarray:
    """Fast O(N log N) vectorized average-tie rank (runs 150k points in ~8ms without striding)."""
    n = len(x)
    if n == 0:
        return np.empty(0, dtype=np.float64)
    order = np.argsort(x, kind="mergesort")
    sorted_x = x[order]
    # Identify run boundaries of tied values
    is_new = np.empty(n, dtype=bool)
    is_new[0] = True
    is_new[1:] = sorted_x[1:] != sorted_x[:-1]
    starts = np.nonzero(is_new)[0]
    ends = np.empty_like(starts)
    ends[:-1] = starts[1:]
    ends[-1] = n
    # Average 1-based rank for each run: 0.5 * (start + end - 1) + 1.0
    run_avg = 0.5 * (starts + ends - 1) + 1.0
    run_ids = np.cumsum(is_new) - 1
    ranks = np.empty(n, dtype=np.float64)
    ranks[order] = run_avg[run_ids]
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


def _newey_west_tstat(series: np.ndarray, max_lag: int) -> tuple[float, float]:
    """Newey-West HAC t-statistic (Bartlett kernel) and effective sample size for overlapping series."""
    n = len(series)
    if n < 5:
        return 0.0, float(n)
    mu = float(np.mean(series))
    e = series - mu
    gamma0 = float(np.dot(e, e)) / n
    if gamma0 <= 1e-15:
        return 0.0, float(n)
    lag_lim = min(max(1, int(max_lag)), max(1, n // 4))
    lrv = gamma0
    for k in range(1, lag_lim + 1):
        w = 1.0 - (k / (lag_lim + 1.0))
        gk = float(np.dot(e[k:], e[:-k])) / n
        lrv += 2.0 * w * gk
    lrv = max(gamma0 * 0.25, lrv)
    se = math.sqrt(lrv / n)
    t_stat = mu / se if se > 1e-12 else 0.0
    ess = max(1.0, n * (gamma0 / lrv))
    return t_stat, ess


def _lookup_quotes_at(tape: MarketTape, target_us: np.ndarray) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    px_scale = float(max(1, get_calendar(tape.calendar).price_scale))
    idxs = np.searchsorted(tape.ts_us, target_us, side="right") - 1
    valid = (idxs >= 0) & (idxs < tape.n)
    safe_idx = np.clip(idxs, 0, max(0, tape.n - 1))
    b1 = np.where(valid, tape.best_bid_tick[safe_idx] / px_scale, np.nan)
    a1 = np.where(valid, tape.best_ask_tick[safe_idx] / px_scale, np.nan)
    valid_book = valid & (b1 > 0) & (a1 > 0) & (a1 > b1)
    mid = np.where(valid_book, (b1 + a1) * 0.5, np.nan)
    return b1, a1, mid


def _normal_two_sided_p(t_val: float) -> float:
    return float(math.erfc(abs(float(t_val)) / math.sqrt(2.0)))


def _bonferroni_z_threshold(trials: int, alpha: float = 0.05) -> float:
    """Two-sided normal quantile z_{1 - alpha/(2*M)} via bisection on erfc."""
    target_p = max(1e-12, min(0.5, float(alpha) / max(1, int(trials))))
    lo, hi = 0.0, 8.0
    for _ in range(48):
        mid = 0.5 * (lo + hi)
        if _normal_two_sided_p(mid) > target_p:
            lo = mid
        else:
            hi = mid
    return round(0.5 * (lo + hi), 2)


def _compute_horizon_metrics(
    tape: MarketTape,
    bar_ts: np.ndarray,
    cont_mask: np.ndarray,
    values: np.ndarray,
    signals: np.ndarray,
    horizon_s: int,
    latency_ms: int,
    direction: int,
    bar_sec_approx: float = 1.0,
    warmup_exclude_s: int = 0,
    benchmark_tape: MarketTape | None = None,
) -> dict[str, Any]:
    cal = get_calendar(tape.calendar)
    lunch_u = cal.lunch_fold_s * SECOND

    eff_cont = cont_mask
    if warmup_exclude_s > 0:
        eff_cont = cont_mask & (bar_ts >= (cal.continuous_start_s + int(warmup_exclude_s)) * SECOND)

    entry_us = bar_ts + int(latency_ms) * 1000
    exit_us = entry_us + int(horizon_s) * SECOND

    last_cont_ts = int(bar_ts[cont_mask][-1]) if np.any(cont_mask) else 0
    # Strictly isolate morning vs afternoon continuous segments across A-share lunch break!
    if lunch_u > 0:
        crosses_lunch = (bar_ts <= lunch_u) & (exit_us >= lunch_u)
    else:
        crosses_lunch = np.zeros(len(bar_ts), dtype=bool)

    valid_window = eff_cont & (exit_us <= last_cont_ts) & (~crosses_lunch)
    b1_in, a1_in, mid_in = _lookup_quotes_at(tape, entry_us)
    b1_out, a1_out, mid_out = _lookup_quotes_at(tape, exit_us)

    ok = (
        valid_window
        & np.isfinite(values)
        & np.isfinite(mid_in)
        & np.isfinite(mid_out)
        & (mid_in > 0)
        & (b1_in > 0)
        & (a1_in > 0)
        & (b1_out > 0)
        & (a1_out > 0)
    )
    if not np.any(ok):
        return {
            "horizonSec": horizon_s,
            "latencyMs": latency_ms,
            "samples": 0,
            "effectiveSamples": 0,
            "ic": 0.0,
            "rankIc": 0.0,
            "excessRankIc": None,
            "icTStat": 0.0,
            "signalCount": 0,
            "nonOverlapSignals": 0,
            "meanMidBps": 0.0,
            "meanExecBps": 0.0,
            "nonOverlapMidBps": 0.0,
            "nonOverlapExecBps": 0.0,
            "nonOverlapExecTStat": 0.0,
            "execTStat": 0.0,
            "hitRate": 0.0,
            "execHitRate": 0.0,
            "avgSpreadBps": 0.0,
            "_raw": None,
        }

    dir_mult = 1.0 if direction >= 0 else -1.0
    mid_ret_bps = ((mid_out - mid_in) / mid_in) * 10_000.0
    exec_long_bps = ((b1_out - a1_in) / mid_in) * 10_000.0
    exec_short_bps = ((b1_in - a1_out) / mid_in) * 10_000.0
    spread_bps = ((a1_in - b1_in) / mid_in) * 10_000.0

    # Exact full-sample Pearson & Spearman IC (no silent striding!)
    ok_idx = np.nonzero(ok)[0]
    v_ok = values[ok_idx] * dir_mult
    r_ok = mid_ret_bps[ok_idx]
    ic = _pearson(v_ok, r_ok)
    rank_ic = _spearman(v_ok, r_ok)

    # Optional Benchmark Neutralization (excess return & causal beta-adjusted residual)
    excess_rank_ic: float | None = None
    bench_info: dict[str, Any] | None = None
    if benchmark_tape is not None and benchmark_tape.n > 0:
        _, _, bm_in = _lookup_quotes_at(benchmark_tape, entry_us[ok_idx])
        _, _, bm_out = _lookup_quotes_at(benchmark_tape, exit_us[ok_idx])
        bm_ok = np.isfinite(bm_in) & np.isfinite(bm_out) & (bm_in > 0)
        if int(np.count_nonzero(bm_ok)) >= 25:
            bm_ret = ((bm_out[bm_ok] - bm_in[bm_ok]) / bm_in[bm_ok]) * 10_000.0
            st_ret = r_ok[bm_ok]
            fv_bm = v_ok[bm_ok]
            ex_ret = st_ret - bm_ret
            excess_rank_ic = round(_spearman(fv_bm, ex_ret), 4)
            # Causal expanding-window beta neutralization
            idx_e = np.arange(1, len(bm_ret) + 1, dtype=np.float64)
            mb = np.cumsum(bm_ret) / idx_e
            ms = np.cumsum(st_ret) / idx_e
            vb = np.maximum(0.0, np.cumsum(bm_ret * bm_ret) / idx_e - mb * mb)
            cbs = np.cumsum(bm_ret * st_ret) / idx_e - mb * ms
            beta_exp = np.where(vb > 1e-8, cbs / np.maximum(vb, 1e-8), 1.0)
            beta_lag = np.roll(beta_exp, 1)
            beta_lag[0] = 1.0
            beta_adj_ret = st_ret - np.clip(beta_lag, -3.0, 3.0) * bm_ret
            warm_n = min(30, max(5, len(bm_ret) // 10))
            beta_adj_ric = _spearman(fv_bm[warm_n:], beta_adj_ret[warm_n:]) if len(bm_ret) > warm_n + 10 else excess_rank_ic
            bench_info = {
                "symbol": benchmark_tape.symbol,
                "samples": int(np.count_nonzero(bm_ok)),
                "rawRankIc": round(_spearman(fv_bm, st_ret), 4),
                "excessRankIc": excess_rank_ic,
                "betaAdjRankIc": round(float(beta_adj_ric), 4),
                "beta": round(float(beta_exp[-1]), 3),
            }

    # Exact timestamp-based overlap lag (accurate even on variable-density event_bar / volume_bar!)
    ok_ts = bar_ts[ok_idx]
    horizon_us = int(horizon_s) * SECOND
    if len(ok_ts) >= 2:
        ov_counts = np.searchsorted(ok_ts, ok_ts + horizon_us, side="right") - np.arange(len(ok_ts)) - 1
        overlap_lags = max(1, int(np.quantile(ov_counts, 0.75)))
    else:
        overlap_lags = max(1, int(math.ceil(horizon_s / max(0.05, bar_sec_approx))))

    rv = _rankdata(v_ok)
    rr = _rankdata(r_ok)
    rv_z = (rv - np.mean(rv)) / (float(np.std(rv)) + 1e-12)
    rr_z = (rr - np.mean(rr)) / (float(np.std(rr)) + 1e-12)
    ic_tstat, eff_n = _newey_west_tstat(rv_z * rr_z, max_lag=overlap_lags)

    sig_ok = ok & (signals != 0)
    sig_idxs = np.nonzero(sig_ok)[0]
    sig_cnt = int(len(sig_idxs))
    if sig_cnt > 0:
        s_dir = signals[sig_idxs].astype(np.float64)
        s_mid = mid_ret_bps[sig_idxs] * s_dir
        s_exec = np.where(s_dir > 0, exec_long_bps[sig_idxs], exec_short_bps[sig_idxs])
        mean_mid = float(np.mean(s_mid))
        mean_exec = float(np.mean(s_exec))
        hit_rate = float(np.mean(s_mid > 0))
        exec_hit_rate = float(np.mean(s_exec > 0))
        avg_sp = float(np.mean(spread_bps[sig_idxs]))
        exec_tstat, _ = _newey_west_tstat(s_exec, max_lag=min(overlap_lags, max(1, sig_cnt // 4)))

        # Non-overlapping independent event-triggered signals (cooldown = horizon_s)
        cooldown_us = int(horizon_s) * SECOND
        no_idxs: list[int] = []
        last_t = -10**18
        for k_i, idx in enumerate(sig_idxs):
            t_cur = int(bar_ts[idx])
            if t_cur - last_t >= cooldown_us:
                no_idxs.append(k_i)
                last_t = t_cur
        no_cnt = len(no_idxs)
        no_mid = float(np.mean(s_mid[no_idxs])) if no_cnt > 0 else 0.0
        no_exec = float(np.mean(s_exec[no_idxs])) if no_cnt > 0 else 0.0
        if no_cnt >= 3:
            sd_no = float(np.std(s_exec[no_idxs], ddof=1))
            no_exec_tstat = (no_exec / (sd_no / math.sqrt(no_cnt))) if sd_no > 1e-9 else 0.0
        else:
            no_exec_tstat = 0.0
    else:
        mean_mid = mean_exec = hit_rate = exec_hit_rate = 0.0
        no_cnt = 0
        no_mid = no_exec = exec_tstat = no_exec_tstat = 0.0
        avg_sp = float(np.mean(spread_bps[ok]))

    return {
        "horizonSec": horizon_s,
        "latencyMs": latency_ms,
        "samples": int(len(ok_idx)),
        "effectiveSamples": int(round(eff_n)),
        "ic": round(ic, 4),
        "rankIc": round(rank_ic, 4),
        "excessRankIc": excess_rank_ic,
        "icTStat": round(ic_tstat, 2),
        "signalCount": sig_cnt,
        "nonOverlapSignals": no_cnt,
        "meanMidBps": round(mean_mid, 2),
        "meanExecBps": round(mean_exec, 2),
        "nonOverlapMidBps": round(no_mid, 2),
        "nonOverlapExecBps": round(no_exec, 2),
        "nonOverlapExecTStat": round(no_exec_tstat, 2),
        "execTStat": round(exec_tstat, 2),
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
            "bench_info": bench_info,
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
    calendar: str = "CN_ASHARE",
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
            "timeStr": format_session_us(t, 3 if (t % SECOND) != 0 else 0, calendar=calendar),
            "value": round(float(values[idx]), 4),
            "signal": sig,
            "entryMid": round(float(raw["mid_in"][idx]), 3),
            "exitMid": round(float(raw["mid_out"][idx]), 3),
            "midBps": round(m_bps, 2),
            "execBps": round(e_bps, 2),
            "spreadBps": round(float(raw["spread_bps"][idx]), 2),
        })
    return out


def _compute_regime_breakdown(
    tape: MarketTape,
    bar_ts: np.ndarray,
    values: np.ndarray,
    signals: np.ndarray,
    focus_raw: dict[str, Any] | None,
    direction: int,
) -> list[dict[str, Any]]:
    """Decompose Alpha IC and returns across intraday sessions & return-volatility regimes."""
    if focus_raw is None:
        return []
    ok = focus_raw["ok"]
    sig_ok = focus_raw["sig_ok"]
    mid_ret = focus_raw["mid_ret_bps"]
    exec_long = focus_raw["exec_long_bps"]
    exec_short = focus_raw["exec_short_bps"]

    def _summarize(key: str, label: str, kind: str, mask: np.ndarray) -> dict[str, Any]:
        m_ok = ok & mask
        m_sig = sig_ok & mask
        n_ok = int(np.count_nonzero(m_ok))
        n_sig = int(np.count_nonzero(m_sig))
        dir_sign = 1.0 if direction >= 0 else -1.0
        rk_ic = _spearman(values[m_ok], mid_ret[m_ok] * dir_sign) if n_ok >= 15 else 0.0
        if n_sig > 0:
            s_d = signals[m_sig]
            m_bps = mid_ret[m_sig] * s_d
            e_bps = np.where(s_d > 0, exec_long[m_sig], exec_short[m_sig])
            mean_mid = float(np.mean(m_bps))
            mean_exec = float(np.mean(e_bps))
            hit = float(np.mean(m_bps > 0)) * 100.0
        else:
            mean_mid = mean_exec = hit = 0.0
        return {
            "key": key,
            "label": label,
            "kind": kind,
            "samples": n_ok,
            "signalCount": n_sig,
            "rankIc": round(rk_ic, 4),
            "meanMidBps": round(mean_mid, 2),
            "meanExecBps": round(mean_exec, 2),
            "hitRate": round(hit, 1),
        }

    cal = get_calendar(tape.calendar)
    if cal.is_cme:
        q_s = max(60, cal.trading_end_s // 4)
        time_regimes = []
        for qi in range(4):
            a_u = qi * q_s * SECOND
            b_u = (cal.trading_end_s if qi == 3 else (qi + 1) * q_s) * SECOND
            t0_s = format_session_us(a_u, 0, calendar=cal.id)[:5]
            t1_s = format_session_us(b_u, 0, calendar=cal.id)[:5]
            time_regimes.append((f"cme_q{qi + 1}", f"期货第{qi + 1}段 ({t0_s}–{t1_s} NY)", a_u, b_u))
    elif cal.is_crypto:
        q_s = max(60, cal.trading_end_s // 4)
        time_regimes = []
        for qi in range(4):
            a_u = qi * q_s * SECOND
            b_u = (cal.trading_end_s if qi == 3 else (qi + 1) * q_s) * SECOND
            t0_s = format_session_us(a_u, 0, calendar=cal.id)[:5]
            t1_s = format_session_us(b_u, 0, calendar=cal.id)[:5]
            time_regimes.append((f"crypto_q{qi + 1}", f"切片第{qi + 1}段 ({t0_s}–{t1_s} UTC)", a_u, b_u))
    elif tape.calendar == "US_NASDAQ":
        time_regimes = [
            ("open_60m", "开盘冲锋 (09:30–10:30)", 0, 3600 * SECOND),
            ("am_mid", "上午主力 (10:30–12:30)", 3600 * SECOND, 10800 * SECOND),
            ("pm_mid", "午盘博弈 (12:30–14:30)", 10800 * SECOND, 18000 * SECOND),
            ("close_90m", "尾盘放量 (14:30–16:00)", 18000 * SECOND, 23400 * SECOND),
        ]
    else:
        time_regimes = [
            ("open_30m", "早盘开盘 (09:30–10:00)", 900 * SECOND, 2700 * SECOND),
            ("am_mid", "上午盘中 (10:00–11:30)", 2700 * SECOND, 8100 * SECOND),
            ("pm_mid", "下午盘中 (13:00–14:30)", 8100 * SECOND, 13500 * SECOND),
            ("close_27m", "尾盘冲刺 (14:30–14:57)", 13500 * SECOND, 15120 * SECOND),
        ]
    rows = [
        _summarize(k, lbl, "time", (bar_ts >= a) & (bar_ts < b))
        for k, lbl, a, b in time_regimes
    ]

    # Return volatility (bps) over trailing closed 30s window mapped causally onto bar_ts
    p1 = tape.primitives
    mid_1s = p1.mid
    prev_mid = np.roll(mid_1s, 1)
    prev_mid[0] = mid_1s[0]
    safe_prev = np.where(prev_mid > 0, prev_mid, 1.0)
    ret_abs_bps = np.where((mid_1s > 0) & (prev_mid > 0), np.abs((mid_1s - prev_mid) / safe_prev) * 10_000.0, 0.0)
    if cal.lunch_fold_s > 0 and cal.lunch_fold_s < len(ret_abs_bps):
        ret_abs_bps[cal.lunch_fold_s] = 0.0
    cs = np.concatenate(([0.0], np.cumsum(ret_abs_bps)))
    idx_1s = np.arange(len(mid_1s))
    vol_30s = cs[idx_1s + 1] - cs[np.maximum(0, idx_1s + 1 - 30)]
    # Strictly closed 1s bar index (p1.ts_us[k] <= bar_ts)
    sec_of_bar = np.clip((bar_ts // SECOND) - 1, 0, len(vol_30s) - 1)
    bar_vol = vol_30s[sec_of_bar]
    if np.count_nonzero(ok) >= 30:
        q70 = float(np.quantile(bar_vol[ok], 0.70))
        hi_r = _summarize("high_vol", "高波环境 (Top 30% · 事后分位归因)", "vol", bar_vol >= q70)
        lo_r = _summarize("low_vol", "低波环境 (Bottom 70% · 事后分位归因)", "vol", bar_vol < q70)
        hi_r["inSampleWarning"] = "按当日事后 70% 波动率分位划分，仅用于归因分析，不可直接用作实盘因果过滤阈值"
        lo_r["inSampleWarning"] = "按当日事后 70% 波动率分位划分，仅用于归因分析，不可直接用作实盘因果过滤阈值"
        rows.append(hi_r)
        rows.append(lo_r)

    return rows


def diagnose_factor(
    tape: MarketTape,
    values: np.ndarray,
    signals: np.ndarray,
    ts_us: np.ndarray | None = None,
    is_continuous: np.ndarray | None = None,
    grid: str = "1s",
    bar_sec_approx: float = 1.0,
    horizons: tuple[int, ...] = DEFAULT_HORIZONS,
    focus_horizon: int = 30,
    latency_ms: int = 0,
    direction: int = 1,
    run_maker_sim: bool = True,
    run_execution_alpha: bool = True,
    run_portfolio_sim: bool = True,
    fee_bps: float | None = None,
    stamp_duty_bps: float | None = None,
    maker_fee_bps: float | None = None,
    taker_fee_bps: float | None = None,
    max_wait_ms: int = 10_000,
    cancel_latency_ms: int = 20,
    chase_on_timeout: bool = False,
    exit_mode: str = "taker_sweep",
    exit_max_wait_ms: int = 5_000,
    warmup_exclude_s: int = 0,
    benchmark_tape: MarketTape | None = None,
    sim_qty: int | None = None,
) -> dict[str, Any]:
    """Run complete QR diagnostics: HAC & Non-Overlap t-stat, Benchmark Neutralization, Maker v2, Execution Alpha & Portfolio Sim."""
    cal = get_calendar(tape.calendar)
    bar_ts = tape.primitives.ts_us if ts_us is None else ts_us
    cont_mask = tape.primitives.is_continuous if is_continuous is None else is_continuous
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
    taker_rt_cost = round(2.0 * max(0.0, eff_taker_fee) + max(0.0, eff_stamp), 2)

    horizon_rows: list[dict[str, Any]] = []
    focus_raw: dict[str, Any] | None = None
    focus_summary: dict[str, Any] | None = None
    for h in horizons:
        res = _compute_horizon_metrics(
            tape, bar_ts, cont_mask, values, signals, h, latency_ms, direction,
            bar_sec_approx=bar_sec_approx,
            warmup_exclude_s=warmup_exclude_s,
            benchmark_tape=benchmark_tape,
        )
        raw = res.pop("_raw")
        horizon_rows.append(res)
        if h == focus_horizon:
            focus_raw = raw
            focus_summary = res

    if focus_raw is None:
        res = _compute_horizon_metrics(
            tape, bar_ts, cont_mask, values, signals, focus_horizon, latency_ms, direction,
            bar_sec_approx=bar_sec_approx,
            warmup_exclude_s=warmup_exclude_s,
            benchmark_tape=benchmark_tape,
        )
        focus_raw = res.pop("_raw")
        focus_summary = res

    if focus_summary is not None:
        focus_summary["takerAfterFeeBps"] = round(focus_summary["meanExecBps"] - taker_rt_cost, 2)
        focus_summary["nonOverlapTakerAfterFeeBps"] = round(focus_summary["nonOverlapExecBps"] - taker_rt_cost, 2)
        focus_summary["roundTripCostBps"] = taker_rt_cost

    latency_curve: list[dict[str, Any]] = []
    for l_ms in LATENCY_GRID_MS:
        lr = _compute_horizon_metrics(
            tape, bar_ts, cont_mask, values, signals, focus_horizon, l_ms, direction,
            bar_sec_approx=bar_sec_approx,
            warmup_exclude_s=warmup_exclude_s,
        )
        lr.pop("_raw", None)
        latency_curve.append({
            "latencyMs": l_ms,
            "rankIc": lr["rankIc"],
            "meanMidBps": lr["meanMidBps"],
            "meanExecBps": lr["meanExecBps"],
            "hitRate": lr["hitRate"],
        })

    maker = (
        simulate_maker_fills(
            tape,
            bar_ts,
            cont_mask,
            signals,
            horizon_s=focus_horizon,
            latency_ms=latency_ms,
            sim_qty=sim_qty,
            max_wait_ms=max_wait_ms,
            cancel_latency_ms=cancel_latency_ms,
            chase_on_timeout=chase_on_timeout,
            exit_mode=exit_mode,
            exit_max_wait_ms=exit_max_wait_ms,
            warmup_exclude_s=warmup_exclude_s,
            fee_bps=eff_taker_fee,
            stamp_duty_bps=eff_stamp,
            maker_fee_bps=eff_maker_fee,
            taker_fee_bps=eff_taker_fee,
        )
        if run_maker_sim
        else {"available": False}
    )
    if maker.get("available") and focus_summary:
        maker["takerExecBps"] = focus_summary["meanExecBps"]
        maker["takerAfterFeeBps"] = focus_summary["takerAfterFeeBps"]
        maker["makerAdvantageBps"] = round(maker["makerNetBps"] - focus_summary["meanExecBps"], 2)
        maker["makerAdvantageAfterFeeBps"] = round(maker["makerAfterFeeBps"] - focus_summary["takerAfterFeeBps"], 2)

    execution_alpha = (
        simulate_execution_alpha(
            tape,
            bar_ts,
            cont_mask,
            values,
            signals,
            direction=direction,
            latency_ms=latency_ms,
            maker_fee_bps=eff_maker_fee,
            taker_fee_bps=eff_taker_fee,
            warmup_exclude_s=warmup_exclude_s,
        )
        if run_execution_alpha
        else {"available": False}
    )

    portfolio = (
        simulate_portfolio(
            tape,
            bar_ts,
            cont_mask,
            signals,
            horizon_s=focus_horizon,
            latency_ms=latency_ms,
            maker_fee_bps=eff_maker_fee,
            taker_fee_bps=eff_taker_fee,
            stamp_duty_bps=eff_stamp,
            warmup_exclude_s=warmup_exclude_s,
        )
        if run_portfolio_sim
        else {"available": False}
    )

    regime_breakdown = _compute_regime_breakdown(tape, bar_ts, values, signals, focus_raw, direction)
    benchmark_summary = focus_raw.get("bench_info") if focus_raw is not None else None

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

        sig_idxs = np.nonzero(focus_raw["sig_ok"])[0]
        if len(sig_idxs) > 0:
            s_dir = signals[sig_idxs]
            exec_scores = np.where(s_dir > 0, focus_raw["exec_long_bps"][sig_idxs], focus_raw["exec_short_bps"][sig_idxs])
            best_hits = _dedup_cases(sig_idxs, exec_scores, True, bar_ts, values, signals, focus_raw, limit=8, calendar=tape.calendar)
            worst_misses = _dedup_cases(sig_idxs, exec_scores, False, bar_ts, values, signals, focus_raw, limit=8, calendar=tape.calendar)
        if len(ok_idxs) > 0:
            abs_scores = np.abs(values[ok_idxs])
            extremes = _dedup_cases(ok_idxs, abs_scores, True, bar_ts, values, signals, focus_raw, limit=8, calendar=tape.calendar)

    cont_vals = values[cont_mask]
    finite_vals = cont_vals[np.isfinite(cont_vals)]
    n_cont = int(np.count_nonzero(cont_mask))
    if len(finite_vals) >= 10:
        ac1 = _pearson(finite_vals[:-1], finite_vals[1:])
        hl_bars = (-math.log(2.0) / math.log(ac1)) if (0.0 < ac1 < 0.9999) else (999.0 if ac1 >= 0.9999 else 0.0)
        half_life_sec = hl_bars * bar_sec_approx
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
            "halfLifeSec": round(half_life_sec, 1),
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
        "grid": grid,
        "focusHorizonSec": focus_horizon,
        "latencyMs": latency_ms,
        "direction": direction,
        "warmupExcludeS": warmup_exclude_s,
        "focusSummary": focus_summary,
        "benchmark": benchmark_summary,
        "horizons": horizon_rows,
        "latencyCurve": latency_curve,
        "maker": maker,
        "executionAlpha": execution_alpha,
        "portfolio": portfolio,
        "regimes": regime_breakdown,
        "quantiles": quantiles,
        "distribution": dist,
        "cases": {
            "bestHits": best_hits,
            "worstMisses": worst_misses,
            "extremes": extremes,
        },
    }


def _causal_expanding_orth(x: np.ndarray, y: np.ndarray, min_warmup: int = 30) -> tuple[np.ndarray, np.ndarray]:
    """Strictly causal expanding-window OLS residual of y against x + causal standardized z-scores.

    At every index t, uses ONLY samples [0..t] (no full-day in-sample beta/mean/std leakage).
    """
    n = len(x)
    idx = np.arange(1, n + 1, dtype=np.float64)
    sx = np.cumsum(x)
    sy = np.cumsum(y)
    sxx = np.cumsum(x * x)
    syy = np.cumsum(y * y)
    sxy = np.cumsum(x * y)

    mx = sx / idx
    my = sy / idx
    vx = np.maximum(0.0, sxx / idx - mx * mx)
    vy = np.maximum(0.0, syy / idx - my * my)
    cxy = sxy / idx - mx * my

    beta = np.where(vx > 1e-12, cxy / np.maximum(vx, 1e-12), 0.0)
    # Use lagged statistics (up to t-1) for strictly out-of-sample orthogonalization at t
    mx_l = np.roll(mx, 1); mx_l[0] = 0.0
    my_l = np.roll(my, 1); my_l[0] = 0.0
    beta_l = np.roll(beta, 1); beta_l[0] = 0.0
    vx_l = np.roll(vx, 1); vx_l[0] = 1.0
    vy_l = np.roll(vy, 1); vy_l[0] = 1.0

    y_orth = (y - my_l) - beta_l * (x - mx_l)
    xz = (x - mx_l) / (np.sqrt(vx_l) + 1e-12)
    yz = (y - my_l) / (np.sqrt(vy_l) + 1e-12)
    combo = 0.5 * (xz + yz)

    valid = np.arange(n) >= min(min_warmup, max(5, n // 10))
    return np.where(valid, y_orth, np.nan), np.where(valid, combo, np.nan)


def compare_factors_ab(
    tape: MarketTape,
    rec_a: Any,
    rec_b: Any,
    focus_horizon: int = 30,
    latency_ms: int = 0,
) -> dict[str, Any]:
    """Compare two factors A vs B on their highest common grid using strictly causal expanding OLS orthogonalization."""
    cal = get_calendar(tape.calendar)
    lunch_u = cal.lunch_fold_s * SECOND

    # Preserve sub-second fidelity when both factors share the same high-frequency grid!
    if rec_a.grid == rec_b.grid and len(rec_a.ts_us) == len(rec_b.ts_us) and np.array_equal(rec_a.ts_us, rec_b.ts_us):
        bar_ts = rec_a.ts_us
        cont = rec_a.is_continuous
        va = rec_a.values * (1.0 if rec_a.direction >= 0 else -1.0)
        vb = rec_b.values * (1.0 if rec_b.direction >= 0 else -1.0)
        compare_grid = rec_a.grid
    else:
        # Pick the finer grid between A and B so sub-second alpha isn't crushed to 1s
        if len(rec_a.ts_us) >= len(rec_b.ts_us):
            bar_ts, cont, compare_grid = rec_a.ts_us, rec_a.is_continuous, rec_a.grid
        else:
            bar_ts, cont, compare_grid = rec_b.ts_us, rec_b.is_continuous, rec_b.grid

        def align_causal(rec: Any) -> np.ndarray:
            idx = np.searchsorted(rec.ts_us, bar_ts, side="right") - 1
            ok_i = idx >= 0
            out = np.full(len(bar_ts), np.nan, dtype=np.float64)
            out[ok_i] = rec.values[np.clip(idx[ok_i], 0, len(rec.values) - 1)]
            return out * (1.0 if rec.direction >= 0 else -1.0)

        va = align_causal(rec_a)
        vb = align_causal(rec_b)

    entry_us = bar_ts + latency_ms * 1000
    exit_us = entry_us + focus_horizon * SECOND
    last_cont_ts = int(bar_ts[cont][-1]) if np.any(cont) else 0
    crosses_lunch = (bar_ts <= lunch_u) & (exit_us >= lunch_u) if lunch_u > 0 else np.zeros(len(bar_ts), dtype=bool)
    _, _, mid_in = _lookup_quotes_at(tape, entry_us)
    _, _, mid_out = _lookup_quotes_at(tape, exit_us)
    ok = (
        cont
        & (exit_us <= last_cont_ts)
        & (~crosses_lunch)
        & np.isfinite(va)
        & np.isfinite(vb)
        & np.isfinite(mid_in)
        & np.isfinite(mid_out)
        & (mid_in > 0)
    )

    if int(np.count_nonzero(ok)) < 40:
        return {"error": "有效重叠样本不足，无法对比"}

    a = va[ok]
    b = vb[ok]
    ret = ((mid_out[ok] - mid_in[ok]) / mid_in[ok]) * 10_000.0

    p_corr = _pearson(a, b)
    s_corr = _spearman(a, b)

    # Strictly causal expanding-window orthogonalization (eliminates in-sample OLS beta lookahead)
    b_orth_raw, combo_raw = _causal_expanding_orth(a, b)
    a_orth_raw, _ = _causal_expanding_orth(b, a)
    m_v = np.isfinite(b_orth_raw) & np.isfinite(a_orth_raw) & np.isfinite(combo_raw)
    a_m, b_m, ret_m = a[m_v], b[m_v], ret[m_v]

    return {
        "focusHorizonSec": focus_horizon,
        "latencyMs": latency_ms,
        "compareGrid": compare_grid,
        "orthMethod": "causal_expanding_ols",
        "samples": int(len(a_m)),
        "pearsonCorr": round(p_corr, 4),
        "spearmanCorr": round(s_corr, 4),
        "factorA": {
            "id": rec_a.id,
            "name": rec_a.name,
            "grid": rec_a.grid,
            "rankIc": round(_spearman(a_m, ret_m), 4),
            "orthRankIc": round(_spearman(a_orth_raw[m_v], ret_m), 4),
            "summary": rec_a.diagnostics.get("focusSummary"),
            "maker": rec_a.diagnostics.get("maker"),
        },
        "factorB": {
            "id": rec_b.id,
            "name": rec_b.name,
            "grid": rec_b.grid,
            "rankIc": round(_spearman(b_m, ret_m), 4),
            "orthRankIc": round(_spearman(b_orth_raw[m_v], ret_m), 4),
            "summary": rec_b.diagnostics.get("focusSummary"),
            "maker": rec_b.diagnostics.get("maker"),
        },
        "comboRankIc": round(_spearman(combo_raw[m_v], ret_m), 4),
    }


# Match ALL rolling window calls including 3-arg zscore(x, win, eps)
_WIN_RE = re.compile(
    r"(ops\.(?:rolling_sum|rolling_mean|rolling_max|rolling_min|rolling_std|ema|zscore)\s*\([^,]+,\s*)(\d+)(\s*(?:,|\)))"
)


def _scale_all_windows(code: str, scale: float) -> str:
    """Proportionally scale every rolling window integer in `code` to keep multi-window formulas coherent."""
    def _repl(m: re.Match[str]) -> str:
        orig_w = max(2, int(m.group(2)))
        new_w = max(2, int(round(orig_w * scale)))
        return f"{m.group(1)}{new_w}{m.group(3)}"

    return _WIN_RE.sub(_repl, code)


def compute_sensitivity_2d(
    tape: MarketTape,
    code: str,
    grid: str = "1s",
    base_threshold: float = 2.0,
    signal_mode: str = "upper",
    direction: int = 1,
    focus_horizon: int = 30,
    latency_ms: int = 0,
    fee_bps: float | None = None,
    stamp_duty_bps: float | None = None,
    maker_fee_bps: float | None = None,
    taker_fee_bps: float | None = None,
    max_wait_ms: int = 10_000,
    cancel_latency_ms: int = 20,
    chase_on_timeout: bool = False,
    exit_mode: str = "taker_sweep",
    exit_max_wait_ms: int = 5_000,
    warmup_exclude_s: int = 0,
    sim_qty: int | None = None,
) -> dict[str, Any]:
    """5×5 Window × Threshold anti-overfitting sensitivity heatmap with Bonferroni/BH multiple-testing guard."""
    cal = get_calendar(tape.calendar)
    fg = build_feature_grid(tape, grid=grid)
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
    taker_rt_cost = 2.0 * max(0.0, eff_taker_fee) + max(0.0, eff_stamp)

    matches = list(_WIN_RE.finditer(code))
    scale_factors = (0.35, 0.65, 1.0, 1.5, 2.5)
    if matches:
        base_w = max(2, int(matches[0].group(2)))
        w_label = "全公式窗口联动缩放 (bars)" if len(matches) > 1 else "公式窗口 (bars)"
        windows = []
        used_scales: list[float] = []
        for f in scale_factors:
            w = max(2, int(round(base_w * f)))
            while w in windows:
                w += 1
            windows.append(w)
            used_scales.append(w / float(base_w))
        mode = "scale_windows"
    else:
        base_w = 1
        w_label = "平滑 EMA (bars)"
        windows = [1, 3, 5, 10, 20]
        used_scales = [1.0, 3.0, 5.0, 10.0, 20.0]
        mode = "ema_smooth"

    th_base = float(base_threshold) if abs(base_threshold) > 1e-6 else 1.0
    thresholds = [round(th_base * f, 3) for f in (0.5, 0.75, 1.0, 1.25, 1.6)]

    cells: list[list[dict[str, Any]]] = []
    pos_cells = 0
    total_cells = 0
    cur_r = 2 if mode == "scale_windows" else 0
    cur_c = 2
    min_trades = 5
    trial_tstats: list[float] = []
    trial_ic_tstats: list[float] = []

    for r_i, w in enumerate(windows):
        if mode == "scale_windows":
            w_code = code if r_i == cur_r else _scale_all_windows(code, used_scales[r_i])
        elif w > 1:
            w_code = f"{code}\nalpha = ops.ema(alpha, {w})"
        else:
            w_code = code

        res_w = evaluate_alpha_formula(
            fg,
            code=w_code,
            grid=grid,
            threshold=th_base,
            signal_mode=signal_mode,
            direction=direction,
            check_causality=False,
        )
        vals = res_w["values"]
        finite = np.isfinite(vals)
        dir_sign = 1 if direction >= 0 else -1

        row_cells: list[dict[str, Any]] = []
        for c_i, th in enumerate(thresholds):
            sigs = np.zeros(fg.n_bars, dtype=np.int8)
            if signal_mode == "symmetric":
                sigs[finite & (vals >= abs(th))] = dir_sign
                sigs[finite & (vals <= -abs(th))] = -dir_sign
            else:
                sigs[finite & (vals >= th)] = dir_sign

            hm = _compute_horizon_metrics(
                tape, fg.ts_us, fg.is_continuous, vals, sigs, focus_horizon, latency_ms, direction,
                bar_sec_approx=fg.bar_sec_approx,
                warmup_exclude_s=warmup_exclude_s,
            )
            hm.pop("_raw", None)
            mk = simulate_maker_fills(
                tape,
                fg.ts_us,
                fg.is_continuous,
                sigs,
                horizon_s=focus_horizon,
                latency_ms=latency_ms,
                sim_qty=sim_qty,
                max_wait_ms=max_wait_ms,
                cancel_latency_ms=cancel_latency_ms,
                chase_on_timeout=chase_on_timeout,
                exit_mode=exit_mode,
                exit_max_wait_ms=exit_max_wait_ms,
                warmup_exclude_s=warmup_exclude_s,
                fee_bps=eff_taker_fee,
                stamp_duty_bps=eff_stamp,
                maker_fee_bps=eff_maker_fee,
                taker_fee_bps=eff_taker_fee,
                max_signals=None,  # Full-day coverage without early-morning prefix truncation!
            )
            taker_after = round(hm["nonOverlapExecBps"] - taker_rt_cost, 2)
            mk_avail = bool(mk.get("available"))
            mk_fills = int(mk.get("filledCount", 0))
            mk_exec = int(mk.get("executedSignals", 0))
            if mk_avail:
                # Never silently replace 0 Maker fills with Taker returns!
                used_fallback = False
                maker_after = float(mk.get("makerAfterFeeBps", 0.0)) if mk_fills > 0 else 0.0
                expected_after = (
                    float(mk.get("hybridAfterFeeBps", 0.0))
                    if chase_on_timeout
                    else float(mk.get("expectedMakerAfterFeeBps", 0.0))
                )
                maker_gross = float(mk.get("makerNetBps", 0.0)) if mk_fills > 0 else 0.0
                eff_trades = mk_exec if chase_on_timeout else mk_fills
                score_ret = expected_after
            else:
                used_fallback = True
                maker_after = taker_after
                expected_after = taker_after
                maker_gross = hm["nonOverlapExecBps"]
                eff_trades = int(hm["nonOverlapSignals"])
                score_ret = taker_after

            score_val = float(hm["rankIc"])
            total_cells += 1
            trial_tstats.append(float(hm["nonOverlapExecTStat"]))
            trial_ic_tstats.append(float(hm["icTStat"]))

            # Strict after-fee, minimum sample size, and fill-weighted expected return plateau criterion
            if eff_trades >= min_trades and score_ret > 0.0 and score_val >= 0.01:
                pos_cells += 1

            row_cells.append({
                "w": w,
                "th": th,
                "code": w_code,
                "rankIc": round(score_val, 4),
                "icTStat": float(hm["icTStat"]),
                "nonOverlapExecTStat": float(hm["nonOverlapExecTStat"]),
                "meanMidBps": hm["meanMidBps"],
                "takerExecBps": hm["meanExecBps"],
                "takerAfterFeeBps": taker_after,
                "makerNetBps": round(maker_gross, 2),
                "makerAfterFeeBps": round(maker_after, 2),
                "expectedAfterFeeBps": round(expected_after, 2),
                "fillRatePct": float(mk.get("fillRatePct", 0.0)),
                "filledCount": mk_fills,
                "usedFallback": used_fallback,
                "signalCount": hm["signalCount"],
                "nonOverlapSignals": hm["nonOverlapSignals"],
                "isCurrent": (r_i == cur_r and c_i == cur_c),
            })
        cells.append(row_cells)

    # Multiple-testing adjustment (Bonferroni & Benjamini-Hochberg FDR 5% across M=25 grid trials)
    m_trials = max(1, total_cells)
    bonf_t = _bonferroni_z_threshold(m_trials, alpha=0.05)
    # Use IC HAC t-stats (always populated across all 25 grid cells) + exec t-stats
    best_exec_t = max(trial_tstats, default=0.0)
    best_ic_t = max(trial_ic_tstats, default=0.0)
    pvals = sorted(_normal_two_sided_p(t) for t in trial_ic_tstats)
    bh_passed = 0
    for rank_k, pv in enumerate(pvals, start=1):
        if pv <= 0.05 * (rank_k / m_trials):
            bh_passed = rank_k
    bonf_passed = sum(1 for t in trial_ic_tstats if abs(t) >= bonf_t)
    mt_warning = (
        ""
        if bh_passed > 0
        else f"多重检验预警：在 {m_trials} 组参数网格中，没有任何网格通过 Benjamini-Hochberg (FDR 5%) 显著性检验（Bonferroni 阈值 |t| >= {bonf_t}），极可能为样本内噪声"
    )

    # Stability score based on FILL-WEIGHTED expected after-fee return plateau & 4-neighbor consistency
    cur_cell = cells[cur_r][cur_c]
    neighbors = []
    for dr, dc in ((-1, 0), (1, 0), (0, -1), (0, 1)):
        nr, nc = cur_r + dr, cur_c + dc
        if 0 <= nr < len(windows) and 0 <= nc < len(thresholds):
            neighbors.append(cells[nr][nc])
    cur_ret = cur_cell["expectedAfterFeeBps"]
    nbr_avg = float(np.mean([c["expectedAfterFeeBps"] for c in neighbors])) if neighbors else 0.0
    pos_ratio = pos_cells / max(1, total_cells)
    spike_gap = max(0.0, cur_ret - nbr_avg)
    smoothness = max(0.0, 1.0 - spike_gap / max(5.0, abs(cur_ret) + 3.0))
    stability_score = round((0.65 * pos_ratio + 0.35 * smoothness) * 100.0, 1)

    if bh_passed == 0 and bonf_passed == 0:
        verdict = "overfit_spike"
        verdict_label = f"⚠ 未通过 {m_trials} 重检验 (FDR 5%) · 切勿实盘"
    elif stability_score >= 62.0 and spike_gap < 6.0 and cur_ret > 0.0:
        verdict = "robust"
        verdict_label = "费后稳健高原 · 通过多重检验（仍需跨日 OOS 验证）"
    elif spike_gap >= 8.0 or stability_score < 35.0 or cur_ret <= 0.0:
        verdict = "overfit_spike"
        verdict_label = "⚠ 费后期望为负或疑似孤峰 · 切勿直接实盘"
    else:
        verdict = "moderate"
        verdict_label = "中等参数敏感 · 建议扩大多日样本外检验"

    return {
        "grid": grid,
        "focusHorizonSec": focus_horizon,
        "latencyMs": latency_ms,
        "windowLabel": w_label,
        "windowMode": mode,
        "baseWindow": base_w,
        "baseThreshold": th_base,
        "windows": windows,
        "thresholds": thresholds,
        "cells": cells,
        "positiveRatioPct": round(pos_ratio * 100.0, 1),
        "stabilityScore": stability_score,
        "verdict": verdict,
        "verdictLabel": verdict_label,
        "multipleTesting": {
            "trials": m_trials,
            "bonferroniAlpha": round(0.05 / m_trials, 5),
            "bonferroniThresholdT": bonf_t,
            "bestExecTStat": round(best_exec_t, 2),
            "bestIcTStat": round(best_ic_t, 2),
            "bonferroniPassedCount": bonf_passed,
            "bhPassedCount": bh_passed,
            "warning": mt_warning,
        },
    }
