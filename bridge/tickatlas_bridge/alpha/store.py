"""Session & Factor store with Fingerprinted NPZ/Parquet Cache, Multi-Grid Alpha,
MBP Snapshot ingestion, Batch Multi-Day Runner, and DuckDB ASOF JOIN sideloading.
"""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass, field
from pathlib import Path
import time
from typing import Any
import uuid

import duckdb
import numpy as np

from ..adapters.binance import BINANCE_CATALOG, ensure_binance_files, load_binance_tardis_slice
from ..adapters.cme_mbo import CME_CATALOG, ensure_cme_file, load_cme_mbo_slice
from ..adapters.dual_csv import load_dual_table_csv, load_single_mbo_csv
from ..adapters.lobster import LOBSTER_CATALOG, ensure_lobster_files, load_lobster_csv
from ..adapters.mbp_snapshot import load_mbp_snapshot_csv
from ..demo_a_share import generate_a_share_dual_csv
from ..engine.cache import compute_fingerprint, load_tape_cache, save_tape_cache
from ..engine.clock import SECOND, format_session_us, get_calendar, parse_market_time
from ..engine.orderbook import MarketTape, build_market_tape
from .batch import run_batch_alpha
from .diagnostics import compare_factors_ab, compute_sensitivity_2d, diagnose_factor
from .grids import VALID_GRIDS, build_feature_grid
from .panel import list_cached_sessions, run_offline_panel
from .runtime import ALPHA_TEMPLATES, evaluate_alpha_formula, export_factor_module


@dataclass
class FactorRecord:
    id: str
    name: str
    grid: str                  # "1s" | "100ms" | "500ms" | "event_bar" | "volume_bar"
    render: str                # "marker" | "subchart"
    threshold: float
    signal_mode: str           # "upper" | "symmetric"
    direction: int             # +1 | -1
    provenance: str            # "sandbox" | "sidecar_file" | "python_sdk"
    ts_us: np.ndarray          # int64[M]
    is_continuous: np.ndarray  # bool[M]
    bar_sec_approx: float
    values: np.ndarray         # float64[M]
    signals: np.ndarray        # int8[M]
    code: str = ""
    compile_ms: float = 0.0
    causality: dict[str, Any] = field(default_factory=dict)
    diagnostics: dict[str, Any] = field(default_factory=dict)

    def to_meta(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "grid": self.grid,
            "render": self.render,
            "threshold": self.threshold,
            "signalMode": self.signal_mode,
            "direction": self.direction,
            "provenance": self.provenance,
            "code": self.code,
            "compileMs": self.compile_ms,
            "causality": self.causality,
            "triggerCount": int(np.count_nonzero(self.signals[self.is_continuous])) if len(self.signals) else 0,
            "diagnostics": self.diagnostics,
        }


@dataclass
class ResearchSession:
    session_id: str
    label: str
    tape: MarketTape
    load_ms: float
    from_cache: bool = False
    regimes: dict[str, str] = field(default_factory=dict)
    factors: dict[str, FactorRecord] = field(default_factory=dict)
    active_factor_id: str | None = None
    execution_fills: list[dict[str, Any]] = field(default_factory=list)

    def active_factor_payload(self) -> dict[str, Any] | None:
        if not self.active_factor_id or self.active_factor_id not in self.factors:
            return None
        f = self.factors[self.active_factor_id]
        return {
            "id": f.id,
            "name": f.name,
            "grid": f.grid,
            "render": f.render,
            "threshold": f.threshold,
            "ts_us": f.ts_us,
            "values": f.values,
            "signals": f.signals,
        }

    def summary(self) -> dict[str, Any]:
        cal = get_calendar(self.tape.calendar)
        prim = self.tape.primitives
        step = max(1, prim.n_bars // 640)
        dec = cal.price_decimals
        ov_px = [round(float(prim.m4_close[i]), dec) for i in range(0, prim.n_bars, step)]
        ov_vol = [float(np.sum(prim.total_vol[i : i + step])) for i in range(0, prim.n_bars, step)]
        ov_far = [
            float(np.sum(prim.far_cancel_ask[i : i + step] + prim.far_cancel_bid[i : i + step]))
            for i in range(0, prim.n_bars, step)
        ]
        return {
            "sessionId": self.session_id,
            "label": self.label,
            "symbol": self.tape.symbol,
            "exchange": self.tape.exchange,
            "calendar": cal.to_dict(),
            "loadMs": round(self.load_ms, 1),
            "fromCache": self.from_cache,
            "stats": self.tape.stats,
            "capabilities": self.tape.capabilities.to_dict(),
            "audit": self.tape.audit.to_dict(),
            "regimes": self.regimes,
            "overview": {"prices": ov_px, "volumes": ov_vol, "farCancels": ov_far, "stepSec": step},
            "factors": [f.to_meta() for f in self.factors.values()],
            "activeFactorId": self.active_factor_id,
            "fillsCount": len(self.execution_fills),
            "fills": self.execution_fills[:500],
        }


class SessionStore:
    """In-memory LRU store of active research sessions backed by Rust L3 Core + DuckDB + Parquet/NPZ cache."""

    def __init__(self, cache_dir: str | Path | None = None, max_sessions: int = 24):
        self.cache_dir = Path(cache_dir) if cache_dir else Path(__file__).resolve().parents[2] / "cache"
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self.max_sessions = max(4, int(max_sessions))
        self.sessions: OrderedDict[str, ResearchSession] = OrderedDict()
        self._demo_paths: dict[str, tuple[Path, Path, dict[str, str]]] = {}

    def _register_session(self, sess: ResearchSession) -> ResearchSession:
        self.sessions[sess.session_id] = sess
        self.sessions.move_to_end(sess.session_id)
        while len(self.sessions) > self.max_sessions:
            _, evicted = self.sessions.popitem(last=False)
            if evicted.tape.duck is not None:
                try:
                    evicted.tape.duck.close()
                except Exception:
                    pass
        return sess

    def get(self, session_id: str) -> ResearchSession:
        if session_id not in self.sessions:
            raise KeyError(f"会话 '{session_id}' 不存在")
        self.sessions.move_to_end(session_id)
        return self.sessions[session_id]

    def list_sessions(self) -> list[dict[str, Any]]:
        return [
            {
                "sessionId": s.session_id,
                "label": s.label,
                "symbol": s.tape.symbol,
                "exchange": s.tape.exchange,
                "events": s.tape.n,
                "factors": len(s.factors),
                "fromCache": s.from_cache,
            }
            for s in self.sessions.values()
        ]

    def load_lobster(self, symbol: str = "AAPL", use_cache: bool = True) -> ResearchSession:
        """Load genuine NASDAQ TotalView-ITCH L3 data from official LOBSTER sample catalog."""
        msg_p, ob0_p, info = ensure_lobster_files(self.cache_dir, symbol)
        label = f"{info['symbol']} · {info['name']} ({info['date']} NASDAQ L3)"
        sess = self.load_lobster_paths(
            str(msg_p),
            orderbook_csv=str(ob0_p),
            symbol=info["symbol"],
            dataset_date=info["date"],
            label=label,
            use_cache=use_cache,
        )
        # Pre-evaluate 2 default templates with US NASDAQ Maker-Taker fee defaults (-0.20bp rebate / +0.30bp taker)
        for k_tpl in ("ofi_slope", "absorb"):
            tpl = ALPHA_TEMPLATES[k_tpl]
            self.eval_formula(
                sess.session_id,
                factor_id=tpl["id"],
                name=tpl["name"],
                code=tpl["code"],
                grid=tpl["grid"],
                render=tpl["render"],
                threshold=tpl["threshold"],
                signal_mode=tpl["signalMode"],
                direction=tpl["direction"],
                fee_bps=0.3,
                maker_fee_bps=-0.20,
                taker_fee_bps=0.30,
                stamp_duty_bps=0.0,
            )
        return sess

    def load_lobster_paths(
        self,
        message_csv: str,
        orderbook_csv: str | None = None,
        symbol: str | None = None,
        dataset_date: str | None = None,
        label: str | None = None,
        use_cache: bool = True,
    ) -> ResearchSession:
        t0 = time.perf_counter()
        fp_paths = [message_csv] + ([orderbook_csv] if orderbook_csv else [])
        fp = compute_fingerprint(fp_paths, {"adapter": "lobster_l3", "symbol": symbol, "date": dataset_date})
        tape: MarketTape | None = load_tape_cache(self.cache_dir, fp) if use_cache else None
        from_cache = tape is not None
        if tape is None:
            stream = load_lobster_csv(
                message_csv,
                orderbook_csv=orderbook_csv,
                symbol=symbol,
                dataset_date=dataset_date,
            )
            tape = build_market_tape(stream)
            if use_cache:
                try:
                    save_tape_cache(tape, self.cache_dir, fp)
                except Exception:
                    pass
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        sid = uuid.uuid4().hex[:10]
        sess = ResearchSession(
            session_id=sid,
            label=label or f"{tape.symbol} (NASDAQ LOBSTER L3)",
            tape=tape,
            load_ms=elapsed_ms,
            from_cache=from_cache,
            regimes={},
        )
        self._register_session(sess)
        return sess

    def list_lobster_catalog(self) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for sym, info in LOBSTER_CATALOG.items():
            msg_p = self.cache_dir / "lobster" / sym / info["message_file"]
            out.append({
                **info,
                "cached": msg_p.exists() and msg_p.stat().st_size >= 10_000,
            })
        return out

    def list_cme_catalog(self) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for sym, info in CME_CATALOG.items():
            pq_p = self.cache_dir / "cme" / sym / info["filename"]
            out.append({
                **info,
                "cached": pq_p.exists() and pq_p.stat().st_size >= 100_000,
            })
        return out

    def load_cme(
        self,
        symbol: str = "ES",
        start_min: int | None = None,
        end_min: int | None = None,
        use_cache: bool = True,
    ) -> ResearchSession:
        """Load a genuine CME Globex L3 MBO futures slice (ES / GC / NQ) with full order-level FIFO."""
        pq_p, info = ensure_cme_file(self.cache_dir, symbol=symbol)
        s_min = info["default_start_min"] if start_min is None else int(start_min)
        e_min = info["default_end_min"] if end_min is None else int(end_min)
        s_lbl = f"{s_min // 60:02d}:{s_min % 60:02d}–{e_min // 60:02d}:{e_min % 60:02d} NY"
        label = f"{info['front_symbol']} · {info['name']} ({info['date']} {s_lbl} L3)"
        sess = self.load_cme_paths(
            str(pq_p),
            symbol=info["front_symbol"],
            start_min=s_min,
            end_min=e_min,
            dataset_date=info["date"],
            tick_size_cents=info["tick_size_cents"],
            label=label,
            use_cache=use_cache,
        )
        # Pre-evaluate absorption & OFI momentum with CME futures fee model (keep scale-invariant ofi_slope active)
        for k_tpl in ("absorb", "ofi_slope"):
            tpl = ALPHA_TEMPLATES[k_tpl]
            self.eval_formula(
                sess.session_id,
                factor_id=tpl["id"],
                name=tpl["name"],
                code=tpl["code"],
                grid=tpl["grid"],
                render=tpl["render"],
                threshold=tpl["threshold"],
                signal_mode=tpl["signalMode"],
                direction=tpl["direction"],
                fee_bps=0.05,
                stamp_duty_bps=0.0,
                sim_qty=5,
            )
        return sess

    def load_cme_paths(
        self,
        mbo_path: str,
        symbol: str | None = None,
        start_min: int | None = None,
        end_min: int | None = None,
        dataset_date: str | None = None,
        tick_size_cents: int | None = None,
        target_price_scale: int | None = None,
        label: str | None = None,
        use_cache: bool = True,
    ) -> ResearchSession:
        t0 = time.perf_counter()
        fp = compute_fingerprint(
            [mbo_path],
            {
                "adapter": "cme_mbo_l3_v3",
                "symbol": symbol,
                "s_min": start_min,
                "e_min": end_min,
                "date": dataset_date,
                "tick": tick_size_cents,
                "target_price_scale": target_price_scale,
            },
        )
        tape: MarketTape | None = load_tape_cache(self.cache_dir, fp) if use_cache else None
        from_cache = tape is not None
        if tape is None:
            stream = load_cme_mbo_slice(
                mbo_path,
                symbol=symbol,
                start_min=start_min,
                end_min=end_min,
                dataset_date=dataset_date,
                tick_size_cents=tick_size_cents,
                target_price_scale=target_price_scale,
            )
            tape = build_market_tape(stream)
            if use_cache:
                try:
                    save_tape_cache(tape, self.cache_dir, fp)
                except Exception:
                    pass
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        sid = uuid.uuid4().hex[:10]
        sess = ResearchSession(
            session_id=sid,
            label=label or f"{tape.symbol} (CME/Databento MBO L3)",
            tape=tape,
            load_ms=elapsed_ms,
            from_cache=from_cache,
            regimes={},
        )
        self._register_session(sess)
        return sess

    def list_binance_catalog(self) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for sym, info in BINANCE_CATALOG.items():
            bdir = self.cache_dir / "binance" / f"{info['tardis_exchange']}_{sym}_{info['date']}"
            l2_p = bdir / f"{sym}_{info['date']}_incremental_book_L2.csv.gz"
            out.append({
                **info,
                "cached": l2_p.exists() and l2_p.stat().st_size >= 10_000,
            })
        return out

    def load_binance(
        self,
        symbol: str = "BTCUSDT",
        date: str = "2025-01-01",
        start_hour: int = 0,
        end_hour: int = 4,
        market: str = "spot",
        use_cache: bool = True,
    ) -> ResearchSession:
        """Load a raw microsecond UTC slice of genuine Binance L2 + Trades (Tardis free 1st-of-month archive)."""
        l2_p, tr_p, info = ensure_binance_files(self.cache_dir, symbol=symbol, date=date, market=market)
        h0 = max(0, min(23, int(start_hour)))
        h1 = max(h0 + 1, min(24, int(end_hour)))
        mkt_lbl = "Futures" if info["market"] == "futures" else "Spot"
        label = f"{info['symbol']} · Binance {mkt_lbl} ({info['date']} {h0:02d}–{h1:02d} UTC)"
        sess = self.load_binance_paths(
            str(l2_p),
            trades_path=str(tr_p),
            symbol=info["symbol"],
            dataset_date=info["date"],
            start_hour=h0,
            end_hour=h1,
            market=info["market"],
            label=label,
            use_cache=use_cache,
        )
        # Pre-evaluate OFI momentum template with Binance Spot Maker/Taker fee preset (1.0bp maker / 2.5bp taker)
        tpl = ALPHA_TEMPLATES["ofi_slope"]
        self.eval_formula(
            sess.session_id,
            factor_id=tpl["id"],
            name=tpl["name"],
            code=tpl["code"],
            grid=tpl["grid"],
            render=tpl["render"],
            threshold=tpl["threshold"],
            signal_mode=tpl["signalMode"],
            direction=tpl["direction"],
            fee_bps=2.5,
            maker_fee_bps=1.0,
            taker_fee_bps=2.5,
            stamp_duty_bps=0.0,
        )
        return sess

    def load_binance_paths(
        self,
        l2_path: str,
        trades_path: str | None = None,
        symbol: str | None = None,
        dataset_date: str | None = None,
        start_hour: int = 0,
        end_hour: int = 4,
        market: str = "spot",
        target_price_scale: int | None = None,
        label: str | None = None,
        use_cache: bool = True,
    ) -> ResearchSession:
        t0 = time.perf_counter()
        fp_paths = [l2_path] + ([trades_path] if trades_path else [])
        fp = compute_fingerprint(
            fp_paths,
            {
                "adapter": "binance_tardis_l2_v2",
                "symbol": symbol,
                "date": dataset_date,
                "h0": int(start_hour),
                "h1": int(end_hour),
                "market": market,
                "target_price_scale": target_price_scale,
            },
        )
        tape: MarketTape | None = load_tape_cache(self.cache_dir, fp) if use_cache else None
        from_cache = tape is not None
        if tape is None:
            stream = load_binance_tardis_slice(
                l2_path,
                trades_path=trades_path,
                symbol=symbol,
                dataset_date=dataset_date,
                start_hour=start_hour,
                end_hour=end_hour,
                market=market,
                target_price_scale=target_price_scale,
            )
            tape = build_market_tape(stream)
            if use_cache:
                try:
                    save_tape_cache(tape, self.cache_dir, fp)
                except Exception:
                    pass
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        sid = uuid.uuid4().hex[:10]
        sess = ResearchSession(
            session_id=sid,
            label=label or f"{tape.symbol} (Binance {int(start_hour):02d}–{int(end_hour):02d} UTC)",
            tape=tape,
            load_ms=elapsed_ms,
            from_cache=from_cache,
            regimes={},
        )
        self._register_session(sess)
        return sess

    def load_demo(self, exchange: str = "SZSE", density: str = "standard") -> ResearchSession:
        ex = exchange.upper()
        key = f"{ex}_{density}"
        if key not in self._demo_paths:
            demo_dir = self.cache_dir / "demos"
            order_p, trade_p, regimes = generate_a_share_dual_csv(demo_dir, exchange=ex, density=density)
            self._demo_paths[key] = (order_p, trade_p, regimes)
        order_p, trade_p, regimes = self._demo_paths[key]
        label = (
            "澜芯科技 000001.SZ (深交所双表)"
            if ex == "SZSE"
            else "星图精工 688981.SH (上交所双表)"
        )
        sess = self.load_dual_csv(str(order_p), str(trade_p), exchange=ex, label=label, regimes=regimes)
        # Pre-evaluate 2 default templates so QR can immediately test Alpha Lab & A/B Compare!
        for k_tpl in ("ofi_slope", "absorb"):
            tpl = ALPHA_TEMPLATES[k_tpl]
            self.eval_formula(
                sess.session_id,
                factor_id=tpl["id"],
                name=tpl["name"],
                code=tpl["code"],
                grid=tpl["grid"],
                render=tpl["render"],
                threshold=tpl["threshold"],
                signal_mode=tpl["signalMode"],
                direction=tpl["direction"],
            )
        return sess

    def ensure_multiday_batch_sessions(self, days: int = 4) -> list[str]:
        """Ensure genuine NASDAQ LOBSTER L3 cross-stock sessions exist for real Batch ICIR testing."""
        sids: list[str] = []
        existing_by_sym = {
            s.tape.symbol: s.session_id
            for s in self.sessions.values()
            if s.tape.exchange == "NASDAQ"
        }
        syms = ["AAPL", "AMZN", "GOOG", "INTC"][: max(2, min(4, days))]
        for sym in syms:
            if sym in existing_by_sym:
                sids.append(existing_by_sym[sym])
                continue
            msg_p, ob0_p, info = ensure_lobster_files(self.cache_dir, sym)
            lbl = f"[{info['date']}] {sym} · {info['name']} (NASDAQ L3)"
            sess = self.load_lobster_paths(
                str(msg_p),
                orderbook_csv=str(ob0_p),
                symbol=sym,
                dataset_date=info["date"],
                label=lbl,
            )
            sids.append(sess.session_id)
        return sids

    def load_dual_csv(
        self,
        order_csv: str,
        trade_csv: str,
        exchange: str = "auto",
        symbol: str | None = None,
        order_col_map: dict[str, str] | None = None,
        trade_col_map: dict[str, str] | None = None,
        price_scale: str | float = "auto",
        target_price_scale: int | None = None,
        prev_close_yuan: float | None = None,
        dataset_date: str | None = None,
        is_st: bool = False,
        label: str | None = None,
        regimes: dict[str, str] | None = None,
        use_cache: bool = True,
    ) -> ResearchSession:
        t0 = time.perf_counter()
        fp = compute_fingerprint(
            [order_csv, trade_csv],
            {
                "adapter": "dual_csv_v3",
                "exchange": exchange,
                "symbol": symbol,
                "omap": order_col_map,
                "tmap": trade_col_map,
                "scale": price_scale,
                "target_price_scale": target_price_scale,
                "prev_close": prev_close_yuan,
                "date": dataset_date,
                "is_st": is_st,
            },
        )
        tape: MarketTape | None = load_tape_cache(self.cache_dir, fp) if use_cache else None
        from_cache = tape is not None
        if tape is None:
            stream = load_dual_table_csv(
                order_csv,
                trade_csv,
                exchange=exchange,
                symbol=symbol,
                order_col_map=order_col_map,
                trade_col_map=trade_col_map,
                price_scale=price_scale,
                target_price_scale=target_price_scale,
                dataset_date=dataset_date,
            )
            tape = build_market_tape(stream, prev_close_yuan=prev_close_yuan, is_st=is_st)
            if use_cache:
                try:
                    save_tape_cache(tape, self.cache_dir, fp)
                except Exception:
                    pass
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        sid = uuid.uuid4().hex[:10]
        sess = ResearchSession(
            session_id=sid,
            label=label or f"{tape.symbol} ({tape.exchange} 双表)",
            tape=tape,
            load_ms=elapsed_ms,
            from_cache=from_cache,
            regimes=regimes or {},
        )
        self._register_session(sess)
        return sess

    def load_mbp_snapshot(
        self,
        snapshot_csv: str,
        symbol: str | None = None,
        price_scale: str | float = "auto",
        target_price_scale: int | None = None,
        prev_close_yuan: float | None = None,
        dataset_date: str | None = None,
        label: str | None = None,
    ) -> ResearchSession:
        t0 = time.perf_counter()
        stream = load_mbp_snapshot_csv(
            snapshot_csv,
            symbol=symbol,
            price_scale=price_scale,
            target_price_scale=target_price_scale,
            dataset_date=dataset_date,
        )
        tape = build_market_tape(stream, prev_close_yuan=prev_close_yuan)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        sid = uuid.uuid4().hex[:10]
        sess = ResearchSession(
            session_id=sid,
            label=label or f"{tape.symbol} (L2 十档快照)",
            tape=tape,
            load_ms=elapsed_ms,
        )
        self._register_session(sess)
        return sess

    def load_single_mbo(
        self,
        csv_path: str,
        symbol: str | None = None,
        target_price_scale: int | None = None,
        prev_close_yuan: float | None = None,
        dataset_date: str | None = None,
        label: str | None = None,
    ) -> ResearchSession:
        t0 = time.perf_counter()
        stream = load_single_mbo_csv(
            csv_path,
            symbol=symbol,
            target_price_scale=target_price_scale,
            dataset_date=dataset_date,
        )
        tape = build_market_tape(stream, prev_close_yuan=prev_close_yuan)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        sid = uuid.uuid4().hex[:10]
        sess = ResearchSession(
            session_id=sid,
            label=label or f"{tape.symbol} (MBO 单表)",
            tape=tape,
            load_ms=elapsed_ms,
        )
        self._register_session(sess)
        return sess

    def eval_formula(
        self,
        session_id: str,
        code: str,
        name: str = "自定义 Alpha",
        factor_id: str | None = None,
        grid: str = "1s",
        render: str = "subchart",
        threshold: float = 2.0,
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
        benchmark_session_id: str | None = None,
        sim_qty: int | None = None,
    ) -> FactorRecord:
        sess = self.get(session_id)
        bm_tape = self.get(benchmark_session_id).tape if benchmark_session_id else None
        res = evaluate_alpha_formula(
            sess.tape,
            code=code,
            grid=grid,
            threshold=threshold,
            signal_mode=signal_mode,
            direction=direction,
            check_causality=True,
        )
        fid = factor_id or f"alpha_{uuid.uuid4().hex[:6]}"
        diag = diagnose_factor(
            sess.tape,
            res["values"],
            res["signals"],
            ts_us=res["ts_us"],
            is_continuous=res["is_continuous"],
            grid=res["grid"],
            bar_sec_approx=res["bar_sec_approx"],
            focus_horizon=focus_horizon,
            latency_ms=latency_ms,
            direction=direction,
            fee_bps=fee_bps,
            stamp_duty_bps=stamp_duty_bps,
            maker_fee_bps=maker_fee_bps,
            taker_fee_bps=taker_fee_bps,
            max_wait_ms=max_wait_ms,
            cancel_latency_ms=cancel_latency_ms,
            chase_on_timeout=chase_on_timeout,
            exit_mode=exit_mode,
            exit_max_wait_ms=exit_max_wait_ms,
            warmup_exclude_s=warmup_exclude_s,
            benchmark_tape=bm_tape,
            sim_qty=sim_qty,
        )
        rec = FactorRecord(
            id=fid,
            name=name,
            grid=res["grid"],
            render=render if render in ("marker", "subchart") else "subchart",
            threshold=float(threshold),
            signal_mode=signal_mode,
            direction=direction,
            provenance="sandbox",
            ts_us=res["ts_us"],
            is_continuous=res["is_continuous"],
            bar_sec_approx=res["bar_sec_approx"],
            values=res["values"],
            signals=res["signals"],
            code=code,
            compile_ms=res["compileMs"],
            causality=res["causality"],
            diagnostics=diag,
        )
        sess.factors[fid] = rec
        sess.active_factor_id = fid
        return rec

    def register_external_factor(
        self,
        session_id: str,
        name: str,
        timestamps: list[Any] | np.ndarray,
        values: list[float] | np.ndarray,
        signals: list[int] | np.ndarray | None = None,
        factor_id: str | None = None,
        grid: str = "1s",
        render: str = "subchart",
        threshold: float = 2.0,
        signal_mode: str = "symmetric",
        signal_mode_ext: str = "impulse",
        max_staleness_ms: int | None = None,
        direction: int = 1,
        provenance: str = "python_sdk",
        focus_horizon: int = 30,
        latency_ms: int = 0,
        exit_mode: str = "taker_sweep",
        warmup_exclude_s: int = 0,
        benchmark_session_id: str | None = None,
    ) -> FactorRecord:
        """Align external QR timestamps to 1s/100ms/500ms bars via strictly causal, lunch-isolated & staleness-bounded ASOF."""
        sess = self.get(session_id)
        cal = get_calendar(sess.tape.calendar)
        eff_grid = grid if grid in ("1s", "100ms", "500ms") else "1s"
        fg = build_feature_grid(sess.tape, grid=eff_grid)
        bar_ts = fg.ts_us
        cont_mask = fg.is_continuous
        n_bars = fg.n_bars
        lunch_u = cal.lunch_fold_s * SECOND

        ts_list: list[int] = []
        val_list: list[float] = []
        sig_list: list[int] = []
        has_sig = signals is not None

        for i in range(len(timestamps)):
            raw_t = timestamps[i]
            if isinstance(raw_t, (int, np.integer)) and 0 <= int(raw_t) <= cal.day_buffer_end_s * SECOND:
                t_us = int(raw_t)
            else:
                parsed = parse_market_time(raw_t, calendar=cal.id)
                if parsed is None:
                    continue
                t_us = parsed
            ts_list.append(t_us)
            val_list.append(float(values[i]))
            sig_list.append(int(signals[i]) if has_sig else 0)

        if not ts_list:
            raise ValueError(f"外部因子中没有处于当前市场交易时段 ({cal.id}) 的有效时间戳")

        order = np.argsort(np.asarray(ts_list, dtype=np.int64), kind="mergesort")
        ext_ts = np.asarray(ts_list, dtype=np.int64)[order]
        ext_val = np.asarray(val_list, dtype=np.float64)[order]
        ext_sig = np.clip(np.asarray(sig_list, dtype=np.int8)[order], -1, 1)

        # Strictly causal ASOF lookup: latest ext_ts <= bar_ts
        idx = np.searchsorted(ext_ts, bar_ts, side="right") - 1
        valid = idx >= 0
        safe_idx = np.clip(idx, 0, len(ext_ts) - 1)
        matched_ts = ext_ts[safe_idx]

        # Enforce lunch-break boundary isolation (never carry morning external factor into afternoon!)
        if lunch_u > 0:
            valid = valid & (~((matched_ts <= lunch_u) & (bar_ts > lunch_u)))

        # Enforce optional max staleness window (prevents infinite forward-fill across sparse triggers)
        stale_us = int(max_staleness_ms) * 1000 if (max_staleness_ms is not None and int(max_staleness_ms) >= 0) else None
        if stale_us is not None:
            valid = valid & ((bar_ts - matched_ts) <= stale_us)

        aligned_vals = np.where(valid, ext_val[safe_idx], np.nan).astype(np.float64)

        if has_sig:
            if signal_mode_ext == "hold":
                aligned_sigs = np.where(valid, ext_sig[safe_idx], 0).astype(np.int8)
            else:
                # Impulse mode (default): each external signal fires ONLY on the single bar containing/closing after ext_ts
                aligned_sigs = np.zeros(n_bars, dtype=np.int8)
                nz = np.nonzero(ext_sig != 0)[0]
                if len(nz) > 0:
                    bar_idx = np.searchsorted(bar_ts, ext_ts[nz], side="left")
                    in_b = bar_idx < n_bars
                    for src_k, b_k in zip(nz[in_b], bar_idx[in_b]):
                        et = int(ext_ts[src_k])
                        bt = int(bar_ts[b_k])
                        if lunch_u > 0 and et <= lunch_u and bt > lunch_u:
                            continue
                        if stale_us is not None and (bt - et) > stale_us:
                            continue
                        aligned_sigs[int(b_k)] = int(ext_sig[src_k])
        else:
            aligned_sigs = np.zeros(n_bars, dtype=np.int8)
            finite = np.isfinite(aligned_vals)
            dir_s = 1 if direction >= 0 else -1
            if signal_mode == "symmetric":
                aligned_sigs[finite & (aligned_vals >= abs(threshold))] = dir_s
                aligned_sigs[finite & (aligned_vals <= -abs(threshold))] = -dir_s
            else:
                aligned_sigs[finite & (aligned_vals >= threshold)] = dir_s

        bm_tape = self.get(benchmark_session_id).tape if benchmark_session_id else None
        diag = diagnose_factor(
            sess.tape,
            aligned_vals,
            aligned_sigs,
            ts_us=bar_ts,
            is_continuous=cont_mask,
            grid=eff_grid,
            bar_sec_approx=fg.bar_sec_approx,
            focus_horizon=focus_horizon,
            latency_ms=latency_ms,
            direction=direction,
            fee_bps=cal.default_taker_fee_bps,
            maker_fee_bps=cal.default_maker_fee_bps,
            taker_fee_bps=cal.default_taker_fee_bps,
            stamp_duty_bps=cal.default_stamp_duty_bps,
            exit_mode=exit_mode,
            warmup_exclude_s=warmup_exclude_s,
            benchmark_tape=bm_tape,
            sim_qty=cal.default_sim_qty,
        )
        fid = factor_id or f"ext_{uuid.uuid4().hex[:6]}"
        stale_note = f", max_staleness={max_staleness_ms}ms" if stale_us is not None else ""
        rec = FactorRecord(
            id=fid,
            name=name,
            grid=eff_grid,
            render=render if render in ("marker", "subchart") else "subchart",
            threshold=float(threshold),
            signal_mode=signal_mode,
            direction=direction,
            provenance=provenance,
            ts_us=bar_ts,
            is_continuous=cont_mask,
            bar_sec_approx=fg.bar_sec_approx,
            values=aligned_vals,
            signals=aligned_sigs,
            causality={
                "checked": True,
                "passed": True,
                "message": f"外部因子严格因果对齐至 {eff_grid} 网格（午休隔离, signal={signal_mode_ext}{stale_note} · 原始 {len(ts_list)} 点）",
            },
            diagnostics=diag,
        )
        sess.factors[fid] = rec
        sess.active_factor_id = fid
        return rec

    def sideload_factor_file(
        self,
        session_id: str,
        file_path: str,
        time_col: str | None = None,
        value_col: str | None = None,
        signal_col: str | None = None,
        name: str | None = None,
        grid: str = "1s",
        render: str = "subchart",
        threshold: float = 2.0,
        signal_mode: str = "symmetric",
        signal_mode_ext: str = "impulse",
        max_staleness_ms: int | None = None,
        direction: int = 1,
    ) -> FactorRecord:
        p = Path(file_path).expanduser().resolve()
        con = duckdb.connect(":memory:")
        try:
            rel = con.read_parquet(str(p)) if p.suffix.lower() == ".parquet" else con.read_csv(str(p), header=True, sample_size=-1)
            cols = list(rel.columns)
            lower = {c.lower(): c for c in cols}
            t_col = time_col or next((lower[k] for k in ("ts_us", "time", "timestamp", "transacttime", "ticktime", "datetime", "ts") if k in lower), cols[0])
            v_col = value_col or next((lower[k] for k in ("value", "alpha", "factor", "score", "pred", "val") if k in lower), cols[1] if len(cols) > 1 else cols[0])
            s_col = signal_col or next((lower[k] for k in ("signal", "sig", "side", "flag") if k in lower), None)
            data = rel.fetchnumpy()
        finally:
            con.close()

        return self.register_external_factor(
            session_id=session_id,
            name=name or f"{p.stem}:{v_col}",
            timestamps=data[t_col],
            values=data[v_col],
            signals=data[s_col] if s_col else None,
            grid=grid,
            render=render,
            threshold=threshold,
            signal_mode=signal_mode,
            signal_mode_ext=signal_mode_ext,
            max_staleness_ms=max_staleness_ms,
            direction=direction,
            provenance="sidecar_file",
        )

    def compare_factors(
        self,
        session_id: str,
        factor_a: str,
        factor_b: str,
        focus_horizon: int = 30,
        latency_ms: int = 0,
    ) -> dict[str, Any]:
        sess = self.get(session_id)
        if factor_a not in sess.factors or factor_b not in sess.factors:
            raise KeyError("待对比因子不存在")
        return compare_factors_ab(
            sess.tape, sess.factors[factor_a], sess.factors[factor_b], focus_horizon=focus_horizon, latency_ms=latency_ms
        )

    def sensitivity_2d(
        self,
        session_id: str,
        code: str,
        grid: str = "1s",
        threshold: float = 2.0,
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
        sess = self.get(session_id)
        return compute_sensitivity_2d(
            sess.tape,
            code=code,
            grid=grid,
            base_threshold=threshold,
            signal_mode=signal_mode,
            direction=direction,
            focus_horizon=focus_horizon,
            latency_ms=latency_ms,
            fee_bps=fee_bps,
            stamp_duty_bps=stamp_duty_bps,
            maker_fee_bps=maker_fee_bps,
            taker_fee_bps=taker_fee_bps,
            max_wait_ms=max_wait_ms,
            cancel_latency_ms=cancel_latency_ms,
            chase_on_timeout=chase_on_timeout,
            exit_mode=exit_mode,
            exit_max_wait_ms=exit_max_wait_ms,
            warmup_exclude_s=warmup_exclude_s,
            sim_qty=sim_qty,
        )

    def export_factor(self, session_id: str, factor_id: str, fmt: str = "polars") -> dict[str, Any]:
        sess = self.get(session_id)
        if factor_id not in sess.factors:
            raise KeyError("因子不存在")
        rec = sess.factors[factor_id]
        src = export_factor_module(
            rec.name,
            rec.code or "# External factor (pushed/sideloaded)\nalpha = cols.ofi_1",
            rec.grid,
            rec.threshold,
            rec.signal_mode,
            rec.direction,
            fmt=fmt,
        )
        return {"factorId": rec.id, "name": rec.name, "format": fmt, "filename": f"{rec.id}_{fmt}.py", "code": src}

    def batch_eval(
        self,
        session_ids: list[str] | None,
        code: str,
        name: str = "跨日批量 Alpha",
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
        sids = session_ids if session_ids else self.ensure_multiday_batch_sessions(4)
        return run_batch_alpha(
            self,
            sids,
            code=code,
            name=name,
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
            oos_split_ratio=oos_split_ratio,
            oos_split_date=oos_split_date,
        )

    def list_cached_sessions(self) -> list[dict[str, Any]]:
        return list_cached_sessions(self.cache_dir)

    def offline_panel(
        self,
        code: str,
        name: str = "离线缓存 Panel 批量 Alpha",
        grid: str = "1s",
        threshold: float = 2.0,
        signal_mode: str = "upper",
        direction: int = 1,
        focus_horizon: int = 30,
        latency_ms: int = 0,
        symbols: list[str] | None = None,
        exchange: str | None = None,
        date_from: str | None = None,
        date_to: str | None = None,
        fingerprints: list[str] | None = None,
        limit: int | None = None,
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
        return run_offline_panel(
            self.cache_dir,
            code=code,
            name=name,
            grid=grid,
            threshold=threshold,
            signal_mode=signal_mode,
            direction=direction,
            focus_horizon=focus_horizon,
            latency_ms=latency_ms,
            symbols=symbols,
            exchange=exchange,
            date_from=date_from,
            date_to=date_to,
            fingerprints=fingerprints,
            limit=limit,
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
            oos_split_ratio=oos_split_ratio,
            oos_split_date=oos_split_date,
        )

    def push_fills(self, session_id: str, fills: list[dict[str, Any]]) -> list[dict[str, Any]]:
        sess = self.get(session_id)
        cal = get_calendar(sess.tape.calendar)
        px_scale = float(max(1, cal.price_scale))
        dec = cal.price_decimals
        normalized: list[dict[str, Any]] = []
        for f in fills:
            raw_t = f.get("tsUs", f.get("time", f.get("ts")))
            if isinstance(raw_t, (int, float)) and 0 <= raw_t <= cal.day_buffer_end_s * SECOND:
                t_us = int(raw_t)
            else:
                t_us = parse_market_time(raw_t, calendar=cal.id)
                if t_us is None:
                    continue
            sd_raw = str(f.get("side", "B")).strip().upper()
            sd = 1 if sd_raw in ("B", "BUY", "1", "+1") else -1
            px = float(f.get("price", 0))
            qty = int(f.get("qty", 0))
            ev_i = max(0, sess.tape.before(t_us + 1))
            mid_ref = float(sess.tape.mid_tick[min(ev_i, sess.tape.n - 1)]) / px_scale if sess.tape.n else px
            slip_bps = ((px - mid_ref) / mid_ref * 10_000.0 * sd) if mid_ref > 0 else 0.0
            normalized.append({
                "tsUs": t_us,
                "timeStr": format_session_us(t_us, 3, calendar=cal.id),
                "side": sd,
                "price": px,
                "qty": qty,
                "label": str(f.get("label", "")),
                "midRef": round(mid_ref, dec),
                "slippageBps": round(slip_bps, 2),
            })
        sess.execution_fills = normalized
        return normalized
