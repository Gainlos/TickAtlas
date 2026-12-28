"""Session & Factor store with DuckDB ASOF JOIN external factor/fill sideloading."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
import time
from typing import Any
import uuid

import duckdb
import numpy as np

from ..adapters.dual_csv import load_dual_table_csv, load_single_mbo_csv
from ..demo_a_share import generate_a_share_dual_csv
from ..engine.clock import DAY_BUFFER_END_S, SECOND, format_session_us, parse_a_share_time
from ..engine.orderbook import MarketTape, build_market_tape
from .diagnostics import diagnose_factor
from .runtime import ALPHA_TEMPLATES, evaluate_alpha_formula


@dataclass
class FactorRecord:
    id: str
    name: str
    render: str                # "marker" | "subchart"
    threshold: float
    signal_mode: str           # "upper" | "symmetric"
    direction: int             # +1 | -1
    provenance: str            # "sandbox" | "sidecar_file" | "python_sdk"
    values: np.ndarray         # float64[n_bars]
    signals: np.ndarray        # int8[n_bars]
    code: str = ""
    compile_ms: float = 0.0
    causality: dict[str, Any] = field(default_factory=dict)
    diagnostics: dict[str, Any] = field(default_factory=dict)

    def to_meta(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "render": self.render,
            "threshold": self.threshold,
            "signalMode": self.signal_mode,
            "direction": self.direction,
            "provenance": self.provenance,
            "code": self.code,
            "compileMs": self.compile_ms,
            "causality": self.causality,
            "triggerCount": int(np.count_nonzero(self.signals)),
            "diagnostics": self.diagnostics,
        }


@dataclass
class ResearchSession:
    session_id: str
    label: str
    tape: MarketTape
    load_ms: float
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
            "render": f.render,
            "threshold": f.threshold,
            "values": f.values,
            "signals": f.signals,
        }

    def summary(self) -> dict[str, Any]:
        prim = self.tape.primitives
        # Downsample overview curve to 640 points across 09:15-15:00
        step = max(1, prim.n_bars // 640)
        ov_px = [round(float(prim.m4_close[i]), 3) for i in range(0, prim.n_bars, step)]
        ov_vol = [float(np.sum(prim.total_vol[i : i + step])) for i in range(0, prim.n_bars, step)]
        ov_far = [float(np.sum(prim.far_cancel_ask[i : i + step] + prim.far_cancel_bid[i : i + step])) for i in range(0, prim.n_bars, step)]
        return {
            "sessionId": self.session_id,
            "label": self.label,
            "symbol": self.tape.symbol,
            "exchange": self.tape.exchange,
            "loadMs": round(self.load_ms, 1),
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
    """In-memory store of active research sessions backed by DuckDB & cache dir."""

    def __init__(self, cache_dir: str | Path | None = None):
        self.cache_dir = Path(cache_dir) if cache_dir else Path(__file__).resolve().parents[2] / "cache"
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self.sessions: dict[str, ResearchSession] = {}
        self._demo_paths: dict[str, tuple[Path, Path, dict[str, str]]] = {}

    def get(self, session_id: str) -> ResearchSession:
        if session_id not in self.sessions:
            raise KeyError(f"会话 '{session_id}' 不存在")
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
            }
            for s in self.sessions.values()
        ]

    def load_demo(self, exchange: str = "SZSE", density: str = "standard") -> ResearchSession:
        ex = exchange.upper()
        key = f"{ex}_{density}"
        if key not in self._demo_paths:
            demo_dir = self.cache_dir / "demos"
            order_p, trade_p, regimes = generate_a_share_dual_csv(demo_dir, exchange=ex, density=density)
            self._demo_paths[key] = (order_p, trade_p, regimes)
        order_p, trade_p, regimes = self._demo_paths[key]
        label = f"{'澜芯科技 000001.SZ (深交所双表)' if ex == 'SZSE' else '星图精工 688981.SH (上交所双表)'}"
        sess = self.load_dual_csv(str(order_p), str(trade_p), exchange=ex, label=label, regimes=regimes)
        # Pre-evaluate default template ("absorb") so QR immediately sees a working Alpha Lab
        tpl = ALPHA_TEMPLATES["absorb"]
        self.eval_formula(
            sess.session_id,
            factor_id=tpl["id"],
            name=tpl["name"],
            code=tpl["code"],
            render=tpl["render"],
            threshold=tpl["threshold"],
            signal_mode=tpl["signalMode"],
            direction=tpl["direction"],
        )
        return sess

    def load_dual_csv(
        self,
        order_csv: str,
        trade_csv: str,
        exchange: str = "auto",
        symbol: str | None = None,
        order_col_map: dict[str, str] | None = None,
        trade_col_map: dict[str, str] | None = None,
        price_scale: str | float = "auto",
        label: str | None = None,
        regimes: dict[str, str] | None = None,
    ) -> ResearchSession:
        t0 = time.perf_counter()
        stream = load_dual_table_csv(
            order_csv,
            trade_csv,
            exchange=exchange,
            symbol=symbol,
            order_col_map=order_col_map,
            trade_col_map=trade_col_map,
            price_scale=price_scale,
        )
        tape = build_market_tape(stream)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        sid = uuid.uuid4().hex[:10]
        sess = ResearchSession(
            session_id=sid,
            label=label or f"{tape.symbol} ({tape.exchange} 双表)",
            tape=tape,
            load_ms=elapsed_ms,
            regimes=regimes or {},
        )
        self.sessions[sid] = sess
        return sess

    def load_single_mbo(self, csv_path: str, symbol: str | None = None, label: str | None = None) -> ResearchSession:
        t0 = time.perf_counter()
        stream = load_single_mbo_csv(csv_path, symbol=symbol)
        tape = build_market_tape(stream)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        sid = uuid.uuid4().hex[:10]
        sess = ResearchSession(
            session_id=sid,
            label=label or f"{tape.symbol} (MBO 单表)",
            tape=tape,
            load_ms=elapsed_ms,
        )
        self.sessions[sid] = sess
        return sess

    def eval_formula(
        self,
        session_id: str,
        code: str,
        name: str = "自定义 Alpha",
        factor_id: str | None = None,
        render: str = "subchart",
        threshold: float = 2.0,
        signal_mode: str = "upper",
        direction: int = 1,
        focus_horizon: int = 30,
        latency_ms: int = 0,
    ) -> FactorRecord:
        sess = self.get(session_id)
        res = evaluate_alpha_formula(
            sess.tape.primitives,
            code=code,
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
            focus_horizon=focus_horizon,
            latency_ms=latency_ms,
            direction=direction,
        )
        rec = FactorRecord(
            id=fid,
            name=name,
            render=render if render in ("marker", "subchart") else "subchart",
            threshold=float(threshold),
            signal_mode=signal_mode,
            direction=direction,
            provenance="sandbox",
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
        render: str = "subchart",
        threshold: float = 2.0,
        signal_mode: str = "symmetric",
        direction: int = 1,
        provenance: str = "python_sdk",
        focus_horizon: int = 30,
        latency_ms: int = 0,
    ) -> FactorRecord:
        """Align external QR timestamps to 1s bars via strictly causal DuckDB ASOF JOIN."""
        sess = self.get(session_id)
        n_bars = sess.tape.primitives.n_bars

        ts_list: list[int] = []
        val_list: list[float] = []
        sig_list: list[int] = []
        has_sig = signals is not None

        for i in range(len(timestamps)):
            raw_t = timestamps[i]
            if isinstance(raw_t, (int, np.integer)) and 0 <= int(raw_t) <= DAY_BUFFER_END_S * SECOND:
                t_us = int(raw_t)
            else:
                parsed = parse_a_share_time(raw_t)
                if parsed is None:
                    continue
                t_us = parsed
            ts_list.append(t_us)
            val_list.append(float(values[i]))
            sig_list.append(int(signals[i]) if has_sig else 0)

        if not ts_list:
            raise ValueError("外部因子中没有处于 A 股交易时段 (09:15–15:00) 的有效时间戳")

        # Causal DuckDB ASOF JOIN: each 1s bar takes the latest external value with ext.ts_us <= bar.ts_us
        import pyarrow as pa

        ext_tbl = pa.table({
            "ts_us": pa.array(ts_list, type=pa.int64()),
            "val": pa.array(val_list, type=pa.float64()),
            "sig": pa.array(sig_list, type=pa.int8()),
        })
        con = sess.tape.duck
        assert con is not None
        con.register("_ext_factor", ext_tbl)
        try:
            joined = con.execute(
                """
                SELECT p.ts_us, e.val, COALESCE(e.sig, 0) AS sig
                FROM primitives_1s p
                ASOF LEFT JOIN (SELECT * FROM _ext_factor ORDER BY ts_us) e
                  ON p.ts_us >= e.ts_us
                ORDER BY p.ts_us
                """
            ).fetchnumpy()
        finally:
            con.unregister("_ext_factor")

        aligned_vals = np.asarray(joined["val"], dtype=np.float64)
        if has_sig:
            aligned_sigs = np.clip(np.asarray(joined["sig"], dtype=np.int8), -1, 1)
        else:
            aligned_sigs = np.zeros(n_bars, dtype=np.int8)
            finite = np.isfinite(aligned_vals)
            dir_s = 1 if direction >= 0 else -1
            if signal_mode == "symmetric":
                aligned_sigs[finite & (aligned_vals >= abs(threshold))] = dir_s
                aligned_sigs[finite & (aligned_vals <= -abs(threshold))] = -dir_s
            else:
                aligned_sigs[finite & (aligned_vals >= threshold)] = dir_s

        diag = diagnose_factor(
            sess.tape,
            aligned_vals,
            aligned_sigs,
            focus_horizon=focus_horizon,
            latency_ms=latency_ms,
            direction=direction,
        )
        fid = factor_id or f"ext_{uuid.uuid4().hex[:6]}"
        rec = FactorRecord(
            id=fid,
            name=name,
            render=render if render in ("marker", "subchart") else "subchart",
            threshold=float(threshold),
            signal_mode=signal_mode,
            direction=direction,
            provenance=provenance,
            values=aligned_vals,
            signals=aligned_sigs,
            causality={
                "checked": True,
                "passed": True,
                "message": f"外部因子通过 DuckDB ASOF JOIN (ext.ts <= bar.ts) 严格因果对齐（原始 {len(ts_list)} 点）",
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
        render: str = "subchart",
        threshold: float = 2.0,
        signal_mode: str = "symmetric",
        direction: int = 1,
    ) -> FactorRecord:
        p = Path(file_path).expanduser().resolve()
        con = duckdb.connect(":memory:")
        try:
            if p.suffix.lower() == ".parquet":
                rel = con.read_parquet(str(p))
            else:
                rel = con.read_csv(str(p), header=True, sample_size=-1)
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
            render=render,
            threshold=threshold,
            signal_mode=signal_mode,
            direction=direction,
            provenance="sidecar_file",
        )

    def push_fills(self, session_id: str, fills: list[dict[str, Any]]) -> list[dict[str, Any]]:
        sess = self.get(session_id)
        normalized: list[dict[str, Any]] = []
        for f in fills:
            raw_t = f.get("tsUs", f.get("time", f.get("ts")))
            if isinstance(raw_t, (int, float)) and 0 <= raw_t <= DAY_BUFFER_END_S * SECOND:
                t_us = int(raw_t)
            else:
                t_us = parse_a_share_time(raw_t)
                if t_us is None:
                    continue
            sd_raw = str(f.get("side", "B")).strip().upper()
            sd = 1 if sd_raw in ("B", "BUY", "1", "+1") else -1
            px = float(f.get("price", 0))
            qty = int(f.get("qty", 0))
            # Measure execution slippage vs contemporaneous mid price!
            ev_i = max(0, sess.tape.before(t_us + 1))
            mid_ref = float(sess.tape.mid_tick[min(ev_i, sess.tape.n - 1)]) / 100.0 if sess.tape.n else px
            slip_bps = ((px - mid_ref) / mid_ref * 10_000.0 * sd) if mid_ref > 0 else 0.0
            normalized.append({
                "tsUs": t_us,
                "timeStr": format_session_us(t_us, 3),
                "side": sd,
                "price": px,
                "qty": qty,
                "label": str(f.get("label", "")),
                "midRef": round(mid_ref, 3),
                "slippageBps": round(slip_bps, 2),
            })
        sess.execution_fills = normalized
        return normalized
