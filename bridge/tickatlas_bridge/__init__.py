"""TickAtlas Bridge: Rust + DuckDB Multi-Market Level-2/L3 engine & QR Alpha SDK."""

from __future__ import annotations

import json
from typing import Any
from urllib.parse import urlencode
from urllib.request import Request, urlopen

__version__ = "0.9.0"


def _http_json(url: str, payload: dict[str, Any] | None = None, method: str | None = None) -> Any:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = Request(
        url,
        data=data,
        method=method or ("POST" if data is not None else "GET"),
        headers={"Content-Type": "application/json"},
    )
    with urlopen(req, timeout=180) as resp:
        return json.loads(resp.read().decode("utf-8"))


class SessionHandle:
    def __init__(self, base_url: str, session_id: str, summary: dict[str, Any]):
        self.base_url = base_url.rstrip("/")
        self.session_id = session_id
        self.summary = summary

    def eval_formula(
        self,
        code: str,
        name: str = "Python Alpha",
        grid: str = "1s",
        render: str = "subchart",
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
        benchmark_session_id: str | None = None,
        sim_qty: int | None = None,
    ) -> dict[str, Any]:
        # Leave fee/stamp fields as None when unspecified so server auto-resolves exact MarketCalendar defaults!
        payload: dict[str, Any] = {
            "code": code,
            "name": name,
            "grid": grid,
            "render": render,
            "threshold": threshold,
            "signalMode": signal_mode,
            "direction": direction,
            "focusHorizon": focus_horizon,
            "latencyMs": latency_ms,
            "maxWaitMs": max_wait_ms,
            "cancelLatencyMs": cancel_latency_ms,
            "chaseOnTimeout": chase_on_timeout,
            "exitMode": exit_mode,
            "exitMaxWaitMs": exit_max_wait_ms,
            "warmupExcludeS": warmup_exclude_s,
        }
        if fee_bps is not None:
            payload["feeBps"] = fee_bps
        if maker_fee_bps is not None:
            payload["makerFeeBps"] = maker_fee_bps
        if taker_fee_bps is not None:
            payload["takerFeeBps"] = taker_fee_bps
        if stamp_duty_bps is not None:
            payload["stampDutyBps"] = stamp_duty_bps
        if benchmark_session_id is not None:
            payload["benchmarkSessionId"] = benchmark_session_id
        if sim_qty is not None:
            payload["simQty"] = sim_qty
        return _http_json(f"{self.base_url}/api/sessions/{self.session_id}/alpha/eval", payload)

    def push_factor(
        self,
        name: str,
        timestamps: Any,
        values: Any,
        signals: Any = None,
        grid: str = "1s",
        render: str = "subchart",
        threshold: float = 2.0,
        signal_mode: str = "symmetric",
        signal_mode_ext: str = "impulse",
        max_staleness_ms: int | None = None,
        direction: int = 1,
        focus_horizon: int = 30,
        latency_ms: int = 0,
        exit_mode: str = "taker_sweep",
        warmup_exclude_s: int = 0,
        benchmark_session_id: str | None = None,
    ) -> dict[str, Any]:
        ts_list = timestamps.tolist() if hasattr(timestamps, "tolist") else list(timestamps)
        val_list = [float(x) for x in (values.tolist() if hasattr(values, "tolist") else values)]
        sig_list = [int(x) for x in (signals.tolist() if hasattr(signals, "tolist") else signals)] if signals is not None else None
        payload: dict[str, Any] = {
            "name": name,
            "timestamps": ts_list,
            "values": val_list,
            "signals": sig_list,
            "grid": grid,
            "render": render,
            "threshold": threshold,
            "signalMode": signal_mode,
            "signalModeExt": signal_mode_ext,
            "direction": direction,
            "focusHorizon": focus_horizon,
            "latencyMs": latency_ms,
            "exitMode": exit_mode,
            "warmupExcludeS": warmup_exclude_s,
        }
        if max_staleness_ms is not None:
            payload["maxStalenessMs"] = int(max_staleness_ms)
        if benchmark_session_id is not None:
            payload["benchmarkSessionId"] = benchmark_session_id
        return _http_json(f"{self.base_url}/api/sessions/{self.session_id}/alpha/push", payload)

    def compare_factors(self, factor_a: str, factor_b: str, focus_horizon: int = 30, latency_ms: int = 0) -> dict[str, Any]:
        return _http_json(
            f"{self.base_url}/api/sessions/{self.session_id}/alpha/compare",
            {"factorA": factor_a, "factorB": factor_b, "focusHorizon": focus_horizon, "latencyMs": latency_ms},
        )

    def export_factor(self, factor_id: str, fmt: str = "polars") -> dict[str, Any]:
        return _http_json(f"{self.base_url}/api/sessions/{self.session_id}/alpha/{factor_id}/export?fmt={fmt}")

    def push_fills(self, fills: list[dict[str, Any]]) -> dict[str, Any]:
        return _http_json(f"{self.base_url}/api/sessions/{self.session_id}/fills/push", {"fills": fills})

    def sensitivity_2d(
        self,
        code: str,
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
        chase_on_timeout: bool = False,
        exit_mode: str = "taker_sweep",
        warmup_exclude_s: int = 0,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "code": code,
            "grid": grid,
            "threshold": threshold,
            "signalMode": signal_mode,
            "direction": direction,
            "focusHorizon": focus_horizon,
            "latencyMs": latency_ms,
            "chaseOnTimeout": chase_on_timeout,
            "exitMode": exit_mode,
            "warmupExcludeS": warmup_exclude_s,
        }
        if fee_bps is not None:
            payload["feeBps"] = fee_bps
        if maker_fee_bps is not None:
            payload["makerFeeBps"] = maker_fee_bps
        if taker_fee_bps is not None:
            payload["takerFeeBps"] = taker_fee_bps
        if stamp_duty_bps is not None:
            payload["stampDutyBps"] = stamp_duty_bps
        return _http_json(f"{self.base_url}/api/sessions/{self.session_id}/alpha/sensitivity", payload)

    def diagnose(
        self,
        factor_id: str,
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
        warmup_exclude_s: int = 0,
        benchmark_session_id: str | None = None,
    ) -> dict[str, Any]:
        q: dict[str, Any] = {
            "focus_horizon": focus_horizon,
            "latency_ms": latency_ms,
            "max_wait_ms": max_wait_ms,
            "cancel_latency_ms": cancel_latency_ms,
            "chase_on_timeout": "true" if chase_on_timeout else "false",
            "exit_mode": exit_mode,
            "warmup_exclude_s": warmup_exclude_s,
        }
        if fee_bps is not None:
            q["fee_bps"] = fee_bps
        if maker_fee_bps is not None:
            q["maker_fee_bps"] = maker_fee_bps
        if taker_fee_bps is not None:
            q["taker_fee_bps"] = taker_fee_bps
        if stamp_duty_bps is not None:
            q["stamp_duty_bps"] = stamp_duty_bps
        if benchmark_session_id is not None:
            q["benchmark_session_id"] = benchmark_session_id
        return _http_json(f"{self.base_url}/api/sessions/{self.session_id}/alpha/{factor_id}/diagnose?{urlencode(q)}")


class TickAtlasClient:
    def __init__(self, base_url: str = "http://127.0.0.1:8765"):
        self.base_url = base_url.rstrip("/")

    def health(self) -> dict[str, Any]:
        return _http_json(f"{self.base_url}/api/health")

    def list_sessions(self) -> list[dict[str, Any]]:
        return _http_json(f"{self.base_url}/api/sessions")["sessions"]

    def list_cached_sessions(self) -> list[dict[str, Any]]:
        return _http_json(f"{self.base_url}/api/cache/sessions")["sessions"]

    def attach(self, session_id: str) -> SessionHandle:
        return SessionHandle(self.base_url, session_id, _http_json(f"{self.base_url}/api/sessions/{session_id}/summary"))

    def load_lobster(self, symbol: str = "AAPL") -> SessionHandle:
        s = _http_json(f"{self.base_url}/api/sessions/lobster", {"symbol": symbol})
        return SessionHandle(self.base_url, s["sessionId"], s)

    def load_cme(self, symbol: str = "ES", start_min: int | None = None, end_min: int | None = None) -> SessionHandle:
        s = _http_json(
            f"{self.base_url}/api/sessions/cme",
            {"symbol": symbol, "startMin": start_min, "endMin": end_min},
        )
        return SessionHandle(self.base_url, s["sessionId"], s)

    def load_binance(
        self,
        symbol: str = "BTCUSDT",
        date: str = "2025-01-01",
        start_hour: int = 0,
        end_hour: int = 4,
        market: str = "spot",
    ) -> SessionHandle:
        s = _http_json(
            f"{self.base_url}/api/sessions/binance",
            {"symbol": symbol, "date": date, "startHour": start_hour, "endHour": end_hour, "market": market},
        )
        return SessionHandle(self.base_url, s["sessionId"], s)

    def load_demo(self, exchange: str = "SZSE") -> SessionHandle:
        s = _http_json(f"{self.base_url}/api/sessions/demo", {"exchange": exchange})
        return SessionHandle(self.base_url, s["sessionId"], s)

    def load_dual_csv(
        self,
        order_csv: str,
        trade_csv: str,
        exchange: str = "auto",
        symbol: str | None = None,
        prev_close: float | None = None,
        target_price_scale: int | None = None,
        is_st: bool = False,
    ) -> SessionHandle:
        payload: dict[str, Any] = {
            "orderCsv": order_csv,
            "tradeCsv": trade_csv,
            "exchange": exchange,
            "symbol": symbol,
            "isSt": is_st,
        }
        if prev_close is not None:
            payload["prevClose"] = prev_close
        if target_price_scale is not None:
            payload["targetPriceScale"] = target_price_scale
        s = _http_json(f"{self.base_url}/api/sessions/load-paths", payload)
        return SessionHandle(self.base_url, s["sessionId"], s)

    def batch_eval(self, code: str, session_ids: list[str] | None = None, grid: str = "1s", **kw: Any) -> dict[str, Any]:
        return _http_json(f"{self.base_url}/api/alpha/batch", {"code": code, "sessionIds": session_ids, "grid": grid, **kw})

    batch_alpha = batch_eval

    def offline_panel(self, code: str, grid: str = "1s", **kw: Any) -> dict[str, Any]:
        return _http_json(f"{self.base_url}/api/alpha/panel", {"code": code, "grid": grid, **kw})

    def push_live_ticks(
        self,
        symbol: str,
        events: list[dict[str, Any]],
        exchange: str = "SZSE",
        prev_close: float | None = None,
        is_st: bool = False,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {"symbol": symbol, "exchange": exchange, "events": events, "isSt": is_st}
        if prev_close is not None:
            payload["prevClose"] = prev_close
        return _http_json(f"{self.base_url}/api/live/ingest", payload)

    def attach_live_alpha(
        self,
        code: str,
        name: str = "Live Alpha",
        threshold: float = 2.0,
        signal_mode: str = "symmetric",
        direction: int = 1,
    ) -> dict[str, Any]:
        return _http_json(
            f"{self.base_url}/api/live/attach-alpha",
            {"name": name, "code": code, "threshold": threshold, "signalMode": signal_mode, "direction": direction},
        )


def connect(base_url: str = "http://127.0.0.1:8765") -> TickAtlasClient:
    return TickAtlasClient(base_url)


__all__ = ["SessionHandle", "TickAtlasClient", "__version__", "connect"]
