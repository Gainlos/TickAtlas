"""TickAtlas Bridge: Rust + DuckDB A-share Level-2/L3 engine & QR Alpha SDK."""

from __future__ import annotations

import json
from typing import Any
from urllib.request import Request, urlopen

__version__ = "0.8.0"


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
        sim_qty: int | None = None,
    ) -> dict[str, Any]:
        cal = self.summary.get("calendar", {})
        cal_id = str(cal.get("id", ""))
        is_cme = cal_id.startswith("CME_")
        is_crypto = cal_id.startswith("CRYPTO_")
        is_us = cal_id == "US_NASDAQ"
        def_taker = 0.05 if is_cme else (2.5 if is_crypto else (0.3 if is_us else 1.5))
        def_maker = 0.05 if is_cme else (1.0 if is_crypto else (-0.20 if is_us else 1.5))
        eff_taker = (def_taker if fee_bps is None else fee_bps) if taker_fee_bps is None else taker_fee_bps
        eff_maker = (def_maker if fee_bps is None else fee_bps) if maker_fee_bps is None else maker_fee_bps
        eff_stamp = (0.0 if (is_us or is_cme or is_crypto) else 5.0) if stamp_duty_bps is None else stamp_duty_bps
        eff_qty = (5 if is_cme else (10_000 if is_crypto else 100)) if sim_qty is None else sim_qty
        return _http_json(
            f"{self.base_url}/api/sessions/{self.session_id}/alpha/eval",
            {
                "code": code, "name": name, "grid": grid, "render": render,
                "threshold": threshold, "signalMode": signal_mode, "direction": direction,
                "focusHorizon": focus_horizon, "latencyMs": latency_ms,
                "feeBps": eff_taker, "makerFeeBps": eff_maker, "takerFeeBps": eff_taker,
                "stampDutyBps": eff_stamp,
                "maxWaitMs": max_wait_ms, "cancelLatencyMs": cancel_latency_ms,
                "chaseOnTimeout": chase_on_timeout, "simQty": eff_qty,
            },
        )

    def push_factor(
        self,
        name: str,
        timestamps: Any,
        values: Any,
        signals: Any = None,
        render: str = "subchart",
        threshold: float = 2.0,
        signal_mode: str = "symmetric",
        direction: int = 1,
        focus_horizon: int = 30,
        latency_ms: int = 0,
    ) -> dict[str, Any]:
        ts_list = timestamps.tolist() if hasattr(timestamps, "tolist") else list(timestamps)
        val_list = [float(x) for x in (values.tolist() if hasattr(values, "tolist") else values)]
        sig_list = [int(x) for x in (signals.tolist() if hasattr(signals, "tolist") else signals)] if signals is not None else None
        return _http_json(
            f"{self.base_url}/api/sessions/{self.session_id}/alpha/push",
            {
                "name": name, "timestamps": ts_list, "values": val_list, "signals": sig_list,
                "render": render, "threshold": threshold, "signalMode": signal_mode,
                "direction": direction, "focusHorizon": focus_horizon, "latencyMs": latency_ms,
            },
        )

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
        fee_bps: float = 1.5,
        stamp_duty_bps: float = 5.0,
        chase_on_timeout: bool = False,
    ) -> dict[str, Any]:
        return _http_json(
            f"{self.base_url}/api/sessions/{self.session_id}/alpha/sensitivity",
            {
                "code": code,
                "grid": grid,
                "threshold": threshold,
                "signalMode": signal_mode,
                "direction": direction,
                "focusHorizon": focus_horizon,
                "latencyMs": latency_ms,
                "feeBps": fee_bps,
                "stampDutyBps": stamp_duty_bps,
                "chaseOnTimeout": chase_on_timeout,
            },
        )

    def diagnose(
        self,
        factor_id: str,
        focus_horizon: int = 30,
        latency_ms: int = 0,
        fee_bps: float = 1.5,
        stamp_duty_bps: float = 5.0,
        max_wait_ms: int = 10_000,
        cancel_latency_ms: int = 20,
        chase_on_timeout: bool = False,
    ) -> dict[str, Any]:
        return _http_json(
            f"{self.base_url}/api/sessions/{self.session_id}/alpha/{factor_id}/diagnose"
            f"?focus_horizon={focus_horizon}&latency_ms={latency_ms}"
            f"&fee_bps={fee_bps}&stamp_duty_bps={stamp_duty_bps}"
            f"&max_wait_ms={max_wait_ms}&cancel_latency_ms={cancel_latency_ms}"
            f"&chase_on_timeout={'true' if chase_on_timeout else 'false'}"
        )


class TickAtlasClient:
    def __init__(self, base_url: str = "http://127.0.0.1:8765"):
        self.base_url = base_url.rstrip("/")

    def health(self) -> dict[str, Any]:
        return _http_json(f"{self.base_url}/api/health")

    def list_sessions(self) -> list[dict[str, Any]]:
        return _http_json(f"{self.base_url}/api/sessions")["sessions"]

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

    def load_dual_csv(self, order_csv: str, trade_csv: str, exchange: str = "auto", symbol: str | None = None) -> SessionHandle:
        s = _http_json(
            f"{self.base_url}/api/sessions/load-paths",
            {"orderCsv": order_csv, "tradeCsv": trade_csv, "exchange": exchange, "symbol": symbol},
        )
        return SessionHandle(self.base_url, s["sessionId"], s)

    def batch_eval(self, code: str, session_ids: list[str] | None = None, grid: str = "1s", **kw: Any) -> dict[str, Any]:
        return _http_json(f"{self.base_url}/api/alpha/batch", {"code": code, "sessionIds": session_ids, "grid": grid, **kw})

    batch_alpha = batch_eval

    def push_live_ticks(self, symbol: str, events: list[dict[str, Any]], exchange: str = "SZSE") -> dict[str, Any]:
        return _http_json(f"{self.base_url}/api/live/ingest", {"symbol": symbol, "exchange": exchange, "events": events})


def connect(base_url: str = "http://127.0.0.1:8765") -> TickAtlasClient:
    return TickAtlasClient(base_url)


__all__ = ["SessionHandle", "TickAtlasClient", "__version__", "connect"]
