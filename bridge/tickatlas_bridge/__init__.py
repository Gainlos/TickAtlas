"""TickAtlas Bridge: A-share Level-2/L3 order book engine & QR Alpha research SDK.

Quickstart in Jupyter / Python:
    import tickatlas_bridge as ta

    client = ta.connect("http://127.0.0.1:8765")
    s = client.load_dual_csv("000001_orders.csv", "000001_trades.csv", exchange="szse")
    res = s.push_factor("my_ofi", timestamps=df["time"], values=df["alpha"], render="subchart")
    print(res["diagnostics"]["focusSummary"])
"""

from __future__ import annotations

from typing import Any
from urllib.request import Request, urlopen
import json

__version__ = "0.2.0"


def _http_json(url: str, payload: dict[str, Any] | None = None, method: str | None = None) -> Any:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = Request(
        url,
        data=data,
        method=method or ("POST" if data is not None else "GET"),
        headers={"Content-Type": "application/json"},
    )
    with urlopen(req, timeout=120) as resp:
        return json.loads(resp.read().decode("utf-8"))


class SessionHandle:
    """Ergonomic QR session handle for pushing factors, fills, and querying diagnostics."""

    def __init__(self, base_url: str, session_id: str, summary: dict[str, Any]):
        self.base_url = base_url.rstrip("/")
        self.session_id = session_id
        self.summary = summary

    def eval_formula(
        self,
        code: str,
        name: str = "Python Alpha",
        render: str = "subchart",
        threshold: float = 2.0,
        signal_mode: str = "upper",
        direction: int = 1,
        focus_horizon: int = 30,
        latency_ms: int = 0,
    ) -> dict[str, Any]:
        return _http_json(
            f"{self.base_url}/api/sessions/{self.session_id}/alpha/eval",
            {
                "code": code,
                "name": name,
                "render": render,
                "threshold": threshold,
                "signalMode": signal_mode,
                "direction": direction,
                "focusHorizon": focus_horizon,
                "latencyMs": latency_ms,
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
        sig_list = None
        if signals is not None:
            sig_list = [int(x) for x in (signals.tolist() if hasattr(signals, "tolist") else signals)]
        return _http_json(
            f"{self.base_url}/api/sessions/{self.session_id}/alpha/push",
            {
                "name": name,
                "timestamps": ts_list,
                "values": val_list,
                "signals": sig_list,
                "render": render,
                "threshold": threshold,
                "signalMode": signal_mode,
                "direction": direction,
                "focusHorizon": focus_horizon,
                "latencyMs": latency_ms,
            },
        )

    def sideload_factor(
        self,
        path: str,
        name: str | None = None,
        time_col: str | None = None,
        value_col: str | None = None,
        signal_col: str | None = None,
        render: str = "subchart",
        threshold: float = 2.0,
        direction: int = 1,
    ) -> dict[str, Any]:
        return _http_json(
            f"{self.base_url}/api/sessions/{self.session_id}/alpha/sideload-path",
            {
                "path": path,
                "name": name,
                "timeCol": time_col,
                "valueCol": value_col,
                "signalCol": signal_col,
                "render": render,
                "threshold": threshold,
                "direction": direction,
            },
        )

    def push_fills(self, fills: list[dict[str, Any]]) -> dict[str, Any]:
        return _http_json(f"{self.base_url}/api/sessions/{self.session_id}/fills/push", {"fills": fills})

    def diagnose(self, factor_id: str, focus_horizon: int = 30, latency_ms: int = 0) -> dict[str, Any]:
        return _http_json(
            f"{self.base_url}/api/sessions/{self.session_id}/alpha/{factor_id}/diagnose"
            f"?focus_horizon={focus_horizon}&latency_ms={latency_ms}"
        )


class TickAtlasClient:
    def __init__(self, base_url: str = "http://127.0.0.1:8765"):
        self.base_url = base_url.rstrip("/")

    def health(self) -> dict[str, Any]:
        return _http_json(f"{self.base_url}/api/health")

    def list_sessions(self) -> list[dict[str, Any]]:
        return _http_json(f"{self.base_url}/api/sessions")["sessions"]

    def attach(self, session_id: str) -> SessionHandle:
        summary = _http_json(f"{self.base_url}/api/sessions/{session_id}/summary")
        return SessionHandle(self.base_url, session_id, summary)

    def load_demo(self, exchange: str = "SZSE") -> SessionHandle:
        summary = _http_json(f"{self.base_url}/api/sessions/demo", {"exchange": exchange})
        return SessionHandle(self.base_url, summary["sessionId"], summary)

    def load_dual_csv(
        self,
        order_csv: str,
        trade_csv: str,
        exchange: str = "auto",
        symbol: str | None = None,
        label: str | None = None,
    ) -> SessionHandle:
        summary = _http_json(
            f"{self.base_url}/api/sessions/load-paths",
            {
                "orderCsv": order_csv,
                "tradeCsv": trade_csv,
                "exchange": exchange,
                "symbol": symbol,
                "label": label,
            },
        )
        return SessionHandle(self.base_url, summary["sessionId"], summary)


def connect(base_url: str = "http://127.0.0.1:8765") -> TickAtlasClient:
    return TickAtlasClient(base_url)


__all__ = ["SessionHandle", "TickAtlasClient", "__version__", "connect"]
