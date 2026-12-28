"""Same-Engine Rust Real-Time Multi-Symbol Streaming Terminal & Microstructure Alert Bus (v0.6).

Uses the EXACT SAME `L3OrderBook` compiled in `libtickatlas_core` as offline historical replay,
guaranteeing 100% state-machine equivalence between real-time alerts and post-trade forensics.
"""

from __future__ import annotations

import asyncio
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Awaitable, Callable

from ..adapters.dual_csv import RawMergedStream, load_dual_table_csv
from ..demo_a_share import generate_a_share_dual_csv
from ..engine.clock import format_session_us
from ..engine.orderbook import infer_a_share_limit_pct
from ..engine.rust_backend import (
    ALERT_FAR_PULL,
    ALERT_ICEBERG,
    ALERT_SEAL_PULL,
    ALERT_SPOOF,
    RustLiveOrderBook,
)

LIVE_STOCKS: list[tuple[str, str, str, int]] = [
    ("000001.SZ", "澜芯科技", "SZSE", 20261226),
    ("688981.SH", "星图精工", "SSE", 20261227),
    ("300750.SZ", "宁能动力", "SZSE", 20261228),
    ("600519.SH", "黔酿精选", "SSE", 20261229),
]


@dataclass
class LiveFeedState:
    symbol: str
    name: str
    exchange: str
    order_csv: str
    trade_csv: str
    book: RustLiveOrderBook
    stream: RawMergedStream | None = None
    cursor: int = 0
    price_history: deque[float] = field(default_factory=lambda: deque(maxlen=80))
    last_alert_ts: dict[str, int] = field(default_factory=dict)


class LiveMonitorHub:
    """Drives 4+ simultaneous Rust L3 order books with live replay & external webhook ingestion."""

    def __init__(self, cache_dir: Path, broadcast_fn: Callable[[dict[str, Any]], Awaitable[None]]):
        self.cache_dir = cache_dir / "live_feeds"
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self.broadcast_fn = broadcast_fn
        self.feeds: dict[str, LiveFeedState] = {}
        self.alerts: deque[dict[str, Any]] = deque(maxlen=100)
        self.running = False
        self.speed = 25.0  # replay multiplier
        self._task: asyncio.Task[None] | None = None
        self._initialized = False

    def ensure_initialized(self) -> None:
        if self._initialized:
            return
        self._initialized = True
        for sym, cname, ex, seed in LIVE_STOCKS:
            o_csv, t_csv, _ = generate_a_share_dual_csv(
                self.cache_dir, exchange=ex, symbol=sym, seed=seed, density="compact"
            )
            stream = load_dual_table_csv(str(o_csv), str(t_csv), exchange=ex, symbol=sym)
            # Fast-forward opening call auction (09:15-09:30) so live view starts at continuous open!
            book = RustLiveOrderBook(0, 0)
            cursor = 0
            cont_start_us = 900 * 1_000_000
            while cursor < stream.n and int(stream.ts_us[cursor]) < cont_start_us:
                book.apply(
                    int(stream.ts_us[cursor]),
                    int(stream.raw_kind[cursor]),
                    int(stream.primary_id[cursor]),
                    int(stream.secondary_id[cursor]),
                    int(stream.side[cursor]),
                    int(stream.tick[cursor]),
                    int(stream.qty[cursor]),
                    int(stream.ord_type[cursor]),
                )
                cursor += 1
            snap = book.snapshot()
            hist: deque[float] = deque(maxlen=80)
            if snap["close"] > 0:
                hist.append(snap["close"])
            self.feeds[sym] = LiveFeedState(
                symbol=sym,
                name=cname,
                exchange=ex,
                order_csv=str(o_csv),
                trade_csv=str(t_csv),
                book=book,
                stream=stream,
                cursor=cursor,
                price_history=hist,
            )

    def _decode_alerts(self, feed: LiveFeedState, flags: int, ts_us: int, px_tick: int, qty: int) -> list[dict[str, Any]]:
        if not flags:
            return []
        emitted: list[dict[str, Any]] = []
        mapping = [
            (ALERT_ICEBERG, "ICEBERG_ABSORB", "冰山隐形吸收", "warn"),
            (ALERT_SPOOF, "SPOOF_CANCEL", "巨额疑似晃骗撤单", "danger"),
            (ALERT_FAR_PULL, "FAR_MM_PULL", "远端(>10档)双侧同步撤离", "danger"),
            (ALERT_SEAL_PULL, "LIMIT_SEAL_PULL", "涨跌停封单骤撤", "danger"),
        ]
        for bit, code, title, sev in mapping:
            if flags & bit:
                # 3s cooldown per alert type per symbol
                prev_t = feed.last_alert_ts.get(code, -10**18)
                if ts_us - prev_t < 3_000_000:
                    continue
                feed.last_alert_ts[code] = ts_us
                al = {
                    "symbol": feed.symbol,
                    "name": feed.name,
                    "exchange": feed.exchange,
                    "code": code,
                    "title": title,
                    "severity": sev,
                    "tsUs": ts_us,
                    "timeStr": format_session_us(ts_us, 3),
                    "price": px_tick / 100.0 if px_tick > 0 else feed.book.snapshot()["close"],
                    "qty": qty,
                }
                self.alerts.appendleft(al)
                emitted.append(al)
        return emitted

    def step_feed(self, feed: LiveFeedState, batch_events: int) -> list[dict[str, Any]]:
        st = feed.stream
        if st is None or st.n == 0:
            return []
        emitted: list[dict[str, Any]] = []
        for _ in range(batch_events):
            if feed.cursor >= st.n:
                # Loop back cleanly to continuous open for continuous demonstration
                feed.book.close()
                feed.book = RustLiveOrderBook(0, 0)
                feed.cursor = 0
                feed.price_history.clear()
                feed.last_alert_ts.clear()
                while feed.cursor < st.n and int(st.ts_us[feed.cursor]) < 900 * 1_000_000:
                    i = feed.cursor
                    feed.book.apply(
                        int(st.ts_us[i]), int(st.raw_kind[i]), int(st.primary_id[i]),
                        int(st.secondary_id[i]), int(st.side[i]), int(st.tick[i]),
                        int(st.qty[i]), int(st.ord_type[i]),
                    )
                    feed.cursor += 1
            i = feed.cursor
            ts_u = int(st.ts_us[i])
            tk = int(st.tick[i])
            q = int(st.qty[i])
            flags = feed.book.apply(
                ts_u, int(st.raw_kind[i]), int(st.primary_id[i]), int(st.secondary_id[i]),
                int(st.side[i]), tk, q, int(st.ord_type[i]),
            )
            feed.cursor += 1
            if flags:
                emitted.extend(self._decode_alerts(feed, flags, ts_u, tk, q))
        snap = feed.book.snapshot()
        px = snap["close"] or snap["bestBid"]
        if px > 0:
            feed.price_history.append(px)
        return emitted

    def ingest_external(self, symbol: str, events: list[dict[str, Any]], exchange: str = "SZSE", name: str | None = None) -> dict[str, Any]:
        """Real external market-data gateway push (CTP/XTP/QMT -> same Rust L3OrderBook!)."""
        self.ensure_initialized()
        if symbol not in self.feeds:
            self.feeds[symbol] = LiveFeedState(
                symbol=symbol,
                name=name or symbol,
                exchange=exchange.upper(),
                order_csv="",
                trade_csv="",
                book=RustLiveOrderBook(0, 0),
                stream=None,
            )
        feed = self.feeds[symbol]
        new_alerts: list[dict[str, Any]] = []
        for ev in events:
            ts_u = int(ev.get("tsUs", 900 * 1_000_000))
            kd = int(ev.get("kind", 0))
            pid = int(ev.get("primaryId", ev.get("orderId", 0)))
            sid = int(ev.get("secondaryId", 0))
            sd = int(ev.get("side", 1))
            tk = int(round(float(ev.get("price", 0)) * 100))
            q = int(ev.get("qty", 0))
            ot = int(ev.get("ordType", 0))
            flags = feed.book.apply(ts_u, kd, pid, sid, sd, tk, q, ot)
            if flags:
                new_alerts.extend(self._decode_alerts(feed, flags, ts_u, tk, q))
        snap = feed.book.snapshot()
        if snap["close"] > 0:
            feed.price_history.append(snap["close"])
        return {"symbol": symbol, "applied": len(events), "alerts": new_alerts, "snapshot": snap}

    def snapshot_all(self) -> dict[str, Any]:
        self.ensure_initialized()
        cards: list[dict[str, Any]] = []
        for feed in self.feeds.values():
            snap = feed.book.snapshot()
            chg = (snap["close"] - snap["open"]) if (snap["close"] > 0 and snap["open"] > 0) else 0.0
            chg_pct = (chg / snap["open"] * 100.0) if snap["open"] > 0 else 0.0
            cards.append({
                "symbol": feed.symbol,
                "name": feed.name,
                "exchange": feed.exchange,
                "hasRecordedFiles": bool(feed.order_csv and feed.trade_csv),
                "timeStr": format_session_us(snap["tsUs"], 3),
                "change": round(chg, 2),
                "changePct": round(chg_pct, 2),
                "limitPct": int(round(infer_a_share_limit_pct(feed.symbol) * 100)),
                "sparkline": list(feed.price_history),
                **snap,
            })
        return {
            "running": self.running,
            "speed": self.speed,
            "engine": "rust-l3-core-same-engine",
            "stocks": cards,
            "alerts": list(self.alerts)[:40],
        }

    async def _loop(self) -> None:
        while self.running:
            batch_per_tick = max(4, int(self.speed * 2.5))
            new_alerts: list[dict[str, Any]] = []
            for feed in self.feeds.values():
                if feed.stream is not None:
                    new_alerts.extend(self.step_feed(feed, batch_per_tick))
            payload = self.snapshot_all()
            payload["type"] = "live_tick"
            payload["newAlerts"] = new_alerts
            await self.broadcast_fn(payload)
            await asyncio.sleep(0.15)

    def start(self, speed: float | None = None) -> dict[str, Any]:
        self.ensure_initialized()
        if speed is not None:
            self.speed = max(1.0, min(500.0, float(speed)))
        if not self.running:
            self.running = True
            self._task = asyncio.create_task(self._loop())
        return self.snapshot_all()

    def stop(self) -> dict[str, Any]:
        self.running = False
        if self._task:
            self._task.cancel()
            self._task = None
        return self.snapshot_all()
