"""Same-Engine Rust Real-Time Multi-Symbol Streaming Terminal & Microstructure Alert Bus (v0.6+).

Uses the EXACT SAME `L3OrderBook` compiled in `libtickatlas_core` as offline historical replay,
streaming genuine NASDAQ TotalView-ITCH L3 datasets (AAPL, AMZN, MSFT, INTC) by default
while supporting external real-time A-share / US feed ingestion via POST /api/live/ingest.
"""

from __future__ import annotations

import asyncio
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
import threading
from typing import Any, Awaitable, Callable

from ..adapters.dual_csv import RawMergedStream
from ..adapters.lobster import ensure_lobster_files, load_lobster_csv
from ..engine.clock import format_session_us, get_calendar
from ..engine.orderbook import infer_a_share_limit_pct
from ..engine.rust_backend import (
    ALERT_FAR_PULL,
    ALERT_ICEBERG,
    ALERT_SEAL_PULL,
    ALERT_SPOOF,
    RustLiveOrderBook,
)

LIVE_STOCKS: list[tuple[str, str, str]] = [
    ("AAPL", "Apple Inc.", "NASDAQ"),
    ("AMZN", "Amazon.com", "NASDAQ"),
    ("MSFT", "Microsoft Corp.", "NASDAQ"),
    ("INTC", "Intel Corp.", "NASDAQ"),
]


@dataclass
class LiveFeedState:
    symbol: str
    name: str
    exchange: str
    calendar: str
    order_csv: str
    trade_csv: str
    book: RustLiveOrderBook
    message_csv: str = ""
    orderbook_csv: str = ""
    dataset_date: str = ""
    stream: RawMergedStream | None = None
    cursor: int = 0
    price_history: deque[float] = field(default_factory=lambda: deque(maxlen=80))
    last_alert_ts: dict[str, int] = field(default_factory=dict)


class LiveMonitorHub:
    """Drives 4+ simultaneous Rust L3 order books on real NASDAQ L3 streams & external webhook ingestion."""

    def __init__(self, cache_dir: Path, broadcast_fn: Callable[[dict[str, Any]], Awaitable[None]]):
        self.root_cache_dir = cache_dir
        self.cache_dir = cache_dir / "live_feeds"
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self.broadcast_fn = broadcast_fn
        self._lock = threading.RLock()
        self.feeds: dict[str, LiveFeedState] = {}
        self.alerts: deque[dict[str, Any]] = deque(maxlen=100)
        self.running = False
        self.speed = 25.0  # replay multiplier
        self._task: asyncio.Task[None] | None = None
        self._initialized = False

    def _fast_forward_open(self, book: RustLiveOrderBook, stream: RawMergedStream, calendar: str) -> int:
        """Apply pre-open opening-book seeds (ts_us==0 for US, <09:30 for CN) + first visible trade."""
        cursor = 0
        if calendar == "US_NASDAQ":
            while cursor < stream.n and int(stream.ts_us[cursor]) == 0:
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
            # Advance up to 250 real events after 09:30:00 so every stock has its real opening trade print
            warm_end = min(stream.n, cursor + 250)
            while cursor < warm_end and book.snapshot()["close"] <= 0:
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
        else:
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
        return cursor

    def ensure_initialized(self) -> None:
        with self._lock:
            if self._initialized:
                return
            self._initialized = True

            def _load_one(spec: tuple[str, str, str]) -> tuple[str, LiveFeedState]:
                sym, cname, ex = spec
                try:
                    msg_p, ob0_p, info = ensure_lobster_files(self.root_cache_dir, sym)
                    stream = load_lobster_csv(str(msg_p), str(ob0_p), symbol=sym, dataset_date=info["date"])
                    book = RustLiveOrderBook(-1, -1)
                    cursor = self._fast_forward_open(book, stream, "US_NASDAQ")
                    snap = book.snapshot()
                    hist: deque[float] = deque(maxlen=80)
                    px0 = snap["close"] or snap["bestBid"]
                    if px0 > 0:
                        hist.append(px0)
                    return sym, LiveFeedState(
                        symbol=sym,
                        name=cname,
                        exchange=ex,
                        calendar="US_NASDAQ",
                        order_csv="",
                        trade_csv="",
                        message_csv=str(msg_p),
                        orderbook_csv=str(ob0_p),
                        dataset_date=str(info["date"]),
                        book=book,
                        stream=stream,
                        cursor=cursor,
                        price_history=hist,
                    )
                except OSError:
                    return sym, LiveFeedState(
                        symbol=sym,
                        name=cname,
                        exchange=ex,
                        calendar="US_NASDAQ",
                        order_csv="",
                        trade_csv="",
                        book=RustLiveOrderBook(-1, -1),
                        stream=None,
                        cursor=0,
                    )

            with ThreadPoolExecutor(max_workers=len(LIVE_STOCKS)) as pool:
                for sym, feed_state in pool.map(_load_one, LIVE_STOCKS):
                    self.feeds[sym] = feed_state

    def _decode_alerts(self, feed: LiveFeedState, flags: int, ts_us: int, px_tick: int, qty: int) -> list[dict[str, Any]]:
        if not flags:
            return []
        emitted: list[dict[str, Any]] = []
        cal = get_calendar(feed.calendar)
        ice_title = "隐藏冰山成交 (ITCH Type 5)" if feed.calendar == "US_NASDAQ" else "冰山隐形吸收"
        mapping = [
            (ALERT_ICEBERG, "ICEBERG_ABSORB", ice_title, "warn"),
            (ALERT_SPOOF, "SPOOF_CANCEL", "大额疑似晃骗撤单", "danger"),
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
                    "calendar": feed.calendar,
                    "currency": cal.currency,
                    "code": code,
                    "title": title,
                    "severity": sev,
                    "tsUs": ts_us,
                    "timeStr": format_session_us(ts_us, 3, calendar=feed.calendar),
                    "price": px_tick / 100.0 if px_tick > 0 else feed.book.snapshot()["close"],
                    "qty": qty,
                }
                self.alerts.appendleft(al)
                emitted.append(al)
        return emitted

    def step_feed(self, feed: LiveFeedState, batch_events: int) -> list[dict[str, Any]]:
        with self._lock:
            st = feed.stream
            if st is None or st.n == 0:
                return []
            emitted: list[dict[str, Any]] = []
            for _ in range(batch_events):
                if feed.cursor >= st.n:
                    feed.book.close()
                    feed.book = RustLiveOrderBook(-1, -1) if feed.calendar == "US_NASDAQ" else RustLiveOrderBook(0, 0)
                    feed.price_history.clear()
                    feed.last_alert_ts.clear()
                    feed.cursor = self._fast_forward_open(feed.book, st, feed.calendar)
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
        """Real external market-data gateway push (CTP/XTP/QMT/ITCH -> same Rust L3OrderBook!)."""
        self.ensure_initialized()
        with self._lock:
            ex_u = exchange.upper()
            cal_id = "US_NASDAQ" if ex_u in ("NASDAQ", "US", "NYSE", "LOBSTER") else "CN_ASHARE"
            if symbol not in self.feeds:
                self.feeds[symbol] = LiveFeedState(
                    symbol=symbol,
                    name=name or symbol,
                    exchange=ex_u,
                    calendar=cal_id,
                    order_csv="",
                    trade_csv="",
                    book=RustLiveOrderBook(-1, -1) if cal_id == "US_NASDAQ" else RustLiveOrderBook(0, 0),
                    stream=None,
                )
            feed = self.feeds[symbol]
            new_alerts: list[dict[str, Any]] = []
            for ev in events:
                default_ts = 0 if feed.calendar == "US_NASDAQ" else 900 * 1_000_000
                ts_u = int(ev.get("tsUs", default_ts))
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
        with self._lock:
            cards: list[dict[str, Any]] = []
            for feed in self.feeds.values():
                cal = get_calendar(feed.calendar)
                snap = feed.book.snapshot()
                chg = (snap["close"] - snap["open"]) if (snap["close"] > 0 and snap["open"] > 0) else 0.0
                chg_pct = (chg / snap["open"] * 100.0) if snap["open"] > 0 else 0.0
                cards.append({
                    "symbol": feed.symbol,
                    "name": feed.name,
                    "exchange": feed.exchange,
                    "calendar": feed.calendar,
                    "currency": cal.currency,
                    "datasetDate": feed.dataset_date,
                    "hasRecordedFiles": bool(feed.message_csv or (feed.order_csv and feed.trade_csv)),
                    "timeStr": format_session_us(snap["tsUs"], 3, calendar=feed.calendar),
                    "change": round(chg, 2),
                    "changePct": round(chg_pct, 2),
                    "limitPct": int(round(infer_a_share_limit_pct(feed.symbol) * 100)) if cal.has_price_limits else 0,
                    "sparkline": list(feed.price_history),
                    **snap,
                })
            return {
                "running": self.running,
                "speed": self.speed,
                "engine": "rust-l3-core-same-engine",
                "dataSource": "NASDAQ TotalView-ITCH (LOBSTER 2012-06-21 Real L3)",
                "stocks": cards,
                "alerts": list(self.alerts)[:40],
            }

    async def _loop(self) -> None:
        while self.running:
            batch_per_tick = max(6, int(self.speed * 3.0))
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
