"""Same-Engine Rust Real-Time Multi-Symbol Streaming Terminal & Microstructure Alert Bus (v0.9).

Uses the EXACT SAME `L3OrderBook` compiled in `libtickatlas_core` as offline historical replay
(including per-board A-share price limits, ±2% price cage park/reject/release, `price_scale`,
and liquidity-adaptive spoof/far-pull alerts), plus live causal Alpha formula attachment.
"""

from __future__ import annotations

import asyncio
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
import threading
from typing import Any, Awaitable, Callable

import numpy as np

from ..adapters.dual_csv import RawMergedStream
from ..adapters.lobster import ensure_lobster_files, load_lobster_csv
from ..adapters.schema import ASK, BID, KIND_ADD, KIND_CANCEL, KIND_FILL
from ..alpha.runtime import _execute_code, validate_formula_ast
from ..engine.clock import (
    SECOND,
    format_session_us,
    get_calendar,
    is_a_share_etf,
    make_ashare_calendar_id,
)
from ..engine.orderbook import infer_a_share_cage_mode, infer_a_share_limit_pct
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


def _make_live_book(
    symbol: str,
    exchange: str,
    calendar: str,
    prev_close_yuan: float | None = None,
    dataset_date: str = "",
    is_st: bool = False,
) -> RustLiveOrderBook:
    """Construct a RustLiveOrderBook configured identically to offline `build_market_tape`."""
    cal = get_calendar(calendar)
    px_scale = max(100, int(cal.price_scale))
    if not cal.has_price_limits:
        return RustLiveOrderBook(
            -1,
            -1,
            limit_pct_bps=0,
            price_scale=px_scale,
            price_cage_bps=0,
            cage_mode=0,
            cage_min_ticks=0,
        )
    lim_pct = infer_a_share_limit_pct(symbol, is_st=is_st)
    lim_pct_bps = int(round(lim_pct * 10_000))
    cage_bps, cage_mode, cage_min_ticks = infer_a_share_cage_mode(symbol, exchange, dataset_date=dataset_date)
    if prev_close_yuan is not None and prev_close_yuan > 0:
        lu = int(round(prev_close_yuan * (1.0 + lim_pct) * px_scale))
        ld = int(round(prev_close_yuan * (1.0 - lim_pct) * px_scale))
    else:
        lu, ld = 0, 0
    return RustLiveOrderBook(
        lu,
        ld,
        limit_pct_bps=lim_pct_bps,
        price_scale=px_scale,
        price_cage_bps=cage_bps,
        cage_mode=cage_mode,
        cage_min_ticks=cage_min_ticks,
    )


@dataclass
class AttachedLiveAlpha:
    name: str
    code: str
    threshold: float = 2.0
    signal_mode: str = "symmetric"
    direction: int = 1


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
    prev_close_yuan: float | None = None
    is_st: bool = False
    stream: RawMergedStream | None = None
    cursor: int = 0
    price_history: deque[float] = field(default_factory=lambda: deque(maxlen=80))
    last_alert_ts: dict[str, int] = field(default_factory=dict)
    # Rolling 1s causal feature ring buffer for live attached Alpha evaluation
    bar_sec: int = -1
    cur_buy_vol: float = 0.0
    cur_sell_vol: float = 0.0
    cur_add_bid: float = 0.0
    cur_add_ask: float = 0.0
    cur_can_bid: float = 0.0
    cur_can_ask: float = 0.0
    cur_far_ask: float = 0.0
    cur_far_bid: float = 0.0
    prev_b1_px: float = 0.0
    prev_b1_qty: float = 0.0
    prev_a1_px: float = 0.0
    prev_a1_qty: float = 0.0
    bar_ring: deque[dict[str, float]] = field(default_factory=lambda: deque(maxlen=240))
    last_alpha_val: float | None = None
    last_alpha_sig: int = 0


class LiveMonitorHub:
    """Drives 4+ simultaneous Rust L3 order books on real NASDAQ L3 streams, external ingestion & live Alpha."""

    def __init__(self, cache_dir: Path, broadcast_fn: Callable[[dict[str, Any]], Awaitable[None]]):
        self.root_cache_dir = cache_dir
        self.cache_dir = cache_dir / "live_feeds"
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self.broadcast_fn = broadcast_fn
        self._lock = threading.RLock()
        self.feeds: dict[str, LiveFeedState] = {}
        self.alerts: deque[dict[str, Any]] = deque(maxlen=120)
        self.attached_alpha: AttachedLiveAlpha | None = None
        self.running = False
        self.speed = 25.0  # replay multiplier
        self._task: asyncio.Task[None] | None = None
        self._initialized = False

    def attach_alpha(
        self,
        name: str,
        code: str,
        threshold: float = 2.0,
        signal_mode: str = "symmetric",
        direction: int = 1,
    ) -> dict[str, Any]:
        """Validate and attach a causal Alpha formula to the real-time Alert Bus."""
        validate_formula_ast(code)
        with self._lock:
            self.attached_alpha = AttachedLiveAlpha(
                name=name or "Live Alpha",
                code=code,
                threshold=float(threshold),
                signal_mode=signal_mode if signal_mode in ("upper", "symmetric") else "symmetric",
                direction=1 if int(direction) >= 0 else -1,
            )
            return {
                "attached": True,
                "name": self.attached_alpha.name,
                "threshold": self.attached_alpha.threshold,
                "signalMode": self.attached_alpha.signal_mode,
                "direction": self.attached_alpha.direction,
            }

    def detach_alpha(self) -> dict[str, Any]:
        with self._lock:
            self.attached_alpha = None
            for f in self.feeds.values():
                f.last_alpha_val = None
                f.last_alpha_sig = 0
            return {"attached": False}

    def _record_event_for_bars(
        self,
        feed: LiveFeedState,
        ts_u: int,
        kd: int,
        sd: int,
        qty: int,
        flags: int,
    ) -> list[dict[str, Any]]:
        """Accumulate live 1s bars and evaluate any attached causal Alpha formula on bar close."""
        sec = max(0, ts_u // SECOND)
        emitted: list[dict[str, Any]] = []
        if feed.bar_sec >= 0 and sec > feed.bar_sec:
            emitted.extend(self._flush_live_bar(feed, feed.bar_sec * SECOND + SECOND))
        if feed.bar_sec < 0 or sec > feed.bar_sec:
            feed.bar_sec = sec
            feed.cur_buy_vol = 0.0
            feed.cur_sell_vol = 0.0
            feed.cur_add_bid = 0.0
            feed.cur_add_ask = 0.0
            feed.cur_can_bid = 0.0
            feed.cur_can_ask = 0.0
            feed.cur_far_ask = 0.0
            feed.cur_far_bid = 0.0

        qf = float(max(0, qty))
        if kd == KIND_ADD:
            if sd == BID:
                feed.cur_add_bid += qf
            elif sd == ASK:
                feed.cur_add_ask += qf
        elif kd == KIND_FILL:
            if sd == BID:
                feed.cur_buy_vol += qf
            elif sd == ASK:
                feed.cur_sell_vol += qf
            else:
                feed.cur_buy_vol += qf * 0.5
                feed.cur_sell_vol += qf * 0.5
        elif kd == KIND_CANCEL:
            if sd == BID:
                feed.cur_can_bid += qf
            elif sd == ASK:
                feed.cur_can_ask += qf
            if flags & ALERT_FAR_PULL:
                if sd == ASK:
                    feed.cur_far_ask += qf
                elif sd == BID:
                    feed.cur_far_bid += qf
        return emitted

    def _flush_live_bar(self, feed: LiveFeedState, bar_ts_us: int) -> list[dict[str, Any]]:
        snap = feed.book.snapshot()
        b1p = float(snap["bestBid"])
        a1p = float(snap["bestAsk"])
        bids = snap.get("bids", [])
        asks = snap.get("asks", [])
        b1q = float(bids[0]["qty"]) if bids else 0.0
        a1q = float(asks[0]["qty"]) if asks else 0.0
        b5q = float(sum(x["qty"] for x in bids))
        a5q = float(sum(x["qty"] for x in asks))
        valid = b1p > 0 and a1p > 0 and a1p > b1p
        mid = (b1p + a1p) * 0.5 if valid else (float(snap["close"]) or b1p or a1p)
        sp = (a1p - b1p) if valid else np.nan
        t1 = b1q + a1q
        micro = ((b1p * a1q + a1p * b1q) / t1) if (valid and t1 > 0) else mid

        ofi1 = 0.0
        if feed.prev_b1_px > 0 and b1p > 0:
            if b1p > feed.prev_b1_px:
                ofi1 += b1q
            elif b1p == feed.prev_b1_px:
                ofi1 += b1q - feed.prev_b1_qty
            else:
                ofi1 -= feed.prev_b1_qty
        if feed.prev_a1_px > 0 and a1p > 0:
            if a1p < feed.prev_a1_px:
                ofi1 -= a1q
            elif a1p == feed.prev_a1_px:
                ofi1 -= a1q - feed.prev_a1_qty
            else:
                ofi1 += feed.prev_a1_qty
        feed.prev_b1_px, feed.prev_b1_qty = b1p, b1q
        feed.prev_a1_px, feed.prev_a1_qty = a1p, a1q

        bv = feed.cur_buy_vol
        sv = feed.cur_sell_vol
        tv = bv + sv
        ct = feed.cur_can_bid + feed.cur_can_ask
        bar = {
            "ts_us": float(bar_ts_us),
            "mid": mid,
            "micro_price": micro,
            "weighted_mid": micro,
            "spread": sp,
            "rel_spread_bps": ((sp / mid) * 10_000.0) if (valid and mid > 0) else np.nan,
            "vwap": float(snap.get("vwap", 0.0)) or mid,
            "bar_vwap": mid,
            "twap": mid,
            "bid1_px": b1p,
            "ask1_px": a1p,
            "bid1_qty": b1q,
            "ask1_qty": a1q,
            "bid5_qty": b5q,
            "ask5_qty": a5q,
            "bid10_qty": b5q,
            "ask10_qty": a5q,
            "buy_vol": bv,
            "sell_vol": sv,
            "total_vol": tv,
            "big_buy_vol": 0.0,
            "big_sell_vol": 0.0,
            "cvd": float(snap["cvd"]),
            "add_bid_vol": feed.cur_add_bid,
            "add_ask_vol": feed.cur_add_ask,
            "cancel_bid_vol": feed.cur_can_bid,
            "cancel_ask_vol": feed.cur_can_ask,
            "cancel_vol": ct,
            "cancel_to_add_ratio": ct / (feed.cur_add_bid + feed.cur_add_ask + 1.0),
            "ofi_1": ofi1,
            "ofi_5": ofi1,
            "depth_imb_1": ((b1q - a1q) / t1) if t1 > 0 else 0.0,
            "depth_imb_5": ((b5q - a5q) / (b5q + a5q)) if (b5q + a5q) > 0 else 0.0,
            "depth_imb_10": ((b5q - a5q) / (b5q + a5q)) if (b5q + a5q) > 0 else 0.0,
            "book_slope": (b5q - b1q) / (b1q + 1.0) - (a5q - a1q) / (a1q + 1.0),
            "absorb_ratio": (bv / (a1q + 1.0) if bv > 0 else 0.0) - (sv / (b1q + 1.0) if sv > 0 else 0.0),
            "realized_vol": 0.0,
            "trade_count": 0.0,
            "buy_trade_count": 0.0,
            "sell_trade_count": 0.0,
            "add_count": 0.0,
            "cancel_count": 0.0,
            "far_cancel_ask": feed.cur_far_ask,
            "far_cancel_bid": feed.cur_far_bid,
            "seal_cancel_bid": 0.0,
            "seal_cancel_ask": 0.0,
        }
        feed.bar_ring.append(bar)

        att = self.attached_alpha
        if att is None or len(feed.bar_ring) < 3:
            return []

        try:
            keys = bar.keys()
            cols = {k: np.array([b[k] for b in feed.bar_ring], dtype=np.float64) for k in keys}
            vals, exp_sig = _execute_code(att.code, cols, segment_ids=None)
            v_last = float(vals[-1])
            if not np.isfinite(v_last):
                return []
            feed.last_alpha_val = round(v_last, 4)
            if exp_sig is not None:
                sig = int(exp_sig[-1])
            else:
                th = abs(att.threshold) if att.signal_mode == "symmetric" else att.threshold
                if att.signal_mode == "symmetric":
                    sig = att.direction if v_last >= th else (-att.direction if v_last <= -th else 0)
                else:
                    sig = att.direction if v_last >= th else 0
            feed.last_alpha_sig = sig
            if sig == 0:
                return []
            code_key = f"LIVE_ALPHA_{att.name}"
            prev_t = feed.last_alert_ts.get(code_key, -10**18)
            if bar_ts_us - prev_t < 3_000_000:
                return []
            feed.last_alert_ts[code_key] = bar_ts_us
            cal = get_calendar(feed.calendar)
            dir_lbl = "做多信号" if sig > 0 else "做空信号"
            al = {
                "symbol": feed.symbol,
                "name": feed.name,
                "exchange": feed.exchange,
                "calendar": feed.calendar,
                "currency": cal.currency,
                "code": "LIVE_ALPHA_SIGNAL",
                "title": f"Alpha [{att.name}] {dir_lbl} ({v_last:+.2f})",
                "severity": "warn",
                "tsUs": bar_ts_us,
                "timeStr": format_session_us(bar_ts_us, 3, calendar=feed.calendar),
                "price": round(mid, cal.price_decimals),
                "qty": 0,
                "alphaValue": round(v_last, 4),
                "signal": sig,
            }
            self.alerts.appendleft(al)
            return [al]
        except Exception:
            return []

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
            cont_start_us = get_calendar(calendar).continuous_start_s * SECOND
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
                    book = _make_live_book(sym, ex, "US_NASDAQ", dataset_date=str(info["date"]))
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
                        book=_make_live_book(sym, ex, "US_NASDAQ"),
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
        px_scale = float(max(1, cal.price_scale))
        ice_title = "隐藏冰山成交 (ITCH Type 5)" if feed.calendar == "US_NASDAQ" else "冰山隐形吸收"
        mapping = [
            (ALERT_ICEBERG, "ICEBERG_ABSORB", ice_title, "warn"),
            (ALERT_SPOOF, "SPOOF_CANCEL", "大额疑似晃骗撤单", "danger"),
            (ALERT_FAR_PULL, "FAR_MM_PULL", "远端(>10档)双侧同步撤离", "danger"),
            (ALERT_SEAL_PULL, "LIMIT_SEAL_PULL", "涨跌停封单骤撤", "danger"),
        ]
        for bit, code, title, sev in mapping:
            if flags & bit:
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
                    "price": round(px_tick / px_scale, cal.price_decimals) if px_tick > 0 else feed.book.snapshot()["close"],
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
                    feed.book = _make_live_book(
                        feed.symbol,
                        feed.exchange,
                        feed.calendar,
                        prev_close_yuan=feed.prev_close_yuan,
                        dataset_date=feed.dataset_date,
                        is_st=feed.is_st,
                    )
                    feed.price_history.clear()
                    feed.last_alert_ts.clear()
                    feed.bar_ring.clear()
                    feed.bar_sec = -1
                    feed.cursor = self._fast_forward_open(feed.book, st, feed.calendar)
                i = feed.cursor
                ts_u = int(st.ts_us[i])
                kd = int(st.raw_kind[i])
                sd = int(st.side[i])
                tk = int(st.tick[i])
                q = int(st.qty[i])
                flags = feed.book.apply(
                    ts_u, kd, int(st.primary_id[i]), int(st.secondary_id[i]),
                    sd, tk, q, int(st.ord_type[i]),
                )
                feed.cursor += 1
                if flags:
                    emitted.extend(self._decode_alerts(feed, flags, ts_u, tk, q))
                emitted.extend(self._record_event_for_bars(feed, ts_u, kd, sd, q, flags))
            snap = feed.book.snapshot()
            px = snap["close"] or snap["bestBid"]
            if px > 0:
                feed.price_history.append(px)
            return emitted

    def ingest_external(
        self,
        symbol: str,
        events: list[dict[str, Any]],
        exchange: str = "SZSE",
        name: str | None = None,
        prev_close_yuan: float | None = None,
        dataset_date: str = "",
        is_st: bool = False,
        target_price_scale: int | None = None,
    ) -> dict[str, Any]:
        """Real external market-data gateway push (CTP/XTP/QMT/ITCH -> same Rust L3OrderBook with cage & limits!)."""
        self.ensure_initialized()
        with self._lock:
            ex_u = exchange.upper()
            if ex_u in ("NASDAQ", "US", "NYSE", "LOBSTER"):
                cal_id = "US_NASDAQ"
            else:
                is_etf = is_a_share_etf(symbol)
                ps = int(target_price_scale) if (target_price_scale and int(target_price_scale) >= 100) else (1000 if is_etf else 100)
                cal_id = make_ashare_calendar_id(ps, is_etf=is_etf)

            if symbol not in self.feeds:
                self.feeds[symbol] = LiveFeedState(
                    symbol=symbol,
                    name=name or symbol,
                    exchange=ex_u,
                    calendar=cal_id,
                    order_csv="",
                    trade_csv="",
                    dataset_date=dataset_date,
                    prev_close_yuan=prev_close_yuan,
                    is_st=is_st,
                    book=_make_live_book(
                        symbol,
                        ex_u,
                        cal_id,
                        prev_close_yuan=prev_close_yuan,
                        dataset_date=dataset_date,
                        is_st=is_st,
                    ),
                    stream=None,
                )
            feed = self.feeds[symbol]
            cal = get_calendar(feed.calendar)
            px_scale = float(max(1, cal.price_scale))
            new_alerts: list[dict[str, Any]] = []
            for ev in events:
                default_ts = 0 if not cal.is_ashare else cal.continuous_start_s * SECOND
                ts_u = int(ev.get("tsUs", default_ts))
                kd = int(ev.get("kind", 0))
                pid = int(ev.get("primaryId", ev.get("orderId", 0)))
                sid = int(ev.get("secondaryId", 0))
                sd = int(ev.get("side", 1))
                tk = int(round(float(ev.get("price", 0)) * px_scale))
                q = int(ev.get("qty", 0))
                ot = int(ev.get("ordType", 0))
                flags = feed.book.apply(ts_u, kd, pid, sid, sd, tk, q, ot)
                if flags:
                    new_alerts.extend(self._decode_alerts(feed, flags, ts_u, tk, q))
                new_alerts.extend(self._record_event_for_bars(feed, ts_u, kd, sd, q, flags))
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
                    "priceDecimals": cal.price_decimals,
                    "datasetDate": feed.dataset_date,
                    "hasRecordedFiles": bool(feed.message_csv or (feed.order_csv and feed.trade_csv)),
                    "timeStr": format_session_us(snap["tsUs"], 3, calendar=feed.calendar),
                    "change": round(chg, cal.price_decimals),
                    "changePct": round(chg_pct, 2),
                    "limitPct": int(round(infer_a_share_limit_pct(feed.symbol, is_st=feed.is_st) * 100)) if cal.has_price_limits else 0,
                    "sparkline": list(feed.price_history),
                    "alphaValue": feed.last_alpha_val,
                    "alphaSignal": feed.last_alpha_sig,
                    **snap,
                })
            return {
                "running": self.running,
                "speed": self.speed,
                "engine": "rust-l3-core-same-engine",
                "dataSource": "NASDAQ TotalView-ITCH (LOBSTER 2012-06-21 Real L3)",
                "attachedAlpha": (
                    {
                        "name": self.attached_alpha.name,
                        "threshold": self.attached_alpha.threshold,
                        "signalMode": self.attached_alpha.signal_mode,
                        "direction": self.attached_alpha.direction,
                    }
                    if self.attached_alpha
                    else None
                ),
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
