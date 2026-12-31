"""True L2/L3 A-share order book engine powered by Native Rust L3 Core (with Python fallback).

Features:
  - Dual-tier checkpoints (L2 full-depth every 256 events, L3 FIFO every 4096 events)
  - Mergeable 1s time-price pyramid (TW-Avg / Peak+ts / Last / Add-Fill-Cancel)
  - BOTH 1s (15,305 bars) AND 100ms (153,050 bars) Level-1 microstructure primitives
  - Limit-up/down tracking & seal-order cancel acceleration
  - On-demand order lifecycle, continuous rank+queue-ahead trajectory, and single-price lossless delta strip
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import duckdb
import numpy as np

if TYPE_CHECKING:
    from ..adapters.dual_csv import RawMergedStream
from ..adapters.schema import (
    ASK,
    BID,
    KIND_ADD,
    KIND_CANCEL,
    KIND_FILL,
    DataAuditReport,
    DataCapabilities,
)
from .clock import (
    SECOND,
    format_session_us,
    get_calendar,
    is_a_share_etf,
)
from .rust_backend import is_rust_available, reconstruct_book_l3_rust, replay_batch_rust

DEPTH = 10
L2_STRIDE = 256
L3_STRIDE = 4096
BIG_QTY_DEFAULT = 10_000


def infer_a_share_limit_pct(symbol: str, is_st: bool = False) -> float:
    """Infer standard A-share daily price limit ratio from stock code / ST status."""
    raw = symbol.strip().upper()
    if is_st or "ST" in raw:
        return 0.05
    s = raw.split(".")[0]
    if s.startswith(("688", "689", "300", "301")):
        return 0.20
    if s.startswith(("8", "4", "92")):
        return 0.30
    return 0.10


def infer_a_share_cage_mode(
    symbol: str,
    exchange: str,
    dataset_date: str = "",
) -> tuple[int, int, int]:
    """Return (price_cage_bps, cage_mode, cage_min_ticks) honoring China A-share historical rule timeline:
    - Post-2023-04-10 (Comprehensive Registration Reform):
        * SZSE ChiNext (300/301) & SZSE Mainboard (00xxxx): (200, 1, 10) -> ±2% or 10 ticks park buffer
        * SSE STAR (688/689) & SSE Mainboard (60xxxx):      (200, 2, 10) -> ±2% or 10 ticks immediate reject
        * ETFs / Funds:                                     (0, 0, 0)
    - 2020-08-24 to 2023-04-09:
        * SZSE ChiNext (300/301): (200, 1, 0) -> ±2% park buffer (no 10-tick floor yet)
        * SSE STAR (688/689):     (200, 2, 0) -> ±2% immediate reject
        * Mainboard:              (0, 0, 0)
    - Pre-2020-08-24:
        * SSE STAR (688/689):     (200, 2, 0)
        * Others:                 (0, 0, 0)
    """
    if is_a_share_etf(symbol):
        return 0, 0, 0
    s = symbol.strip().upper().split(".")[0]
    ex = exchange.strip().upper()
    dt = "".join(ch for ch in (dataset_date or "") if ch.isdigit())[:8]

    if dt and dt < "20230410":
        if s.startswith(("688", "689")) or (ex == "SSE" and s.startswith("68")):
            return 200, 2, 0
        if s.startswith(("300", "301")) and (not dt or dt >= "20200824"):
            return 200, 1, 0
        return 0, 0, 0

    # Post-2023-04-10 (or unspecified modern date)
    if s.startswith(("300", "301")):
        return 200, 1, 10
    if s.startswith(("688", "689")) or (ex == "SSE" and s.startswith("68")):
        return 200, 2, 10
    if dt >= "20230410":
        if s.startswith(("000", "001", "002", "003")) or ex == "SZSE":
            return 200, 1, 10
        if s.startswith(("600", "601", "603", "605")) or ex == "SSE":
            return 200, 2, 10
    return 0, 0, 0


@dataclass
class Pyramid1s:
    """Compact CSR-indexed per-second mergeable (side, tick) statistics."""

    n_seconds: int
    sec_offsets: np.ndarray     # int32[n_seconds + 1]
    side: np.ndarray            # int8[M]
    tick: np.ndarray            # int32[M]
    tw_area: np.ndarray         # float64[M]
    active_us: np.ndarray       # int32[M]
    peak_qty: np.ndarray        # int64[M]
    peak_us: np.ndarray         # int64[M]
    last_qty: np.ndarray        # int64[M]
    add_qty: np.ndarray         # int64[M]
    fill_qty: np.ndarray        # int64[M]
    cancel_qty: np.ndarray      # int64[M]


@dataclass
class Primitives1s:
    """1-second aligned Level-1 microstructure feature columns (length = day_buffer_end_s)."""

    n_bars: int
    ts_us: np.ndarray
    is_continuous: np.ndarray
    has_trade: np.ndarray
    m4_open: np.ndarray
    m4_high: np.ndarray
    m4_low: np.ndarray
    m4_close: np.ndarray
    mid: np.ndarray
    micro_price: np.ndarray
    weighted_mid: np.ndarray
    spread: np.ndarray
    vwap: np.ndarray
    bar_vwap: np.ndarray
    twap: np.ndarray
    bid1_px: np.ndarray
    ask1_px: np.ndarray
    bid1_qty: np.ndarray
    ask1_qty: np.ndarray
    bid5_qty: np.ndarray
    ask5_qty: np.ndarray
    bid10_qty: np.ndarray
    ask10_qty: np.ndarray
    buy_vol: np.ndarray
    sell_vol: np.ndarray
    auction_vol: np.ndarray
    total_vol: np.ndarray
    big_buy_vol: np.ndarray
    big_sell_vol: np.ndarray
    cvd: np.ndarray
    add_bid_vol: np.ndarray
    add_ask_vol: np.ndarray
    cancel_bid_vol: np.ndarray
    cancel_ask_vol: np.ndarray
    cancel_vol: np.ndarray
    cancel_to_add_ratio: np.ndarray
    ofi_1: np.ndarray
    ofi_5: np.ndarray
    depth_imb_1: np.ndarray
    depth_imb_5: np.ndarray
    depth_imb_10: np.ndarray
    book_slope: np.ndarray
    absorb_ratio: np.ndarray
    realized_vol: np.ndarray
    trade_count: np.ndarray
    buy_trade_count: np.ndarray
    sell_trade_count: np.ndarray
    add_count: np.ndarray
    cancel_count: np.ndarray
    far_cancel_ask: np.ndarray
    far_cancel_bid: np.ndarray
    seal_cancel_bid: np.ndarray
    seal_cancel_ask: np.ndarray
    event_count: np.ndarray
    event_end_idx: np.ndarray

    def raw_fields(self) -> dict[str, np.ndarray]:
        return {k: v for k, v in self.__dict__.items() if isinstance(v, np.ndarray)}

    @classmethod
    def from_prefixed(cls, store: Any, prefix: str) -> Primitives1s:
        fields = [
            "ts_us", "is_continuous", "has_trade", "m4_open", "m4_high", "m4_low", "m4_close",
            "mid", "micro_price", "weighted_mid", "spread", "vwap", "bar_vwap", "twap",
            "bid1_px", "ask1_px", "bid1_qty", "ask1_qty", "bid5_qty", "ask5_qty", "bid10_qty", "ask10_qty",
            "buy_vol", "sell_vol", "auction_vol", "total_vol", "big_buy_vol", "big_sell_vol", "cvd",
            "add_bid_vol", "add_ask_vol", "cancel_bid_vol", "cancel_ask_vol", "cancel_vol", "cancel_to_add_ratio",
            "ofi_1", "ofi_5", "depth_imb_1", "depth_imb_5", "depth_imb_10", "book_slope",
            "absorb_ratio", "realized_vol", "trade_count", "buy_trade_count", "sell_trade_count",
            "add_count", "cancel_count",
            "far_cancel_ask", "far_cancel_bid", "seal_cancel_bid", "seal_cancel_ask",
            "event_count", "event_end_idx",
        ]
        kw = {f: store[f"{prefix}{f}"] for f in fields}
        return cls(n_bars=len(kw["ts_us"]), **kw)

    def as_dict(self) -> dict[str, np.ndarray]:
        out = {
            k: v
            for k, v in self.__dict__.items()
            if isinstance(v, np.ndarray) and k not in ("is_continuous", "has_trade", "auction_vol", "event_count", "event_end_idx")
        }
        out["event_count"] = self.event_count.astype(np.float64)
        return out


@dataclass
class Primitives100ms:
    """100ms sub-second aligned microstructure columns for high-frequency Alpha."""

    n_bars: int
    ts_us: np.ndarray
    is_continuous: np.ndarray
    mid: np.ndarray
    micro_price: np.ndarray
    weighted_mid: np.ndarray
    spread: np.ndarray
    vwap: np.ndarray
    bar_vwap: np.ndarray
    twap: np.ndarray
    bid1_px: np.ndarray
    ask1_px: np.ndarray
    bid1_qty: np.ndarray
    ask1_qty: np.ndarray
    bid5_qty: np.ndarray
    ask5_qty: np.ndarray
    bid10_qty: np.ndarray
    ask10_qty: np.ndarray
    buy_vol: np.ndarray
    sell_vol: np.ndarray
    total_vol: np.ndarray
    big_buy_vol: np.ndarray
    big_sell_vol: np.ndarray
    cvd: np.ndarray
    add_bid_vol: np.ndarray
    add_ask_vol: np.ndarray
    cancel_bid_vol: np.ndarray
    cancel_ask_vol: np.ndarray
    cancel_vol: np.ndarray
    cancel_to_add_ratio: np.ndarray
    ofi_1: np.ndarray
    ofi_5: np.ndarray
    depth_imb_1: np.ndarray
    depth_imb_5: np.ndarray
    depth_imb_10: np.ndarray
    book_slope: np.ndarray
    absorb_ratio: np.ndarray
    realized_vol: np.ndarray
    trade_count: np.ndarray
    buy_trade_count: np.ndarray
    sell_trade_count: np.ndarray
    add_count: np.ndarray
    cancel_count: np.ndarray
    far_cancel_ask: np.ndarray
    far_cancel_bid: np.ndarray
    seal_cancel_bid: np.ndarray
    seal_cancel_ask: np.ndarray
    event_end_idx: np.ndarray

    def raw_fields(self) -> dict[str, np.ndarray]:
        return {k: v for k, v in self.__dict__.items() if isinstance(v, np.ndarray)}

    @classmethod
    def from_prefixed(cls, store: Any, prefix: str) -> Primitives100ms:
        fields = [
            "ts_us", "is_continuous", "mid", "micro_price", "weighted_mid", "spread", "vwap", "bar_vwap", "twap",
            "bid1_px", "ask1_px", "bid1_qty", "ask1_qty", "bid5_qty", "ask5_qty", "bid10_qty", "ask10_qty",
            "buy_vol", "sell_vol", "total_vol", "big_buy_vol", "big_sell_vol", "cvd",
            "add_bid_vol", "add_ask_vol", "cancel_bid_vol", "cancel_ask_vol", "cancel_vol", "cancel_to_add_ratio",
            "ofi_1", "ofi_5", "depth_imb_1", "depth_imb_5", "depth_imb_10", "book_slope",
            "absorb_ratio", "realized_vol", "trade_count", "buy_trade_count", "sell_trade_count",
            "add_count", "cancel_count",
            "far_cancel_ask", "far_cancel_bid", "seal_cancel_bid", "seal_cancel_ask", "event_end_idx",
        ]
        kw = {f: store[f"{prefix}{f}"] for f in fields}
        return cls(n_bars=len(kw["ts_us"]), **kw)

    def as_dict(self) -> dict[str, np.ndarray]:
        return {k: v for k, v in self.__dict__.items() if isinstance(v, np.ndarray) and k not in ("is_continuous", "event_end_idx")}


@dataclass
class L3Checkpoint:
    oids: np.ndarray
    sides: np.ndarray
    ticks: np.ndarray
    qtys: np.ndarray
    enter_seqs: np.ndarray


@dataclass
class MarketTape:
    """In-memory columnar Level-2/L3 market tape."""

    symbol: str
    exchange: str
    n: int
    ts_us: np.ndarray
    seq: np.ndarray
    kind: np.ndarray
    side: np.ndarray
    aggressor: np.ndarray
    tick: np.ndarray
    qty: np.ndarray
    buy_id: np.ndarray
    sell_id: np.ndarray
    order_id: np.ndarray
    order_left: np.ndarray
    level_qty: np.ndarray
    opp_tick: np.ndarray
    opp_level_qty: np.ndarray
    phase: np.ndarray
    is_far_cancel: np.ndarray
    traded_cum: np.ndarray
    cvd_cum: np.ndarray
    vwap_pv_cum: np.ndarray
    mid_tick: np.ndarray
    best_bid_tick: np.ndarray
    best_ask_tick: np.ndarray
    best_bid_qty: np.ndarray
    best_ask_qty: np.ndarray
    twap_area: np.ndarray
    twap_covered: np.ndarray
    l2_checkpoints: list[np.ndarray]
    l3_checkpoints: list[L3Checkpoint]
    big_adds: np.ndarray
    big_cancels: np.ndarray
    big_fills: np.ndarray
    far_cancels: np.ndarray
    pyramid: Pyramid1s
    primitives: Primitives1s
    primitives_100ms: Primitives100ms
    limit_up_tick: int
    limit_down_tick: int
    capabilities: DataCapabilities
    audit: DataAuditReport
    stats: dict[str, Any]
    calendar: str = "CN_ASHARE"
    duck: duckdb.DuckDBPyConnection | None = field(default=None, repr=False)
    l3_csr: tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray] | None = field(
        default=None, repr=False
    )
    cage_releases: tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray] | None = field(
        default=None, repr=False
    )

    def ensure_l3_csr(self) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
        """Return contiguous CSR L3 checkpoint arrays (cached once) for zero-copy Rust queries."""
        if self.l3_csr is not None:
            return self.l3_csr
        offsets = [0]
        oids, sides, ticks, qtys, seqs = [], [], [], [], []
        for cp in self.l3_checkpoints:
            oids.append(cp.oids)
            sides.append(cp.sides)
            ticks.append(cp.ticks)
            qtys.append(cp.qtys)
            seqs.append(cp.enter_seqs)
            offsets.append(offsets[-1] + len(cp.oids))
        self.l3_csr = (
            np.array(offsets, dtype=np.int32),
            np.concatenate(oids) if oids else np.empty(0, dtype=np.int64),
            np.concatenate(sides) if sides else np.empty(0, dtype=np.int8),
            np.concatenate(ticks) if ticks else np.empty(0, dtype=np.int32),
            np.concatenate(qtys) if qtys else np.empty(0, dtype=np.int64),
            np.concatenate(seqs) if seqs else np.empty(0, dtype=np.int32),
        )
        return self.l3_csr

    def before(self, exclusive_us: int) -> int:
        return int(np.searchsorted(self.ts_us, exclusive_us, side="left")) - 1

    def after(self, inclusive_us: int) -> int:
        return int(np.searchsorted(self.ts_us, inclusive_us, side="right"))

    def order_events_of(self, oid: int) -> list[int]:
        """Fast vectorized lookup of all event indices touching `oid` (~1ms on 1M events, zero dict RAM)."""
        if oid <= 0 or self.n == 0:
            return []
        mask = (self.order_id == oid) | (self.buy_id == oid) | (self.sell_id == oid)
        return [int(x) for x in np.nonzero(mask)[0]]

    @property
    def price_scale(self) -> float:
        return float(max(1, int(get_calendar(self.calendar).price_scale)))

    def twap_at(self, t_us: int) -> float:
        i = self.before(t_us)
        if i < 0:
            return float("nan")
        mid = self.mid_tick[i]
        elapsed = (t_us - int(self.ts_us[i])) if mid > 0 else 0.0
        cov = self.twap_covered[i] + elapsed
        if cov <= 0:
            return float("nan")
        return float((self.twap_area[i] + mid * elapsed) / cov) / self.price_scale

    def vwap_at(self, idx_exclusive: int) -> float:
        if idx_exclusive <= 0:
            return float("nan")
        vol = int(self.traded_cum[idx_exclusive])
        if vol <= 0:
            return float("nan")
        return float(self.vwap_pv_cum[idx_exclusive] / vol) / self.price_scale

    def book_l2_at(self, event_idx: int, depth: int = DEPTH) -> dict[str, list[list[int]]]:
        if event_idx < 0 or self.n == 0:
            return {"bids": [], "asks": []}
        idx = min(event_idx, self.n - 1)
        k = idx // L2_STRIDE
        snap = self.l2_checkpoints[k]

        bids: dict[int, int] = {}
        asks: dict[int, int] = {}
        for j in range(0, len(snap), 2):
            signed_p = int(snap[j])
            q = int(snap[j + 1])
            if signed_p > 0:
                bids[signed_p] = q
            else:
                asks[-signed_p] = q

        sides = self.side
        ticks = self.tick
        level_qtys = self.level_qty
        opp_ticks = self.opp_tick
        opp_level_qtys = self.opp_level_qty

        for j in range(k * L2_STRIDE, idx + 1):
            lq = int(level_qtys[j])
            sd = int(sides[j])
            if lq >= 0:
                tk = int(ticks[j])
                if tk > 0:
                    target = bids if sd == BID else asks
                    if lq > 0:
                        target[tk] = lq
                    else:
                        target.pop(tk, None)
            olq = int(opp_level_qtys[j])
            if olq >= 0:
                otk = int(opp_ticks[j])
                if otk > 0:
                    opp = asks if sd == BID else bids
                    if olq > 0:
                        opp[otk] = olq
                    else:
                        opp.pop(otk, None)

        top_bids = sorted(bids.items(), key=lambda x: -x[0])[:depth]
        top_asks = sorted(asks.items(), key=lambda x: x[0])[:depth]
        return {"bids": [[p, q] for p, q in top_bids], "asks": [[p, q] for p, q in top_asks]}

    def reconstruct_l3_state(self, event_idx: int) -> dict[int, list[int]]:
        """Reconstruct exact active order map {oid: [side, tick, rem_qty, enter_seq]} AFTER event_idx."""
        if event_idx < 0 or self.n == 0:
            return {}
        idx = min(event_idx, self.n - 1)
        k = idx // L3_STRIDE
        cp = self.l3_checkpoints[k]
        active: dict[int, list[int]] = {}
        oids, sides, ticks, qtys, seqs = cp.oids, cp.sides, cp.ticks, cp.qtys, cp.enter_seqs
        for m in range(len(oids)):
            active[int(oids[m])] = [int(sides[m]), int(ticks[m]), int(qtys[m]), int(seqs[m])]

        kinds = self.kind
        e_sides = self.side
        e_ticks = self.tick
        e_qtys = self.qty
        e_buy = self.buy_id
        e_sell = self.sell_id
        e_oid = self.order_id

        start_j = k * L3_STRIDE
        cr = self.cage_releases
        cr_ptr = 0
        cr_len = 0
        if cr is not None and len(cr[0]) > 0:
            cr_ev, cr_oid, cr_sd, cr_tk, cr_qy, cr_sq = cr
            cr_len = len(cr_ev)
            cr_ptr = int(np.searchsorted(cr_ev, start_j, side="left"))

        for j in range(start_j, idx + 1):
            kd = int(kinds[j])
            tk = int(e_ticks[j])
            q = int(e_qtys[j])
            if kd == KIND_ADD:
                if tk > 0:
                    oid = int(e_oid[j])
                    if oid > 0:
                        active[oid] = [int(e_sides[j]), tk, q, j]
            elif kd == KIND_CANCEL:
                oid = int(e_oid[j])
                ent = active.get(oid)
                if ent is not None:
                    ent[2] -= q
                    if ent[2] <= 0:
                        del active[oid]
            else:
                for oid_k in (int(e_buy[j]), int(e_sell[j])):
                    if oid_k > 0:
                        ent = active.get(oid_k)
                        if ent is not None:
                            ent[2] -= q
                            if ent[2] <= 0:
                                del active[oid_k]
            while cr_ptr < cr_len and int(cr_ev[cr_ptr]) == j:
                c_q = int(cr_qy[cr_ptr])
                c_tk = int(cr_tk[cr_ptr])
                if c_q > 0 and c_tk > 0:
                    active[int(cr_oid[cr_ptr])] = [int(cr_sd[cr_ptr]), c_tk, c_q, int(cr_sq[cr_ptr])]
                cr_ptr += 1
        return active

    def book_l3_at(
        self,
        event_idx: int,
        prev_event_idx: int | None = None,
        depth: int = DEPTH,
        max_bricks_per_level: int = 16,
    ) -> dict[str, Any]:
        ps = self.price_scale
        if is_rust_available() and self.n > 0:
            bids, asks = reconstruct_book_l3_rust(
                self, event_idx, prev_event_idx=prev_event_idx, depth=depth, max_bricks=max_bricks_per_level
            )
            best_ask = asks[0]["tick"] if asks else 0
            best_bid = bids[0]["tick"] if bids else 0
            spread_ticks = (best_ask - best_bid) if (best_ask > 0 and best_bid > 0) else None
            t_us = int(self.ts_us[min(max(0, event_idx), self.n - 1)])
            sec = min(self.primitives.n_bars - 1, max(0, t_us // SECOND))
            return {
                "eventIdx": event_idx,
                "tsUs": t_us,
                "timeStr": format_session_us(t_us, 6, calendar=self.calendar),
                "phase": int(self.phase[min(max(0, event_idx), self.n - 1)]),
                "bids": bids,
                "asks": asks,
                "bidTotal": sum(r["qty"] for r in bids),
                "askTotal": sum(r["qty"] for r in asks),
                "spread": (spread_ticks / ps) if spread_ticks is not None else None,
                "mid": ((best_ask + best_bid) / (2.0 * ps)) if (best_ask > 0 and best_bid > 0) else None,
                "farCancelAsk": float(self.primitives.far_cancel_ask[sec]),
                "farCancelBid": float(self.primitives.far_cancel_bid[sec]),
                "sealCancelBid": float(self.primitives.seal_cancel_bid[sec]),
                "sealCancelAsk": float(self.primitives.seal_cancel_ask[sec]),
            }

        active = self.reconstruct_l3_state(event_idx)
        prev_active = self.reconstruct_l3_state(prev_event_idx) if prev_event_idx is not None and prev_event_idx >= 0 else None

        bid_groups: dict[int, list[tuple[int, int, int]]] = {}
        ask_groups: dict[int, list[tuple[int, int, int]]] = {}
        bid_totals: dict[int, int] = {}
        ask_totals: dict[int, int] = {}

        for oid, (sd, tk, q, eseq) in active.items():
            if q <= 0:
                continue
            if sd == BID:
                bid_groups.setdefault(tk, []).append((eseq, oid, q))
                bid_totals[tk] = bid_totals.get(tk, 0) + q
            else:
                ask_groups.setdefault(tk, []).append((eseq, oid, q))
                ask_totals[tk] = ask_totals.get(tk, 0) + q

        prev_bid_totals: dict[int, int] = {}
        prev_ask_totals: dict[int, int] = {}
        if prev_active is not None:
            for _, (sd, tk, q, _) in prev_active.items():
                if q <= 0:
                    continue
                if sd == BID:
                    prev_bid_totals[tk] = prev_bid_totals.get(tk, 0) + q
                else:
                    prev_ask_totals[tk] = prev_ask_totals.get(tk, 0) + q

        def pack_side(
            totals: dict[int, int],
            groups: dict[int, list[tuple[int, int, int]]],
            prev_totals: dict[int, int],
            descending: bool,
        ) -> list[dict[str, Any]]:
            top_ticks = sorted(totals.keys(), reverse=descending)[:depth]
            rows: list[dict[str, Any]] = []
            for rank, tk in enumerate(top_ticks, start=1):
                orders = sorted(groups[tk], key=lambda x: x[0])
                tot = totals[tk]
                prev_q = prev_totals.get(tk, tot if prev_active is None else 0)
                bricks: list[dict[str, Any]] = []
                if len(orders) <= max_bricks_per_level:
                    for pos, (eseq, oid, q) in enumerate(orders, start=1):
                        bricks.append({
                            "orderId": oid,
                            "qty": q,
                            "rank": pos,
                            "enterTime": format_session_us(int(self.ts_us[eseq]), 3, calendar=self.calendar),
                            "isBig": q >= max(500, tot * 0.28),
                            "isAggregated": False,
                        })
                else:
                    head = orders[: max_bricks_per_level - 1]
                    tail = orders[max_bricks_per_level - 1 :]
                    for pos, (eseq, oid, q) in enumerate(head, start=1):
                        bricks.append({
                            "orderId": oid,
                            "qty": q,
                            "rank": pos,
                            "enterTime": format_session_us(int(self.ts_us[eseq]), 3, calendar=self.calendar),
                            "isBig": q >= max(500, tot * 0.28),
                            "isAggregated": False,
                        })
                    bricks.append({
                        "orderId": 0,
                        "qty": sum(x[2] for x in tail),
                        "rank": max_bricks_per_level,
                        "orderCount": len(tail),
                        "enterTime": format_session_us(int(self.ts_us[tail[0][0]]), 3, calendar=self.calendar),
                        "isBig": False,
                        "isAggregated": True,
                    })
                rows.append({
                    "level": rank,
                    "tick": tk,
                    "price": tk / ps,
                    "qty": tot,
                    "prevQty": prev_q,
                    "delta": tot - prev_q,
                    "orderCount": len(orders),
                    "bricks": bricks,
                })
            return rows

        asks = pack_side(ask_totals, ask_groups, prev_ask_totals, descending=False)
        bids = pack_side(bid_totals, bid_groups, prev_bid_totals, descending=True)

        best_ask = asks[0]["tick"] if asks else 0
        best_bid = bids[0]["tick"] if bids else 0
        spread_ticks = (best_ask - best_bid) if (best_ask > 0 and best_bid > 0) else None
        t_us = int(self.ts_us[min(max(0, event_idx), self.n - 1)]) if self.n else 0
        sec = min(self.primitives.n_bars - 1, max(0, t_us // SECOND))
        return {
            "eventIdx": event_idx,
            "tsUs": t_us,
            "timeStr": format_session_us(t_us, 6, calendar=self.calendar),
            "phase": int(self.phase[min(max(0, event_idx), self.n - 1)]) if self.n else 0,
            "bids": bids,
            "asks": asks,
            "bidTotal": sum(r["qty"] for r in bids),
            "askTotal": sum(r["qty"] for r in asks),
            "spread": (spread_ticks / ps) if spread_ticks is not None else None,
            "mid": ((best_ask + best_bid) / (2.0 * ps)) if (best_ask > 0 and best_bid > 0) else None,
            "farCancelAsk": float(self.primitives.far_cancel_ask[sec]),
            "farCancelBid": float(self.primitives.far_cancel_bid[sec]),
            "sealCancelBid": float(self.primitives.seal_cancel_bid[sec]),
            "sealCancelAsk": float(self.primitives.seal_cancel_ask[sec]),
        }

    def order_lifecycle(self, oid: int) -> dict[str, Any] | None:
        """Full order lifecycle + continuous rank step & live FIFO queue-ahead trajectory (v0.5)."""
        idxs = self.order_events_of(int(oid))
        if not idxs:
            return None
        first_idx = idxs[0]
        last_idx = idxs[-1]
        ord_side = int(self.side[first_idx])
        if int(self.kind[first_idx]) == KIND_FILL:
            ord_side = BID if int(self.buy_id[first_idx]) == int(oid) else ASK
        ord_tick = int(self.tick[first_idx])

        rows: list[dict[str, Any]] = []
        init_qty = 0
        filled_qty = 0
        canceled_qty = 0
        running_left = 0

        for idx in idxs:
            kd = int(self.kind[idx])
            q = int(self.qty[idx])
            if kd == KIND_ADD:
                init_qty = q
                running_left = q
            elif kd == KIND_FILL:
                filled_qty += q
                running_left = max(0, running_left - q)
            elif kd == KIND_CANCEL:
                canceled_qty += q
                running_left = max(0, running_left - q)
            bk = self.book_l3_at(idx, depth=20, max_bricks_per_level=1)
            side_rows = bk["bids"] if ord_side == BID else bk["asks"]
            rank = None
            level_tot = 0
            for r in side_rows:
                if r["tick"] == ord_tick:
                    rank = r["level"]
                    level_tot = r["qty"]
                    break
            rows.append({
                "eventIdx": int(idx),
                "tsUs": int(self.ts_us[idx]),
                "timeStr": format_session_us(int(self.ts_us[idx]), 6, calendar=self.calendar),
                "kind": kd,
                "kindLabel": ("新增", "成交", "撤单")[kd],
                "side": ord_side,
                "price": int(self.tick[idx]) / self.price_scale,
                "qty": q,
                "left": running_left,
                "levelQty": level_tot,
                "rank": rank,
                "aggressor": int(self.aggressor[idx]),
            })

        # Compute continuous rank + exact queue-ahead trajectory across order's active lifespan (capped at 50k events)
        traj: list[dict[str, Any]] = []
        active = self.reconstruct_l3_state(first_idx)
        end_scan = min(self.n - 1, max(last_idx, first_idx), first_idx + 50_000)
        # Build quick level totals for rank calculation
        side_totals: dict[int, int] = {}
        queue_ahead = 0
        enter_seq = active[int(oid)][3] if int(oid) in active else first_idx
        for a_oid, (sd, tk, q_r, eseq) in active.items():
            if sd == ord_side and q_r > 0:
                side_totals[tk] = side_totals.get(tk, 0) + q_r
                if tk == ord_tick and eseq < enter_seq:
                    queue_ahead += q_r

        def _calc_rank() -> int:
            if ord_side == BID:
                return 1 + sum(1 for p, v in side_totals.items() if p > ord_tick and v > 0)
            return 1 + sum(1 for p, v in side_totals.items() if p < ord_tick and v > 0)

        def _push_traj(ev_i: int, rem_v: int) -> None:
            traj.append({
                "tsUs": int(self.ts_us[ev_i]),
                "eventIdx": int(ev_i),
                "rank": _calc_rank(),
                "queueAhead": int(max(0, queue_ahead)),
                "remQty": int(max(0, rem_v)),
                "levelQty": int(max(0, side_totals.get(ord_tick, 0))),
            })

        rem_track = active[int(oid)][2] if int(oid) in active else running_left
        _push_traj(first_idx, rem_track)

        # Sample step cap to keep trajectory response compact (< 400 points)
        span_ev = max(1, end_scan - first_idx)
        sample_every = max(1, span_ev // 350)
        last_rank = traj[-1]["rank"]
        last_qa = queue_ahead

        cr = self.cage_releases
        cr_ptr = 0
        cr_len = 0
        if cr is not None and len(cr[0]) > 0:
            cr_ev, cr_oid, cr_sd, cr_tk, cr_qy, cr_sq = cr
            cr_len = len(cr_ev)
            cr_ptr = int(np.searchsorted(cr_ev, first_idx + 1, side="left"))

        for j in range(first_idx + 1, end_scan + 1):
            kd = int(self.kind[j])
            tk = int(self.tick[j])
            q = int(self.qty[j])
            touched = False
            if kd == KIND_ADD and tk > 0:
                sd = int(self.side[j])
                a_oid = int(self.order_id[j])
                if a_oid > 0:
                    active[a_oid] = [sd, tk, q, j]
                    if sd == ord_side:
                        side_totals[tk] = side_totals.get(tk, 0) + q
                        touched = True
            elif kd == KIND_CANCEL:
                a_oid = int(self.order_id[j])
                ent = active.get(a_oid)
                if ent is not None:
                    actual = min(q, ent[2])
                    ent[2] -= actual
                    if ent[0] == ord_side:
                        side_totals[ent[1]] = max(0, side_totals.get(ent[1], 0) - actual)
                        if ent[1] == ord_tick and ent[3] < enter_seq:
                            queue_ahead = max(0, queue_ahead - actual)
                        if a_oid == int(oid):
                            rem_track = max(0, ent[2])
                        touched = True
                    if ent[2] <= 0:
                        del active[a_oid]
            elif kd == KIND_FILL:
                for a_oid in (int(self.buy_id[j]), int(self.sell_id[j])):
                    if a_oid <= 0:
                        continue
                    ent = active.get(a_oid)
                    if ent is not None:
                        actual = min(q, ent[2])
                        ent[2] -= actual
                        if ent[0] == ord_side:
                            side_totals[ent[1]] = max(0, side_totals.get(ent[1], 0) - actual)
                            if ent[1] == ord_tick and ent[3] < enter_seq:
                                queue_ahead = max(0, queue_ahead - actual)
                            if a_oid == int(oid):
                                rem_track = max(0, ent[2])
                            touched = True
                        if ent[2] <= 0:
                            del active[a_oid]

            # Synchronize price-cage releases so rank & queue-ahead never drift on ChiNext/Mainboard
            while cr_ptr < cr_len and int(cr_ev[cr_ptr]) == j:
                c_q = int(cr_qy[cr_ptr])
                c_tk = int(cr_tk[cr_ptr])
                c_sd = int(cr_sd[cr_ptr])
                c_sq = int(cr_sq[cr_ptr])
                c_oid = int(cr_oid[cr_ptr])
                if c_q > 0 and c_tk > 0:
                    active[c_oid] = [c_sd, c_tk, c_q, c_sq]
                    if c_sd == ord_side:
                        side_totals[c_tk] = side_totals.get(c_tk, 0) + c_q
                        if c_tk == ord_tick and c_sq < enter_seq:
                            queue_ahead += c_q
                        touched = True
                cr_ptr += 1

            if touched:
                rk = _calc_rank()
                if rk != last_rank or queue_ahead != last_qa or j == end_scan or (j - first_idx) % sample_every == 0:
                    _push_traj(j, rem_track)
                    last_rank = rk
                    last_qa = queue_ahead

        return {
            "orderId": int(oid),
            "side": ord_side,
            "price": ord_tick / self.price_scale,
            "tick": ord_tick,
            "initQty": init_qty,
            "filledQty": filled_qty,
            "canceledQty": canceled_qty,
            "remainingQty": running_left,
            "startIdx": int(first_idx),
            "endIdx": int(last_idx),
            "startUs": int(self.ts_us[first_idx]),
            "endUs": int(self.ts_us[last_idx]),
            "events": rows,
            "trajectory": traj[:450],
        }

    def price_delta_strip(self, tick: int, start_us: int, end_us: int, max_bins: int = 240) -> dict[str, Any]:
        """Lossless single-price diverging delta strip (+ADD, -FILL, -CANCEL, level contour) for v0.5."""
        i0 = max(0, self.before(start_us) + 1)
        i1 = min(self.n, self.before(end_us) + 1)
        sub_mask = (self.tick[i0:i1] == tick)
        matched = np.nonzero(sub_mask)[0] + i0
        n_m = len(matched)

        # Initial resting level at start_us
        bk0 = self.book_l2_at(i0 - 1, depth=30)
        init_qty = 0
        init_side = 0
        for p, q in bk0["bids"]:
            if p == tick:
                init_qty = q
                init_side = BID
        for p, q in bk0["asks"]:
            if p == tick:
                init_qty = q
                init_side = ASK

        bars: list[dict[str, Any]] = []
        if n_m <= max_bins:
            # 1:1 exact per-event lossless strip!
            for idx in matched:
                j = int(idx)
                kd = int(self.kind[j])
                q = int(self.qty[j])
                lq = max(0, int(self.level_qty[j])) if int(self.level_qty[j]) >= 0 else init_qty
                bars.append({
                    "tsUs": int(self.ts_us[j]),
                    "timeStr": format_session_us(int(self.ts_us[j]), 6, calendar=self.calendar),
                    "eventIdx": j,
                    "orderId": int(self.order_id[j]),
                    "addQty": q if kd == KIND_ADD else 0,
                    "fillQty": q if kd == KIND_FILL else 0,
                    "cancelQty": q if kd == KIND_CANCEL else 0,
                    "levelQty": lq,
                    "side": int(self.side[j]),
                })
                init_qty = lq
            is_lossless = True
        else:
            # Time-binned exact sum diverging deltas
            span = max(1, end_us - start_us)
            step = span / max_bins
            ptr = 0
            cur_lvl = init_qty
            for b in range(max_bins):
                t_a = int(start_us + b * step)
                t_b = int(start_us + (b + 1) * step)
                add_q = fill_q = can_q = 0
                sd_last = init_side
                while ptr < n_m and int(self.ts_us[int(matched[ptr])]) < t_b:
                    j = int(matched[ptr])
                    kd = int(self.kind[j])
                    q = int(self.qty[j])
                    if kd == KIND_ADD:
                        add_q += q
                    elif kd == KIND_FILL:
                        fill_q += q
                    else:
                        can_q += q
                    if int(self.level_qty[j]) >= 0:
                        cur_lvl = int(self.level_qty[j])
                    sd_last = int(self.side[j])
                    ptr += 1
                bars.append({
                    "tsUs": t_b,
                    "timeStr": format_session_us(t_a, 3, calendar=self.calendar),
                    "eventIdx": int(matched[ptr - 1]) if ptr > 0 else i0,
                    "orderId": 0,
                    "addQty": add_q,
                    "fillQty": fill_q,
                    "cancelQty": can_q,
                    "levelQty": cur_lvl,
                    "side": sd_last,
                })
            is_lossless = False

        return {
            "tick": tick,
            "price": tick / self.price_scale,
            "startUs": start_us,
            "endUs": end_us,
            "isLossless": is_lossless,
            "totalEvents": int(n_m),
            "bars": bars,
        }


def build_market_tape(
    stream: RawMergedStream,
    big_qty: int | None = None,
    prev_close_yuan: float | None = None,
    is_st: bool = False,
) -> MarketTape:
    """Build verified MarketTape using Native Rust L3 Core (5M+ events/s)."""
    if not is_rust_available():
        raise RuntimeError(
            "Native Rust core library (libtickatlas_core) not found. "
            "Run `cd bridge/rust_core && cargo build --release`."
        )

    cal = get_calendar(stream.calendar)
    px_scale = float(max(1, int(cal.price_scale)))
    ns = cal.day_buffer_end_s
    n100 = ns * 10
    if big_qty is not None:
        eff_big_qty = big_qty
    elif cal.is_crypto:
        eff_big_qty = cal.qty_scale  # >= 1.0 base asset (e.g. 1.0 BTC ~ $93k)
    elif cal.is_cme:
        eff_big_qty = 40  # >= 40 contracts (~$12M ES / ~$11M GC institutional block)
    elif cal.id == "US_NASDAQ":
        eff_big_qty = 1_000
    else:
        eff_big_qty = BIG_QTY_DEFAULT

    if cal.has_price_limits:
        limit_pct = infer_a_share_limit_pct(stream.symbol, is_st=is_st)
        limit_pct_bps = int(round(limit_pct * 10_000))
        if prev_close_yuan and prev_close_yuan > 0:
            lu_tk = int(round(prev_close_yuan * (1.0 + limit_pct) * px_scale))
            ld_tk = int(round(prev_close_yuan * (1.0 - limit_pct) * px_scale))
        else:
            lu_tk = 0
            ld_tk = 0
        price_cage_bps, cage_mode, cage_min_ticks = infer_a_share_cage_mode(
            stream.symbol, stream.exchange, dataset_date=stream.capabilities.dataset_date
        )
    else:
        limit_pct = 0.0
        limit_pct_bps = 0
        lu_tk = -1
        ld_tk = -1
        price_cage_bps = 0
        cage_mode = 0
        cage_min_ticks = 0

    out = replay_batch_rust(
        stream.ts_us,
        stream.seq,
        stream.raw_kind,
        stream.primary_id,
        stream.secondary_id,
        stream.side,
        stream.tick,
        stream.qty,
        stream.ord_type,
        big_qty=eff_big_qty,
        limit_up_tick=lu_tk,
        limit_down_tick=ld_tk,
        limit_pct_bps=limit_pct_bps,
        price_cage_bps=price_cage_bps,
        cage_mode=cage_mode,
        cage_min_ticks=cage_min_ticks,
        calendar=cal.id,
    )

    ev = out["events"]
    p1 = out["prim1s"]
    p100 = out["prim100ms"]
    dyn = out["dyn"]
    meta = out["meta"]

    audit = stream.audit
    audit.canonical_events = stream.n
    audit.open_auction_events = int(meta.open_auction_events)
    audit.continuous_events = int(meta.continuous_events)
    audit.close_auction_events = int(meta.close_auction_events)
    audit.inferred_aggressor_fills = int(meta.inferred_aggressor_fills)
    audit.missing_aggressor_orders = int(meta.missing_aggressor_orders)
    audit.unmatched_passive_fills = int(meta.unmatched_passive_fills)
    audit.unmatched_cancels = int(meta.unmatched_cancels)
    audit.over_reduced_events = int(meta.over_reduced_events)

    # Reconstruct L2 / L3 checkpoint list views from CSR arrays
    l2_off = dyn["l2_offsets"]
    l2_d = dyn["l2_data"]
    l2_cps = [l2_d[int(l2_off[i]) : int(l2_off[i + 1])] for i in range(len(l2_off) - 1)]

    l3_off = dyn["l3_offsets"]
    l3_cps = [
        L3Checkpoint(
            oids=dyn["l3_oids"][int(l3_off[i]) : int(l3_off[i + 1])],
            sides=dyn["l3_sides"][int(l3_off[i]) : int(l3_off[i + 1])],
            ticks=dyn["l3_ticks"][int(l3_off[i]) : int(l3_off[i + 1])],
            qtys=dyn["l3_qtys"][int(l3_off[i]) : int(l3_off[i + 1])],
            enter_seqs=dyn["l3_seqs"][int(l3_off[i]) : int(l3_off[i + 1])],
        )
        for i in range(len(l3_off) - 1)
    ]

    pyramid = Pyramid1s(
        n_seconds=ns,
        sec_offsets=dyn["pyr_offsets"],
        side=dyn["pyr_side"],
        tick=dyn["pyr_tick"],
        tw_area=dyn["pyr_area"],
        active_us=dyn["pyr_dur"],
        peak_qty=dyn["pyr_peak_q"],
        peak_us=dyn["pyr_peak_t"],
        last_qty=dyn["pyr_last_q"],
        add_qty=dyn["pyr_add_q"],
        fill_qty=dyn["pyr_fill_q"],
        cancel_qty=dyn["pyr_cancel_q"],
    )

    p1_cont = np.zeros(ns, dtype=bool)
    p1_cont[cal.continuous_start_s : cal.close_auction_start_s] = True
    primitives = Primitives1s(
        n_bars=ns,
        ts_us=(np.arange(ns, dtype=np.int64) + 1) * SECOND,
        is_continuous=p1_cont,
        has_trade=p1["has_trade"].astype(bool),
        **{k: v for k, v in p1.items() if k != "has_trade"},
    )

    p100_cont = np.zeros(n100, dtype=bool)
    p100_cont[cal.continuous_start_s * 10 : cal.close_auction_start_s * 10] = True
    primitives_100ms = Primitives100ms(
        n_bars=n100,
        ts_us=(np.arange(n100, dtype=np.int64) + 1) * 100_000,
        is_continuous=p100_cont,
        **p100,
    )

    if cal.has_price_limits and lu_tk == 0 and meta.open_tick > 0:
        lu_tk = int(round(meta.open_tick * (1.0 + limit_pct)))
        ld_tk = int(round(meta.open_tick * (1.0 - limit_pct)))
        audit.warnings.append(
            f"未提供前收盘价 prev_close，涨跌停价暂按开盘首笔成交价推算（±{int(round(limit_pct * 100))}%）；若大幅高/低开，请导入时填入昨收价以保证封单撤单精度"
        )
    elif not cal.has_price_limits:
        lu_tk = 0
        ld_tk = 0

    duck_con = duckdb.connect(":memory:")
    duck_con.register("primitives_1s_view", _dict_to_arrow(primitives.as_dict()))
    duck_con.execute("CREATE TABLE primitives_1s AS SELECT * FROM primitives_1s_view")
    duck_con.unregister("primitives_1s_view")

    stats = {
        "open": meta.open_tick / px_scale,
        "close": meta.close_tick / px_scale,
        "high": meta.high_tick / px_scale,
        "low": meta.low_tick / px_scale,
        "prevClose": round(float(prev_close_yuan), cal.price_decimals) if (prev_close_yuan and prev_close_yuan > 0) else 0.0,
        "limitUp": lu_tk / px_scale,
        "limitDown": ld_tk / px_scale,
        "limitPct": int(round(limit_pct * 100)),
        "totalVol": int(meta.total_vol),
        "buyVol": int(meta.buy_vol),
        "sellVol": int(meta.sell_vol),
        "cvd": int(meta.cvd),
        "fills": int(meta.fills),
        "events": stream.n,
        "bigAdds": len(dyn["big_adds"]),
        "bigCancels": len(dyn["big_cancels"]),
        "farCancels": len(dyn["far_cancels"]),
        "bigQty": int(eff_big_qty),
        "maxLogQty": float(np.log1p(max(10_000, int(meta.max_peak_qty)))),
        "engineBackend": "rust-l3-core",
        "calendar": cal.id,
        "currency": cal.currency,
        "qtyScale": cal.qty_scale,
        "qtyUnit": cal.qty_unit,
        "priceScale": cal.price_scale,
        "priceDecimals": cal.price_decimals,
    }

    return MarketTape(
        symbol=stream.symbol,
        exchange=stream.exchange,
        n=stream.n,
        ts_us=stream.ts_us,
        seq=stream.seq,
        kind=ev["kind"],
        side=ev["side"],
        aggressor=ev["aggressor"],
        tick=ev["tick"],
        qty=ev["qty"],
        buy_id=ev["buy_id"],
        sell_id=ev["sell_id"],
        order_id=ev["order_id"],
        order_left=ev["order_left"],
        level_qty=ev["level_qty"],
        opp_tick=ev["opp_tick"],
        opp_level_qty=ev["opp_level_qty"],
        phase=ev["phase"],
        is_far_cancel=ev["is_far_cancel"],
        traded_cum=ev["traded_cum"],
        cvd_cum=ev["cvd_cum"],
        vwap_pv_cum=ev["vwap_pv_cum"],
        mid_tick=ev["mid_tick"],
        best_bid_tick=ev["best_bid_tick"],
        best_ask_tick=ev["best_ask_tick"],
        best_bid_qty=ev["best_bid_qty"],
        best_ask_qty=ev["best_ask_qty"],
        twap_area=ev["twap_area"],
        twap_covered=ev["twap_covered"],
        l2_checkpoints=l2_cps,
        l3_checkpoints=l3_cps,
        big_adds=dyn["big_adds"],
        big_cancels=dyn["big_cancels"],
        big_fills=dyn["big_fills"],
        far_cancels=dyn["far_cancels"],
        pyramid=pyramid,
        primitives=primitives,
        primitives_100ms=primitives_100ms,
        limit_up_tick=lu_tk,
        limit_down_tick=ld_tk,
        capabilities=stream.capabilities,
        audit=audit,
        stats=stats,
        calendar=cal.id,
        duck=duck_con,
        l3_csr=(dyn["l3_offsets"], dyn["l3_oids"], dyn["l3_sides"], dyn["l3_ticks"], dyn["l3_qtys"], dyn["l3_seqs"]),
        cage_releases=(
            dyn["cage_rel_ev_idx"],
            dyn["cage_rel_oid"],
            dyn["cage_rel_side"],
            dyn["cage_rel_tick"],
            dyn["cage_rel_qty"],
            dyn["cage_rel_enter_seq"],
        ),
    )


def _dict_to_arrow(cols: dict[str, np.ndarray]) -> Any:
    import pyarrow as pa

    return pa.table({k: pa.array(v) for k, v in cols.items()})
