"""True L2/L3 A-share order book replay engine with dual-tier checkpoints,
mergeable 1-second time-price pyramid, far-depth net cancellation filter,
and Level-1 microstructure primitives matrix.
"""

from __future__ import annotations

from bisect import bisect_left, insort
from collections import deque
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
    ORD_BEST_OWN,
    ORD_MARKET,
    UNKNOWN_SIDE,
    DataAuditReport,
    DataCapabilities,
)
from .clock import (
    CLOSE_AUCTION_START_S,
    CONTINUOUS_START_S,
    DAY_BUFFER_END_S,
    PHASE_CLOSE_AUCTION,
    PHASE_CONTINUOUS,
    PHASE_OPEN_AUCTION,
    PHASE_PRE_OPEN,
    SECOND,
    format_session_us,
    session_phase,
)

DEPTH = 10
L2_STRIDE = 256
L3_STRIDE = 4096
BIG_QTY_DEFAULT = 10_000
QUOTE_SHIFT_WINDOW_US = 50_000  # 50 ms strictly causal lookback for quote shifting
QUOTE_SHIFT_TICKS = 3


@dataclass
class Pyramid1s:
    """Compact CSR-indexed per-second mergeable (side, tick) statistics."""

    n_seconds: int
    sec_offsets: np.ndarray     # int32[n_seconds + 1]
    side: np.ndarray            # int8[M]
    tick: np.ndarray            # int32[M]
    tw_area: np.ndarray         # float64[M]  (sum(qty * dt_us))
    active_us: np.ndarray       # int32[M]    (<= 1_000_000)
    peak_qty: np.ndarray        # int64[M]
    peak_us: np.ndarray         # int64[M]
    last_qty: np.ndarray        # int64[M]
    add_qty: np.ndarray         # int64[M]
    fill_qty: np.ndarray        # int64[M]
    cancel_qty: np.ndarray      # int64[M]


@dataclass
class Primitives1s:
    """1-second aligned Level-1 microstructure feature columns (length = DAY_BUFFER_END_S)."""

    n_bars: int
    ts_us: np.ndarray           # int64[n_bars] bar close timestamp (sec+1)*SECOND
    is_continuous: np.ndarray   # bool[n_bars]
    has_trade: np.ndarray       # bool[n_bars]
    m4_open: np.ndarray         # float64[n_bars] (Yuan)
    m4_high: np.ndarray         # float64[n_bars]
    m4_low: np.ndarray          # float64[n_bars]
    m4_close: np.ndarray        # float64[n_bars]
    mid: np.ndarray             # float64[n_bars] (Yuan)
    micro_price: np.ndarray     # float64[n_bars] (Yuan)
    spread: np.ndarray          # float64[n_bars] (Yuan)
    vwap: np.ndarray            # float64[n_bars] (Yuan)
    twap: np.ndarray            # float64[n_bars] (Yuan)
    bid1_px: np.ndarray         # float64[n_bars] (Yuan)
    ask1_px: np.ndarray         # float64[n_bars] (Yuan)
    bid1_qty: np.ndarray        # float64[n_bars]
    ask1_qty: np.ndarray        # float64[n_bars]
    bid5_qty: np.ndarray        # float64[n_bars]
    ask5_qty: np.ndarray        # float64[n_bars]
    bid10_qty: np.ndarray       # float64[n_bars]
    ask10_qty: np.ndarray       # float64[n_bars]
    buy_vol: np.ndarray         # float64[n_bars] (aggressive buy)
    sell_vol: np.ndarray        # float64[n_bars] (aggressive sell)
    auction_vol: np.ndarray     # float64[n_bars]
    total_vol: np.ndarray       # float64[n_bars]
    cvd: np.ndarray             # float64[n_bars] (cumulative buy_vol - sell_vol)
    add_bid_vol: np.ndarray     # float64[n_bars]
    add_ask_vol: np.ndarray     # float64[n_bars]
    cancel_bid_vol: np.ndarray  # float64[n_bars]
    cancel_ask_vol: np.ndarray  # float64[n_bars]
    cancel_vol: np.ndarray      # float64[n_bars]
    ofi_1: np.ndarray           # float64[n_bars] Cont-Kukanov-Stoikov Level-1 OFI
    ofi_5: np.ndarray           # float64[n_bars]
    depth_imb_1: np.ndarray     # float64[n_bars]
    depth_imb_5: np.ndarray     # float64[n_bars]
    depth_imb_10: np.ndarray    # float64[n_bars]
    absorb_ratio: np.ndarray    # float64[n_bars]
    far_cancel_ask: np.ndarray  # float64[n_bars] (>Ask10 net cancel, quote-shift filtered)
    far_cancel_bid: np.ndarray  # float64[n_bars] (<Bid10 net cancel, quote-shift filtered)
    event_count: np.ndarray     # int32[n_bars]
    event_end_idx: np.ndarray   # int32[n_bars]   (exclusive stop index in tape)

    def as_dict(self) -> dict[str, np.ndarray]:
        return {
            "ts_us": self.ts_us,
            "mid": self.mid,
            "micro_price": self.micro_price,
            "spread": self.spread,
            "vwap": self.vwap,
            "twap": self.twap,
            "m4_open": self.m4_open,
            "m4_high": self.m4_high,
            "m4_low": self.m4_low,
            "m4_close": self.m4_close,
            "bid1_px": self.bid1_px,
            "ask1_px": self.ask1_px,
            "bid1_qty": self.bid1_qty,
            "ask1_qty": self.ask1_qty,
            "bid5_qty": self.bid5_qty,
            "ask5_qty": self.ask5_qty,
            "bid10_qty": self.bid10_qty,
            "ask10_qty": self.ask10_qty,
            "buy_vol": self.buy_vol,
            "sell_vol": self.sell_vol,
            "total_vol": self.total_vol,
            "cvd": self.cvd,
            "add_bid_vol": self.add_bid_vol,
            "add_ask_vol": self.add_ask_vol,
            "cancel_bid_vol": self.cancel_bid_vol,
            "cancel_ask_vol": self.cancel_ask_vol,
            "cancel_vol": self.cancel_vol,
            "ofi_1": self.ofi_1,
            "ofi_5": self.ofi_5,
            "depth_imb_1": self.depth_imb_1,
            "depth_imb_5": self.depth_imb_5,
            "depth_imb_10": self.depth_imb_10,
            "absorb_ratio": self.absorb_ratio,
            "far_cancel_ask": self.far_cancel_ask,
            "far_cancel_bid": self.far_cancel_bid,
            "event_count": self.event_count.astype(np.float64),
        }


@dataclass
class L3Checkpoint:
    oids: np.ndarray        # int64[k]
    sides: np.ndarray       # int8[k]
    ticks: np.ndarray       # int32[k]
    qtys: np.ndarray        # int64[k]
    enter_seqs: np.ndarray  # int32[k]


@dataclass
class MarketTape:
    """In-memory columnar Level-2/L3 market tape built from A-share dual-table or MBO streams."""

    symbol: str
    exchange: str
    n: int
    ts_us: np.ndarray           # int64[n]
    seq: np.ndarray             # int64[n]
    kind: np.ndarray            # uint8[n]  0=ADD, 1=FILL, 2=CANCEL
    side: np.ndarray            # int8[n]   order side (ADD/CANCEL) or passive side (FILL)
    aggressor: np.ndarray       # int8[n]   +1=Buy, -1=Sell, 0=Auction/None
    tick: np.ndarray            # int32[n]  integer cents
    qty: np.ndarray             # int64[n]
    buy_id: np.ndarray          # int64[n]  (order_id for ADD/CANCEL if bid; buyer oid for FILL)
    sell_id: np.ndarray         # int64[n]  (order_id for ADD/CANCEL if ask; seller oid for FILL)
    order_id: np.ndarray        # int64[n]  primary tracked order_id (passive side on FILL)
    order_left: np.ndarray      # int64[n]  remaining qty of primary order_id after event
    level_qty: np.ndarray       # int64[n]  remaining total qty at (side, tick) after event (-1 = unchanged)
    opp_tick: np.ndarray        # int32[n]  secondary side tick if FILL reduced both sides
    opp_level_qty: np.ndarray   # int64[n]  secondary side post-level qty (-1 = unchanged)
    phase: np.ndarray           # uint8[n]  0=open_auc, 1=pre_open, 2=cont, 3=close_auc
    is_far_cancel: np.ndarray   # uint8[n]  1 if cancel outside top 10
    # Prefix arrays
    traded_cum: np.ndarray      # int64[n + 1]
    cvd_cum: np.ndarray         # int64[n + 1]
    vwap_pv_cum: np.ndarray     # float64[n + 1] (tick * qty)
    mid_tick: np.ndarray        # float64[n] (0 if one-sided)
    best_bid_tick: np.ndarray   # int32[n]
    best_ask_tick: np.ndarray   # int32[n]
    twap_area: np.ndarray       # float64[n]
    twap_covered: np.ndarray    # float64[n]
    # Indexes & checkpoints
    l2_checkpoints: list[np.ndarray]  # int64 pairs [tick*side, qty]
    l3_checkpoints: list[L3Checkpoint]
    big_adds: np.ndarray        # int32[]
    big_cancels: np.ndarray     # int32[]
    big_fills: np.ndarray       # int32[]
    far_cancels: np.ndarray     # int32[]
    pyramid: Pyramid1s
    primitives: Primitives1s
    capabilities: DataCapabilities
    audit: DataAuditReport
    stats: dict[str, Any]
    order_events: dict[int, list[int]] = field(repr=False)
    duck: duckdb.DuckDBPyConnection | None = field(default=None, repr=False)

    def before(self, exclusive_us: int) -> int:
        return int(np.searchsorted(self.ts_us, exclusive_us, side="left")) - 1

    def after(self, inclusive_us: int) -> int:
        return int(np.searchsorted(self.ts_us, inclusive_us, side="right"))

    def twap_at(self, t_us: int) -> float:
        i = self.before(t_us)
        if i < 0:
            return float("nan")
        mid = self.mid_tick[i]
        elapsed = (t_us - int(self.ts_us[i])) if mid > 0 else 0.0
        cov = self.twap_covered[i] + elapsed
        if cov <= 0:
            return float("nan")
        return float((self.twap_area[i] + mid * elapsed) / cov) / 100.0

    def vwap_at(self, idx_exclusive: int) -> float:
        if idx_exclusive <= 0:
            return float("nan")
        vol = int(self.traded_cum[idx_exclusive])
        if vol <= 0:
            return float("nan")
        return float(self.vwap_pv_cum[idx_exclusive] / vol) / 100.0

    def book_l2_at(self, event_idx: int, depth: int = DEPTH) -> dict[str, list[list[int]]]:
        """Reconstruct exact top-N L2 order book immediately AFTER event_idx."""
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
        return {
            "bids": [[p, q] for p, q in top_bids],
            "asks": [[p, q] for p, q in top_asks],
        }

    def _reconstruct_l3_state(self, event_idx: int) -> dict[int, list[int]]:
        """Reconstruct exact active order map {oid: [side, tick, rem_qty, enter_seq]} AFTER event_idx."""
        if event_idx < 0 or self.n == 0:
            return {}
        idx = min(event_idx, self.n - 1)
        k = idx // L3_STRIDE
        cp = self.l3_checkpoints[k]
        active: dict[int, list[int]] = {}
        oids = cp.oids
        sides = cp.sides
        ticks = cp.ticks
        qtys = cp.qtys
        seqs = cp.enter_seqs
        for m in range(len(oids)):
            active[int(oids[m])] = [int(sides[m]), int(ticks[m]), int(qtys[m]), int(seqs[m])]

        kinds = self.kind
        e_sides = self.side
        e_ticks = self.tick
        e_qtys = self.qty
        e_buy = self.buy_id
        e_sell = self.sell_id
        e_oid = self.order_id

        for j in range(k * L3_STRIDE, idx + 1):
            kd = int(kinds[j])
            tk = int(e_ticks[j])
            q = int(e_qtys[j])
            if kd == KIND_ADD:
                if tk <= 0:
                    continue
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
                bid_oid = int(e_buy[j])
                if bid_oid > 0:
                    ent = active.get(bid_oid)
                    if ent is not None:
                        ent[2] -= q
                        if ent[2] <= 0:
                            del active[bid_oid]
                ask_oid = int(e_sell[j])
                if ask_oid > 0:
                    ent = active.get(ask_oid)
                    if ent is not None:
                        ent[2] -= q
                        if ent[2] <= 0:
                            del active[ask_oid]
        return active

    def book_l3_at(
        self,
        event_idx: int,
        prev_event_idx: int | None = None,
        depth: int = DEPTH,
        max_bricks_per_level: int = 16,
    ) -> dict[str, Any]:
        """Exact L3 FIFO queue bricks + previous-frame ghost diff for top-N bids & asks."""
        active = self._reconstruct_l3_state(event_idx)
        prev_active = self._reconstruct_l3_state(prev_event_idx) if prev_event_idx is not None and prev_event_idx >= 0 else None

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
                orders = sorted(groups[tk], key=lambda x: x[0])  # strict FIFO by enter_seq
                tot = totals[tk]
                prev_q = prev_totals.get(tk, tot if prev_active is None else 0)
                bricks: list[dict[str, Any]] = []
                if len(orders) <= max_bricks_per_level:
                    for pos, (eseq, oid, q) in enumerate(orders, start=1):
                        bricks.append({
                            "orderId": oid,
                            "qty": q,
                            "rank": pos,
                            "enterTime": format_session_us(int(self.ts_us[eseq]), 3),
                            "isBig": q >= max(500, tot * 0.28),
                            "isAggregated": False,
                        })
                else:
                    # Keep head orders + aggregate tail cleanly so DOM stays fast
                    head = orders[: max_bricks_per_level - 1]
                    tail = orders[max_bricks_per_level - 1 :]
                    for pos, (eseq, oid, q) in enumerate(head, start=1):
                        bricks.append({
                            "orderId": oid,
                            "qty": q,
                            "rank": pos,
                            "enterTime": format_session_us(int(self.ts_us[eseq]), 3),
                            "isBig": q >= max(500, tot * 0.28),
                            "isAggregated": False,
                        })
                    bricks.append({
                        "orderId": 0,
                        "qty": sum(x[2] for x in tail),
                        "rank": max_bricks_per_level,
                        "orderCount": len(tail),
                        "enterTime": format_session_us(int(self.ts_us[tail[0][0]]), 3),
                        "isBig": False,
                        "isAggregated": True,
                    })
                rows.append({
                    "level": rank,
                    "tick": tk,
                    "price": tk / 100.0,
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
            "timeStr": format_session_us(t_us, 6),
            "phase": int(self.phase[min(max(0, event_idx), self.n - 1)]) if self.n else 0,
            "bids": bids,
            "asks": asks,
            "bidTotal": sum(r["qty"] for r in bids),
            "askTotal": sum(r["qty"] for r in asks),
            "spread": (spread_ticks / 100.0) if spread_ticks is not None else None,
            "mid": ((best_ask + best_bid) / 200.0) if (best_ask > 0 and best_bid > 0) else None,
            "farCancelAsk": float(self.primitives.far_cancel_ask[sec]),
            "farCancelBid": float(self.primitives.far_cancel_bid[sec]),
        }

    def order_lifecycle(self, oid: int) -> dict[str, Any] | None:
        """Full order lifecycle + rank trajectory across the order's active lifespan."""
        idxs = self.order_events.get(int(oid))
        if not idxs:
            return None
        first_idx = idxs[0]
        last_idx = idxs[-1]

        # Determine this order's side and price from its ADD (or first appearance)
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

            # Compute exact rank immediately after this event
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
                "timeStr": format_session_us(int(self.ts_us[idx]), 6),
                "kind": kd,
                "kindLabel": ("新增", "成交", "撤单")[kd],
                "side": ord_side,
                "price": int(self.tick[idx]) / 100.0,
                "qty": q,
                "left": running_left,
                "levelQty": level_tot,
                "rank": rank,
                "aggressor": int(self.aggressor[idx]),
            })

        return {
            "orderId": int(oid),
            "side": ord_side,
            "price": ord_tick / 100.0,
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
        }


def build_market_tape(stream: RawMergedStream, big_qty: int = BIG_QTY_DEFAULT) -> MarketTape:
    """Single-pass deterministic L2/L3 state machine replay over RawMergedStream."""
    n = stream.n
    audit = stream.audit

    ts_us = np.empty(n, dtype=np.int64)
    seq = np.empty(n, dtype=np.int64)
    kind = np.empty(n, dtype=np.uint8)
    side = np.empty(n, dtype=np.int8)
    aggressor = np.empty(n, dtype=np.int8)
    tick = np.empty(n, dtype=np.int32)
    qty = np.empty(n, dtype=np.int64)
    buy_id = np.empty(n, dtype=np.int64)
    sell_id = np.empty(n, dtype=np.int64)
    order_id = np.empty(n, dtype=np.int64)
    order_left = np.empty(n, dtype=np.int64)
    level_qty = np.full(n, -1, dtype=np.int64)
    opp_tick = np.zeros(n, dtype=np.int32)
    opp_level_qty = np.full(n, -1, dtype=np.int64)
    phase = np.empty(n, dtype=np.uint8)
    is_far_cancel = np.zeros(n, dtype=np.uint8)

    traded_cum = np.zeros(n + 1, dtype=np.int64)
    cvd_cum = np.zeros(n + 1, dtype=np.int64)
    vwap_pv_cum = np.zeros(n + 1, dtype=np.float64)
    mid_tick = np.zeros(n, dtype=np.float64)
    best_bid_tick = np.zeros(n, dtype=np.int32)
    best_ask_tick = np.zeros(n, dtype=np.int32)
    twap_area = np.zeros(n, dtype=np.float64)
    twap_covered = np.zeros(n, dtype=np.float64)

    # Active book structures
    active_orders: dict[int, list[int]] = {}  # oid -> [side, tick, rem_qty, enter_seq]
    bid_levels: dict[int, int] = {}           # tick -> total qty
    ask_levels: dict[int, int] = {}
    bid_prices: list[int] = []                # ascending (best bid is bid_prices[-1])
    ask_prices: list[int] = []                # ascending (best ask is ask_prices[0])

    order_events: dict[int, list[int]] = {}
    l2_checkpoints: list[np.ndarray] = []
    l3_checkpoints: list[L3Checkpoint] = []
    big_adds: list[int] = []
    big_cancels: list[int] = []
    big_fills: list[int] = []
    far_cancels: list[int] = []

    # Strictly causal far-depth add buffer for quote-shifting filter
    recent_far_adds_bid: deque[tuple[int, int, int]] = deque()  # (ts_us, tick, rem_qty)
    recent_far_adds_ask: deque[tuple[int, int, int]] = deque()

    # Per-second mergeable pyramid builders
    n_secs = DAY_BUFFER_END_S
    cur_sec = 0
    # Active per-second cell map: (side, tick) -> [area, active_us, last_t, peak_q, peak_t, last_q, add_q, fill_q, cancel_q]
    sec_cells: dict[tuple[int, int], list[Any]] = {}
    pyr_offsets = np.zeros(n_secs + 1, dtype=np.int32)
    pyr_side_list: list[int] = []
    pyr_tick_list: list[int] = []
    pyr_area_list: list[float] = []
    pyr_dur_list: list[int] = []
    pyr_peak_q_list: list[int] = []
    pyr_peak_t_list: list[int] = []
    pyr_last_q_list: list[int] = []
    pyr_add_q_list: list[int] = []
    pyr_fill_q_list: list[int] = []
    pyr_cancel_q_list: list[int] = []

    # Per-second Level-1 primitives
    p_ts_us = (np.arange(n_secs, dtype=np.int64) + 1) * SECOND
    p_is_cont = np.zeros(n_secs, dtype=bool)
    p_is_cont[CONTINUOUS_START_S:CLOSE_AUCTION_START_S] = True
    p_has_trade = np.zeros(n_secs, dtype=bool)
    p_m4_open = np.zeros(n_secs, dtype=np.float64)
    p_m4_high = np.zeros(n_secs, dtype=np.float64)
    p_m4_low = np.zeros(n_secs, dtype=np.float64)
    p_m4_close = np.zeros(n_secs, dtype=np.float64)
    p_mid = np.zeros(n_secs, dtype=np.float64)
    p_micro = np.zeros(n_secs, dtype=np.float64)
    p_spread = np.zeros(n_secs, dtype=np.float64)
    p_vwap = np.zeros(n_secs, dtype=np.float64)
    p_twap = np.zeros(n_secs, dtype=np.float64)
    p_bid1_px = np.zeros(n_secs, dtype=np.float64)
    p_ask1_px = np.zeros(n_secs, dtype=np.float64)
    p_bid1_qty = np.zeros(n_secs, dtype=np.float64)
    p_ask1_qty = np.zeros(n_secs, dtype=np.float64)
    p_bid5_qty = np.zeros(n_secs, dtype=np.float64)
    p_ask5_qty = np.zeros(n_secs, dtype=np.float64)
    p_bid10_qty = np.zeros(n_secs, dtype=np.float64)
    p_ask10_qty = np.zeros(n_secs, dtype=np.float64)
    p_buy_vol = np.zeros(n_secs, dtype=np.float64)
    p_sell_vol = np.zeros(n_secs, dtype=np.float64)
    p_auc_vol = np.zeros(n_secs, dtype=np.float64)
    p_tot_vol = np.zeros(n_secs, dtype=np.float64)
    p_cvd = np.zeros(n_secs, dtype=np.float64)
    p_add_bid = np.zeros(n_secs, dtype=np.float64)
    p_add_ask = np.zeros(n_secs, dtype=np.float64)
    p_can_bid = np.zeros(n_secs, dtype=np.float64)
    p_can_ask = np.zeros(n_secs, dtype=np.float64)
    p_can_tot = np.zeros(n_secs, dtype=np.float64)
    p_ofi1 = np.zeros(n_secs, dtype=np.float64)
    p_ofi5 = np.zeros(n_secs, dtype=np.float64)
    p_imb1 = np.zeros(n_secs, dtype=np.float64)
    p_imb5 = np.zeros(n_secs, dtype=np.float64)
    p_imb10 = np.zeros(n_secs, dtype=np.float64)
    p_absorb = np.zeros(n_secs, dtype=np.float64)
    p_far_ask = np.zeros(n_secs, dtype=np.float64)
    p_far_bid = np.zeros(n_secs, dtype=np.float64)
    p_ev_cnt = np.zeros(n_secs, dtype=np.int32)
    p_ev_end = np.zeros(n_secs, dtype=np.int32)

    # Running day stats
    st_open = 0
    st_close = 0
    st_high = 0
    st_low = 0
    st_total_vol = 0
    st_buy_vol = 0
    st_sell_vol = 0
    st_fills = 0
    st_cvd = 0
    st_pv = 0.0
    last_close_px = 0.0
    prev_b1_px = 0
    prev_b1_q = 0
    prev_a1_px = 0
    prev_a1_q = 0
    prev_b5_q = 0
    prev_a5_q = 0

    def _set_level(sd: int, tk: int, new_q: int) -> None:
        levels = bid_levels if sd == BID else ask_levels
        prices = bid_prices if sd == BID else ask_prices
        if new_q <= 0:
            if tk in levels:
                del levels[tk]
                pos = bisect_left(prices, tk)
                if pos < len(prices) and prices[pos] == tk:
                    prices.pop(pos)
        else:
            if tk not in levels:
                insort(prices, tk)
            levels[tk] = new_q

    def _level_rank_0based(sd: int, tk: int) -> int:
        prices = bid_prices if sd == BID else ask_prices
        if not prices:
            return 0
        if sd == BID:
            # bid_prices ascending -> best bid is at end
            pos = bisect_left(prices, tk)
            if pos < len(prices) and prices[pos] == tk:
                return len(prices) - 1 - pos
            return len(prices) - pos
        pos = bisect_left(prices, tk)
        return pos

    def _touch_cell(sd: int, tk: int, t: int, old_q: int, new_q: int, ev_kind: int, delta_q: int) -> None:
        sec_start = cur_sec * SECOND
        key = (sd, tk)
        cell = sec_cells.get(key)
        if cell is None:
            dt = t - sec_start
            area = old_q * dt if old_q > 0 else 0.0
            dur = dt if old_q > 0 else 0
            pk_q = old_q
            pk_t = sec_start
            cell = [area, dur, t, pk_q, pk_t, new_q, 0, 0, 0]
            sec_cells[key] = cell
        else:
            dt = t - cell[2]
            if dt > 0 and cell[5] > 0:
                cell[0] += cell[5] * dt
                cell[1] += dt
            cell[2] = t
            cell[5] = new_q
        if new_q > cell[3]:
            cell[3] = new_q
            cell[4] = t
        if ev_kind == KIND_ADD:
            cell[6] += delta_q
        elif ev_kind == KIND_FILL:
            cell[7] += delta_q
        elif ev_kind == KIND_CANCEL:
            cell[8] += delta_q

    def _filter_quote_shift(sd: int, tk: int, t: int, q: int) -> int:
        buf = recent_far_adds_bid if sd == BID else recent_far_adds_ask
        cutoff = t - QUOTE_SHIFT_WINDOW_US
        while buf and buf[0][0] < cutoff:
            buf.popleft()
        rem = q
        for item_idx in range(len(buf)):
            at_t, at_tk, at_q = buf[item_idx]
            if at_q > 0 and abs(at_tk - tk) <= QUOTE_SHIFT_TICKS:
                used = min(rem, at_q)
                rem -= used
                buf[item_idx] = (at_t, at_tk, at_q - used)
                if rem == 0:
                    break
        return rem

    def _record_far_add(sd: int, tk: int, t: int, q: int) -> None:
        buf = recent_far_adds_bid if sd == BID else recent_far_adds_ask
        cutoff = t - QUOTE_SHIFT_WINDOW_US
        while buf and buf[0][0] < cutoff:
            buf.popleft()
        buf.append((t, tk, q))

    def _flush_seconds(stop_sec: int, ev_idx: int) -> None:
        nonlocal cur_sec, prev_b1_px, prev_b1_q, prev_a1_px, prev_a1_q, prev_b5_q, prev_a5_q
        while cur_sec < stop_sec:
            sec_start = cur_sec * SECOND
            sec_end = (cur_sec + 1) * SECOND

            # Finalize cells that were touched during this second + untouched active top-30 levels
            for sd, levels, prices in ((BID, bid_levels, bid_prices), (ASK, ask_levels, ask_prices)):
                # Only persist top 25 levels per side if untouched, plus all touched levels
                if sd == BID:
                    keep = prices[-25:] if len(prices) > 25 else prices
                else:
                    keep = prices[:25] if len(prices) > 25 else prices
                for tk in keep:
                    key = (sd, tk)
                    if key not in sec_cells:
                        q_now = levels[tk]
                        sec_cells[key] = [float(q_now) * SECOND, SECOND, sec_end, q_now, sec_start, q_now, 0, 0, 0]

            for (sd, tk), c in sec_cells.items():
                dt = sec_end - c[2]
                if dt > 0 and c[5] > 0:
                    c[0] += c[5] * dt
                    c[1] += dt
                pyr_side_list.append(sd)
                pyr_tick_list.append(tk)
                pyr_area_list.append(c[0])
                pyr_dur_list.append(int(c[1]))
                pyr_peak_q_list.append(int(c[3]))
                pyr_peak_t_list.append(int(c[4]))
                pyr_last_q_list.append(int(c[5]))
                pyr_add_q_list.append(int(c[6]))
                pyr_fill_q_list.append(int(c[7]))
                pyr_cancel_q_list.append(int(c[8]))

            sec_cells.clear()
            pyr_offsets[cur_sec + 1] = len(pyr_tick_list)

            # Finalize 1s primitives
            b1_px = bid_prices[-1] if bid_prices else 0
            a1_px = ask_prices[0] if ask_prices else 0
            b1_q = bid_levels[b1_px] if b1_px else 0
            a1_q = ask_levels[a1_px] if a1_px else 0
            b5_q = sum(bid_levels[p] for p in bid_prices[-5:]) if bid_prices else 0
            a5_q = sum(ask_levels[p] for p in ask_prices[:5]) if ask_prices else 0
            b10_q = sum(bid_levels[p] for p in bid_prices[-10:]) if bid_prices else 0
            a10_q = sum(ask_levels[p] for p in ask_prices[:10]) if ask_prices else 0

            p_bid1_px[cur_sec] = b1_px / 100.0
            p_ask1_px[cur_sec] = a1_px / 100.0
            p_bid1_qty[cur_sec] = b1_q
            p_ask1_qty[cur_sec] = a1_q
            p_bid5_qty[cur_sec] = b5_q
            p_ask5_qty[cur_sec] = a5_q
            p_bid10_qty[cur_sec] = b10_q
            p_ask10_qty[cur_sec] = a10_q

            if b1_px > 0 and a1_px > 0:
                m_px = (b1_px + a1_px) / 200.0
                p_mid[cur_sec] = m_px
                p_spread[cur_sec] = (a1_px - b1_px) / 100.0
                tot1 = b1_q + a1_q
                p_micro[cur_sec] = ((b1_px * a1_q + a1_px * b1_q) / tot1) / 100.0 if tot1 > 0 else m_px
            elif b1_px > 0:
                p_mid[cur_sec] = b1_px / 100.0
                p_micro[cur_sec] = b1_px / 100.0
            elif a1_px > 0:
                p_mid[cur_sec] = a1_px / 100.0
                p_micro[cur_sec] = a1_px / 100.0

            # M4 fallback to last trade or mid if no trade happened in this second
            if not p_has_trade[cur_sec]:
                ref_px = last_close_px if last_close_px > 0 else p_mid[cur_sec]
                p_m4_open[cur_sec] = ref_px
                p_m4_high[cur_sec] = ref_px
                p_m4_low[cur_sec] = ref_px
                p_m4_close[cur_sec] = ref_px

            # Cont-Kukanov-Stoikov Level-1 OFI
            ofi1 = 0.0
            if prev_b1_px > 0 and b1_px > 0:
                if b1_px > prev_b1_px:
                    ofi1 += b1_q
                elif b1_px == prev_b1_px:
                    ofi1 += b1_q - prev_b1_q
                else:
                    ofi1 -= prev_b1_q
            if prev_a1_px > 0 and a1_px > 0:
                if a1_px < prev_a1_px:
                    ofi1 -= a1_q
                elif a1_px == prev_a1_px:
                    ofi1 -= a1_q - prev_a1_q
                else:
                    ofi1 += prev_a1_q
            p_ofi1[cur_sec] = ofi1
            p_ofi5[cur_sec] = (b5_q - prev_b5_q) - (a5_q - prev_a5_q)
            prev_b1_px, prev_b1_q = b1_px, b1_q
            prev_a1_px, prev_a1_q = a1_px, a1_q
            prev_b5_q, prev_a5_q = b5_q, a5_q

            p_imb1[cur_sec] = (b1_q - a1_q) / (b1_q + a1_q) if (b1_q + a1_q) > 0 else 0.0
            p_imb5[cur_sec] = (b5_q - a5_q) / (b5_q + a5_q) if (b5_q + a5_q) > 0 else 0.0
            p_imb10[cur_sec] = (b10_q - a10_q) / (b10_q + a10_q) if (b10_q + a10_q) > 0 else 0.0

            p_cvd[cur_sec] = st_cvd
            p_vwap[cur_sec] = (st_pv / st_total_vol) / 100.0 if st_total_vol > 0 else p_mid[cur_sec]

            # Exact TWAP at end of second
            if ev_idx > 0:
                last_mid = mid_tick[ev_idx - 1]
                dt_tw = (sec_end - int(ts_us[ev_idx - 1])) if last_mid > 0 else 0.0
                cov = twap_covered[ev_idx - 1] + dt_tw
                p_twap[cur_sec] = ((twap_area[ev_idx - 1] + last_mid * dt_tw) / cov) / 100.0 if cov > 0 else p_mid[cur_sec]
            else:
                p_twap[cur_sec] = p_mid[cur_sec]

            # Hidden liquidity absorption proxy for this second:
            # buy_vol / (ask1_qty + 1) - sell_vol / (bid1_qty + 1)
            buy_abs = p_buy_vol[cur_sec] / (a1_q + 1.0) if p_buy_vol[cur_sec] > 0 else 0.0
            sell_abs = p_sell_vol[cur_sec] / (b1_q + 1.0) if p_sell_vol[cur_sec] > 0 else 0.0
            p_absorb[cur_sec] = buy_abs - sell_abs
            p_ev_end[cur_sec] = ev_idx
            cur_sec += 1

    # Main deterministic single-pass replay
    r_ts = stream.ts_us
    r_seq = stream.seq
    r_kind = stream.raw_kind
    r_pid = stream.primary_id
    r_sid = stream.secondary_id
    r_side = stream.side
    r_tick = stream.tick
    r_qty = stream.qty
    r_ot = stream.ord_type

    out_i = 0
    for src_i in range(n):
        t = int(r_ts[src_i])
        sq = int(r_seq[src_i])
        kd = int(r_kind[src_i])
        pid = int(r_pid[src_i])
        sid = int(r_sid[src_i])
        sd = int(r_side[src_i])
        tk = int(r_tick[src_i])
        q = int(r_qty[src_i])
        ot = int(r_ot[src_i])

        sec = min(n_secs - 1, max(0, t // SECOND))
        if sec > cur_sec:
            _flush_seconds(sec, out_i)

        # Save L2 checkpoint BEFORE event out_i
        if out_i % L2_STRIDE == 0:
            snap_vals: list[int] = []
            for p_k, q_v in bid_levels.items():
                snap_vals.append(p_k)
                snap_vals.append(q_v)
            for p_k, q_v in ask_levels.items():
                snap_vals.append(-p_k)
                snap_vals.append(q_v)
            l2_checkpoints.append(np.array(snap_vals, dtype=np.int64))

        # Save sparse L3 checkpoint BEFORE event out_i
        if out_i % L3_STRIDE == 0:
            m_act = len(active_orders)
            c_oids = np.empty(m_act, dtype=np.int64)
            c_sides = np.empty(m_act, dtype=np.int8)
            c_ticks = np.empty(m_act, dtype=np.int32)
            c_qtys = np.empty(m_act, dtype=np.int64)
            c_seqs = np.empty(m_act, dtype=np.int32)
            for m_idx, (a_oid, ent) in enumerate(active_orders.items()):
                c_oids[m_idx] = a_oid
                c_sides[m_idx] = ent[0]
                c_ticks[m_idx] = ent[1]
                c_qtys[m_idx] = ent[2]
                c_seqs[m_idx] = ent[3]
            l3_checkpoints.append(L3Checkpoint(c_oids, c_sides, c_ticks, c_qtys, c_seqs))

        ph = session_phase(t)
        if ph == PHASE_OPEN_AUCTION or ph == PHASE_PRE_OPEN:
            audit.open_auction_events += 1
        elif ph == PHASE_CONTINUOUS:
            audit.continuous_events += 1
        else:
            audit.close_auction_events += 1

        ev_side = sd
        ev_agg = UNKNOWN_SIDE
        ev_oid = pid
        ev_bid_id = 0
        ev_ask_id = 0
        ev_left = 0
        ev_lvl_qty = -1
        ev_opp_tick = 0
        ev_opp_lvl_qty = -1
        far_flag = 0

        if kd == KIND_ADD:
            if ot == ORD_BEST_OWN and tk <= 0:
                if sd == BID and bid_prices:
                    tk = bid_prices[-1]
                elif sd == ASK and ask_prices:
                    tk = ask_prices[0]
            if ot == ORD_MARKET or tk <= 0 or sd == UNKNOWN_SIDE:
                # Market order does not rest at price 0; still record event cleanly
                ev_oid = pid
                ev_bid_id = pid if sd == BID else 0
                ev_ask_id = pid if sd == ASK else 0
                ev_left = 0
                ev_lvl_qty = -1
            else:
                levels = bid_levels if sd == BID else ask_levels
                old_q = levels.get(tk, 0)
                new_q = old_q + q
                active_orders[pid] = [sd, tk, q, out_i]
                _set_level(sd, tk, new_q)
                _touch_cell(sd, tk, t, old_q, new_q, KIND_ADD, q)
                if _level_rank_0based(sd, tk) >= DEPTH:
                    _record_far_add(sd, tk, t, q)
                ev_oid = pid
                ev_bid_id = pid if sd == BID else 0
                ev_ask_id = pid if sd == ASK else 0
                ev_left = q
                ev_lvl_qty = new_q
                order_events.setdefault(pid, []).append(out_i)
                if sd == BID:
                    p_add_bid[cur_sec] += q
                else:
                    p_add_ask[cur_sec] += q
                if q >= big_qty:
                    big_adds.append(out_i)

        elif kd == KIND_CANCEL:
            ent = active_orders.get(pid)
            if ent is None:
                audit.unmatched_cancels += 1
                ev_oid = pid
                ev_left = 0
                ev_lvl_qty = -1
            else:
                ev_side = ent[0]
                tk = ent[1]
                levels = bid_levels if ev_side == BID else ask_levels
                rank0 = _level_rank_0based(ev_side, tk)
                old_q = levels.get(tk, 0)
                actual_q = min(q, ent[2])
                if q > ent[2]:
                    audit.over_reduced_events += 1
                ent[2] -= actual_q
                if ent[2] <= 0:
                    del active_orders[pid]
                    ev_left = 0
                else:
                    ev_left = ent[2]
                new_q = max(0, old_q - actual_q)
                _set_level(ev_side, tk, new_q)
                _touch_cell(ev_side, tk, t, old_q, new_q, KIND_CANCEL, actual_q)
                ev_oid = pid
                ev_bid_id = pid if ev_side == BID else 0
                ev_ask_id = pid if ev_side == ASK else 0
                ev_lvl_qty = new_q
                order_events.setdefault(pid, []).append(out_i)
                if ev_side == BID:
                    p_can_bid[cur_sec] += actual_q
                else:
                    p_can_ask[cur_sec] += actual_q
                p_can_tot[cur_sec] += actual_q
                if actual_q >= big_qty:
                    big_cancels.append(out_i)
                if rank0 >= DEPTH:
                    net_far = _filter_quote_shift(ev_side, tk, t, actual_q)
                    if net_far > 0:
                        far_flag = 1
                        far_cancels.append(out_i)
                        if ev_side == ASK:
                            p_far_ask[cur_sec] += net_far
                        else:
                            p_far_bid[cur_sec] += net_far

        else:
            # KIND_FILL
            ev_bid_id = pid
            ev_ask_id = sid
            # Determine aggressor
            if ph != PHASE_CONTINUOUS:
                ev_agg = UNKNOWN_SIDE
            elif sd in (BID, ASK):
                ev_agg = sd
            elif pid > 0 and sid > 0:
                ev_agg = BID if pid > sid else ASK
                audit.inferred_aggressor_fills += 1
            else:
                ev_agg = UNKNOWN_SIDE

            # Passive resting side
            if ev_agg == BID:
                ev_side = ASK
                passive_oid = sid
                agg_oid = pid
            elif ev_agg == ASK:
                ev_side = BID
                passive_oid = pid
                agg_oid = sid
            else:
                ev_side = BID if pid in active_orders else ASK
                passive_oid = pid if pid in active_orders else sid
                agg_oid = sid if passive_oid == pid else pid

            # Reduce any resting orders involved (handles both SZSE dual-resting and SSE immediate aggressor)
            passive_reduced = False
            for oid_k, expected_sd in ((pid, BID), (sid, ASK)):
                if oid_k <= 0:
                    continue
                ent = active_orders.get(oid_k)
                if ent is None:
                    if oid_k == agg_oid and ev_agg != UNKNOWN_SIDE:
                        audit.missing_aggressor_orders += 1
                    elif oid_k == passive_oid:
                        audit.unmatched_passive_fills += 1
                    continue
                e_sd = ent[0]
                e_tk = ent[1]
                levels = bid_levels if e_sd == BID else ask_levels
                old_q = levels.get(e_tk, 0)
                actual_q = min(q, ent[2])
                if q > ent[2]:
                    audit.over_reduced_events += 1
                ent[2] -= actual_q
                rem_after = ent[2]
                if rem_after <= 0:
                    del active_orders[oid_k]
                    rem_after = 0
                new_q = max(0, old_q - actual_q)
                _set_level(e_sd, e_tk, new_q)
                _touch_cell(e_sd, e_tk, t, old_q, new_q, KIND_FILL, actual_q)
                order_events.setdefault(oid_k, []).append(out_i)
                if oid_k == passive_oid or not passive_reduced:
                    if passive_reduced:
                        # Previous reduced order was actually aggressive; move it to opp slot
                        ev_opp_tick = tk if ev_side != e_sd else 0
                        ev_opp_lvl_qty = ev_lvl_qty
                    ev_oid = oid_k
                    ev_side = e_sd
                    ev_left = rem_after
                    ev_lvl_qty = new_q
                    passive_reduced = True
                else:
                    ev_opp_tick = e_tk
                    ev_opp_lvl_qty = new_q

            if not passive_reduced:
                ev_oid = passive_oid if passive_oid > 0 else max(pid, sid)

            # Update trade statistics & M4 bar prices
            if tk > 0:
                px_yuan = tk / 100.0
                if not st_open:
                    st_open = tk
                st_close = tk
                st_high = max(st_high, tk)
                st_low = tk if not st_low else min(st_low, tk)
                st_total_vol += q
                st_fills += 1
                st_pv += tk * q
                last_close_px = px_yuan

                if not p_has_trade[cur_sec]:
                    p_has_trade[cur_sec] = True
                    p_m4_open[cur_sec] = px_yuan
                    p_m4_high[cur_sec] = px_yuan
                    p_m4_low[cur_sec] = px_yuan
                    p_m4_close[cur_sec] = px_yuan
                else:
                    if px_yuan > p_m4_high[cur_sec]:
                        p_m4_high[cur_sec] = px_yuan
                    if px_yuan < p_m4_low[cur_sec]:
                        p_m4_low[cur_sec] = px_yuan
                    p_m4_close[cur_sec] = px_yuan

                p_tot_vol[cur_sec] += q
                if ev_agg == BID:
                    st_buy_vol += q
                    st_cvd += q
                    p_buy_vol[cur_sec] += q
                elif ev_agg == ASK:
                    st_sell_vol += q
                    st_cvd -= q
                    p_sell_vol[cur_sec] += q
                else:
                    p_auc_vol[cur_sec] += q

                if q >= max(1000, big_qty // 5):
                    big_fills.append(out_i)

        # Write canonical row
        ts_us[out_i] = t
        seq[out_i] = sq
        kind[out_i] = kd
        side[out_i] = ev_side
        aggressor[out_i] = ev_agg
        tick[out_i] = tk
        qty[out_i] = q
        buy_id[out_i] = ev_bid_id
        sell_id[out_i] = ev_ask_id
        order_id[out_i] = ev_oid
        order_left[out_i] = ev_left
        level_qty[out_i] = ev_lvl_qty
        opp_tick[out_i] = ev_opp_tick
        opp_level_qty[out_i] = ev_opp_lvl_qty
        phase[out_i] = ph
        is_far_cancel[out_i] = far_flag

        traded_cum[out_i + 1] = st_total_vol
        cvd_cum[out_i + 1] = st_cvd
        vwap_pv_cum[out_i + 1] = st_pv

        b1 = bid_prices[-1] if bid_prices else 0
        a1 = ask_prices[0] if ask_prices else 0
        best_bid_tick[out_i] = b1
        best_ask_tick[out_i] = a1
        mid_tick[out_i] = (b1 + a1) / 2.0 if (b1 > 0 and a1 > 0 and a1 > b1) else 0.0
        if out_i > 0:
            prev_m = mid_tick[out_i - 1]
            dt_ev = (t - int(ts_us[out_i - 1])) if prev_m > 0 else 0.0
            twap_area[out_i] = twap_area[out_i - 1] + dt_ev * prev_m
            twap_covered[out_i] = twap_covered[out_i - 1] + dt_ev

        p_ev_cnt[cur_sec] += 1
        out_i += 1

    # Flush remaining seconds to end of day
    _flush_seconds(n_secs, out_i)
    audit.canonical_events = out_i

    pyramid = Pyramid1s(
        n_seconds=n_secs,
        sec_offsets=pyr_offsets,
        side=np.array(pyr_side_list, dtype=np.int8),
        tick=np.array(pyr_tick_list, dtype=np.int32),
        tw_area=np.array(pyr_area_list, dtype=np.float64),
        active_us=np.array(pyr_dur_list, dtype=np.int32),
        peak_qty=np.array(pyr_peak_q_list, dtype=np.int64),
        peak_us=np.array(pyr_peak_t_list, dtype=np.int64),
        last_qty=np.array(pyr_last_q_list, dtype=np.int64),
        add_qty=np.array(pyr_add_q_list, dtype=np.int64),
        fill_qty=np.array(pyr_fill_q_list, dtype=np.int64),
        cancel_qty=np.array(pyr_cancel_q_list, dtype=np.int64),
    )

    primitives = Primitives1s(
        n_bars=n_secs,
        ts_us=p_ts_us,
        is_continuous=p_is_cont,
        has_trade=p_has_trade,
        m4_open=p_m4_open,
        m4_high=p_m4_high,
        m4_low=p_m4_low,
        m4_close=p_m4_close,
        mid=p_mid,
        micro_price=p_micro,
        spread=p_spread,
        vwap=p_vwap,
        twap=p_twap,
        bid1_px=p_bid1_px,
        ask1_px=p_ask1_px,
        bid1_qty=p_bid1_qty,
        ask1_qty=p_ask1_qty,
        bid5_qty=p_bid5_qty,
        ask5_qty=p_ask5_qty,
        bid10_qty=p_bid10_qty,
        ask10_qty=p_ask10_qty,
        buy_vol=p_buy_vol,
        sell_vol=p_sell_vol,
        auction_vol=p_auc_vol,
        total_vol=p_tot_vol,
        cvd=p_cvd,
        add_bid_vol=p_add_bid,
        add_ask_vol=p_add_ask,
        cancel_bid_vol=p_can_bid,
        cancel_ask_vol=p_can_ask,
        cancel_vol=p_can_tot,
        ofi_1=p_ofi1,
        ofi_5=p_ofi5,
        depth_imb_1=p_imb1,
        depth_imb_5=p_imb5,
        depth_imb_10=p_imb10,
        absorb_ratio=p_absorb,
        far_cancel_ask=p_far_ask,
        far_cancel_bid=p_far_bid,
        event_count=p_ev_cnt,
        event_end_idx=p_ev_end,
    )

    # Register primitives in an in-memory DuckDB instance for SQL / ASOF JOIN factor sideloading
    duck_con = duckdb.connect(":memory:")
    prim_dict = primitives.as_dict()
    duck_con.register("primitives_1s_view", _dict_to_arrow(prim_dict))
    duck_con.execute("CREATE TABLE primitives_1s AS SELECT * FROM primitives_1s_view")
    duck_con.unregister("primitives_1s_view")

    stats = {
        "open": st_open / 100.0,
        "close": st_close / 100.0,
        "high": st_high / 100.0,
        "low": st_low / 100.0,
        "totalVol": st_total_vol,
        "buyVol": st_buy_vol,
        "sellVol": st_sell_vol,
        "cvd": st_cvd,
        "fills": st_fills,
        "events": out_i,
        "bigAdds": len(big_adds),
        "bigCancels": len(big_cancels),
        "farCancels": len(far_cancels),
        "maxLogQty": float(np.log1p(max(10_000, int(pyr_peak_q_list and max(pyr_peak_q_list) or 10_000)))),
    }

    return MarketTape(
        symbol=stream.symbol,
        exchange=stream.exchange,
        n=out_i,
        ts_us=ts_us[:out_i],
        seq=seq[:out_i],
        kind=kind[:out_i],
        side=side[:out_i],
        aggressor=aggressor[:out_i],
        tick=tick[:out_i],
        qty=qty[:out_i],
        buy_id=buy_id[:out_i],
        sell_id=sell_id[:out_i],
        order_id=order_id[:out_i],
        order_left=order_left[:out_i],
        level_qty=level_qty[:out_i],
        opp_tick=opp_tick[:out_i],
        opp_level_qty=opp_level_qty[:out_i],
        phase=phase[:out_i],
        is_far_cancel=is_far_cancel[:out_i],
        traded_cum=traded_cum[: out_i + 1],
        cvd_cum=cvd_cum[: out_i + 1],
        vwap_pv_cum=vwap_pv_cum[: out_i + 1],
        mid_tick=mid_tick[:out_i],
        best_bid_tick=best_bid_tick[:out_i],
        best_ask_tick=best_ask_tick[:out_i],
        twap_area=twap_area[:out_i],
        twap_covered=twap_covered[:out_i],
        l2_checkpoints=l2_checkpoints,
        l3_checkpoints=l3_checkpoints,
        big_adds=np.array(big_adds, dtype=np.int32),
        big_cancels=np.array(big_cancels, dtype=np.int32),
        big_fills=np.array(big_fills, dtype=np.int32),
        far_cancels=np.array(far_cancels, dtype=np.int32),
        pyramid=pyramid,
        primitives=primitives,
        capabilities=stream.capabilities,
        audit=audit,
        stats=stats,
        order_events=order_events,
        duck=duck_con,
    )


def _dict_to_arrow(cols: dict[str, np.ndarray]) -> Any:
    import pyarrow as pa

    return pa.table({k: pa.array(v) for k, v in cols.items()})
