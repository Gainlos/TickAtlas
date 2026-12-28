"""Shared schemas, column alias mapping, and data quality audit structures."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

# Canonical event kinds
KIND_ADD = 0
KIND_FILL = 1
KIND_CANCEL = 2

# Side / aggressor encodings
BID = 1
ASK = -1
UNKNOWN_SIDE = 0

# Order type encodings
ORD_LIMIT = 0
ORD_MARKET = 1
ORD_BEST_OWN = 2


@dataclass
class DataCapabilities:
    exchange: str  # "NASDAQ" | "SZSE" | "SSE" | "MBO"
    symbol: str
    book_type: str = "L3_MBO"  # "L3_NASDAQ_ITCH" | "L3_MBO" | "L2_MBP_SNAPSHOT"
    has_aggressor: bool = True
    has_order_lifecycle: bool = True
    has_call_auction: bool = True
    max_depth: int = 256
    time_unit: str = "us"
    source_files: list[str] = field(default_factory=list)
    calendar: str = "CN_ASHARE"  # "CN_ASHARE" | "US_NASDAQ"
    currency: str = "¥"          # "¥" | "$"
    dataset_date: str = ""
    data_source: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "exchange": self.exchange,
            "symbol": self.symbol,
            "bookType": self.book_type,
            "hasAggressor": self.has_aggressor,
            "hasOrderLifecycle": self.has_order_lifecycle,
            "hasCallAuction": self.has_call_auction,
            "maxDepth": self.max_depth,
            "timeUnit": self.time_unit,
            "sourceFiles": self.source_files,
            "calendar": self.calendar,
            "currency": self.currency,
            "datasetDate": self.dataset_date,
            "dataSource": self.data_source,
        }


@dataclass
class DataAuditReport:
    raw_order_rows: int = 0
    raw_trade_rows: int = 0
    canonical_events: int = 0
    open_auction_events: int = 0
    continuous_events: int = 0
    close_auction_events: int = 0
    inferred_aggressor_fills: int = 0
    missing_aggressor_orders: int = 0  # Normal in SSE immediate fills
    unmatched_passive_fills: int = 0
    unmatched_cancels: int = 0
    over_reduced_events: int = 0
    market_or_best_orders: int = 0
    dropped_out_of_session: int = 0
    detected_price_scale: float = 1.0
    warnings: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "rawOrderRows": self.raw_order_rows,
            "rawTradeRows": self.raw_trade_rows,
            "canonicalEvents": self.canonical_events,
            "openAuctionEvents": self.open_auction_events,
            "continuousEvents": self.continuous_events,
            "closeAuctionEvents": self.close_auction_events,
            "inferredAggressorFills": self.inferred_aggressor_fills,
            "missingAggressorOrders": self.missing_aggressor_orders,
            "unmatchedPassiveFills": self.unmatched_passive_fills,
            "unmatchedCancels": self.unmatched_cancels,
            "overReducedEvents": self.over_reduced_events,
            "marketOrBestOrders": self.market_or_best_orders,
            "droppedOutOfSession": self.dropped_out_of_session,
            "detectedPriceScale": self.detected_price_scale,
            "warnings": self.warnings[:20],
        }


ORDER_ALIASES: dict[str, list[str]] = {
    "seq": ["ApplSeqNum", "BizIndex", "MainSeq", "SeqNum", "OrderIndex", "OrderSeq", "seq_num", "seq"],
    "order_id": ["OrderNo", "ApplSeqNum", "OrderIndex", "OrderID", "OrdID", "order_id", "OriOrderNo"],
    "channel": ["ChannelNo", "Channel", "ChannelID", "channel_no", "channel"],
    "time": ["TransactTime", "OrderTime", "TickTime", "MDTime", "Time", "time", "timestamp", "Timestamp"],
    "price": ["Price", "OrderPrice", "OrdPrice", "price"],
    "qty": ["OrderQty", "Qty", "OrderVolume", "Volume", "Balance", "qty"],
    "side": ["Side", "OrderBSFlag", "BSFlag", "Direction", "FunctionCode", "side"],
    "ord_type": ["OrdType", "OrderType", "Type", "OrderKind", "action", "Action"],
    "symbol": ["SecurityID", "Symbol", "Code", "WindCode", "InstrumentID", "symbol"],
}

TRADE_ALIASES: dict[str, list[str]] = {
    "seq": ["ApplSeqNum", "BizIndex", "MainSeq", "TradeIndex", "SeqNum", "TradeSeq", "seq_num", "seq"],
    "channel": ["ChannelNo", "Channel", "ChannelID", "channel_no", "channel"],
    "time": ["TransactTime", "TradeTime", "TickTime", "MDTime", "Time", "time", "timestamp", "Timestamp"],
    "price": ["LastPx", "TradePrice", "Price", "price"],
    "qty": ["LastQty", "TradeQty", "Qty", "TradeVolume", "Volume", "qty"],
    "buy_id": ["BidApplSeqNum", "BuyOrderNo", "TradeBuyNo", "BidOrderNo", "BuyNo", "buy_order_id"],
    "sell_id": ["OfferApplSeqNum", "SellOrderNo", "TradeSellNo", "AskOrderNo", "SellNo", "sell_order_id"],
    "exec_type": ["ExecType", "TradeType", "Type", "ExecFlag", "action", "Action"],
    "bs_flag": ["TradeBSFlag", "BSFlag", "ActiveSide", "Aggressor", "aggressor", "Side"],
    "symbol": ["SecurityID", "Symbol", "Code", "WindCode", "InstrumentID", "symbol"],
}


def resolve_columns(
    available: list[str],
    aliases: dict[str, list[str]],
    override: dict[str, str] | None = None,
) -> dict[str, str | None]:
    """Match logical fields to actual CSV column names (case-insensitive)."""
    lower_map = {c.lower().strip(): c for c in available}
    resolved: dict[str, str | None] = {}
    override = override or {}
    for logical, candidates in aliases.items():
        if logical in override and override[logical]:
            col = override[logical]
            resolved[logical] = lower_map.get(col.lower().strip(), col if col in available else None)
            continue
        found = None
        for cand in candidates:
            if cand.lower() in lower_map:
                found = lower_map[cand.lower()]
                break
        resolved[logical] = found
    return resolved


def parse_side(val: object) -> int:
    if val is None:
        return UNKNOWN_SIDE
    s = str(val).strip().upper()
    if s in ("B", "1", "49", "BUY", "BID", "+1"):
        return BID
    if s in ("S", "2", "50", "SELL", "ASK", "-1"):
        return ASK
    return UNKNOWN_SIDE


def detect_price_scale(sample_prices: list[float], requested: str | float = "auto") -> float:
    """Detect divisor to convert raw CSV price into Yuan (e.g. 10000 for 1e-4 Yuan ints)."""
    if requested != "auto":
        return float(requested)
    positives = sorted(p for p in sample_prices if p and p > 0)
    if not positives:
        return 1.0
    med = positives[len(positives) // 2]
    # A-share stock prices in Yuan are typically 1..3000; 10000x fixed-point is > 10000
    if med > 10_000:
        return 10_000.0
    return 1.0
