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
    "seq": [
        "ApplSeqNum", "BizIndex", "MainSeq", "ex_order_id", "SeqNum", "OrderIndex", "OrderSeq", "seq_num", "seq",
        "nOrder", "Order", "委托序号", "委托编号", "序号", "消息序号",
    ],
    "order_id": [
        "OrderNo", "ApplSeqNum", "ex_order_id", "OrderIndex", "OrderID", "OrdID", "order_id", "OriOrderNo",
        "nOrder", "Order", "委托号", "委托编号", "委托序号", "原始委托号",
    ],
    "channel": ["ChannelNo", "Channel", "ChannelID", "channel_no", "channel", "频道代码", "通道号"],
    "time": [
        "TransactTime", "OrderTime", "TickTime", "MDTime", "Time", "time", "timestamp", "Timestamp",
        "nTime", "委托时间", "时间", "业务时间", "成交时间",
    ],
    "price": ["Price", "OrderPrice", "OrdPrice", "price", "nPrice", "委托价格", "价格"],
    "qty": ["OrderQty", "Qty", "OrderVolume", "Volume", "Balance", "qty", "nVolume", "委托数量", "数量", "委托量"],
    "side": [
        "Side", "OrderBSFlag", "BSFlag", "Direction", "FunctionCode", "order_code", "side",
        "chFunctionCode", "买卖方向", "买卖标志", "方向", "标志",
    ],
    "ord_type": [
        "OrdType", "OrderType", "order_type", "Type", "OrderKind", "action", "Action",
        "chOrderKind", "委托类型", "委托类别", "订单类型",
    ],
    "symbol": [
        "SecurityID", "wind_code", "Symbol", "Code", "WindCode", "InstrumentID", "ex_code", "symbol",
        "szWindCode", "szCode", "股票代码", "证券代码", "万得代码", "代码",
    ],
}

TRADE_ALIASES: dict[str, list[str]] = {
    "seq": [
        "ApplSeqNum", "BizIndex", "MainSeq", "trade_id", "TradeIndex", "SeqNum", "TradeSeq", "seq_num", "seq",
        "nIndex", "成交序号", "成交编号", "序号", "消息序号",
    ],
    "channel": ["ChannelNo", "Channel", "ChannelID", "channel_no", "channel", "频道代码", "通道号"],
    "time": [
        "TransactTime", "TradeTime", "TickTime", "MDTime", "Time", "time", "timestamp", "Timestamp",
        "nTime", "成交时间", "时间", "业务时间",
    ],
    "price": ["LastPx", "TradePrice", "Price", "price", "nPrice", "成交价格", "价格"],
    "qty": ["LastQty", "TradeQty", "Qty", "TradeVolume", "Volume", "qty", "nVolume", "成交数量", "数量", "成交量"],
    "buy_id": [
        "BidApplSeqNum", "bid_order_id", "BuyOrderNo", "TradeBuyNo", "BidOrderNo", "BuyNo", "buy_order_id",
        "nBidOrder", "BidOrder", "叫买序号", "买方委托号", "买方委托序号", "买单编号",
    ],
    "sell_id": [
        "OfferApplSeqNum", "ask_order_id", "SellOrderNo", "TradeSellNo", "AskOrderNo", "SellNo", "sell_order_id",
        "nAskOrder", "AskOrder", "叫卖序号", "卖方委托号", "卖方委托序号", "卖单编号",
    ],
    "exec_type": [
        "ExecType", "trade_code", "TradeType", "Type", "ExecFlag", "action", "Action",
        "chFunctionCode", "FunctionCode", "成交类别", "成交类型", "执行类型",
    ],
    "bs_flag": [
        "TradeBSFlag", "bs_flag", "BSFlag", "ActiveSide", "Aggressor", "aggressor", "Side",
        "chBSFlag", "买卖标志", "内外盘标志", "主动方向", "方向",
    ],
    "symbol": [
        "SecurityID", "wind_code", "Symbol", "Code", "WindCode", "InstrumentID", "ex_code", "symbol",
        "szWindCode", "szCode", "股票代码", "证券代码", "万得代码", "代码",
    ],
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
    """Detect divisor to convert raw CSV price into Yuan (e.g. 10000 for 1e-4 Yuan ints).

    Handles both normal stocks (>10,000 raw int) AND low-priced stocks/ETFs in 1e-4 fixed-point
    (e.g. ¥0.85 encoded as 8500: all samples are exact integers >= 1000 divisible by 10/100).
    """
    if requested != "auto":
        return float(requested)
    positives = sorted(p for p in sample_prices if p and p > 0)
    if not positives:
        return 1.0
    med = positives[len(positives) // 2]
    if med > 10_000:
        return 10_000.0
    # Detect low-price 1e-4 fixed-point ints (e.g. ¥0.40..¥1.00 -> 4000..10000, multiples of 10)
    all_int = all(abs(p - round(p)) < 1e-9 for p in positives)
    if all_int and med >= 2_500:
        uniq = sorted({int(round(p)) for p in positives})
        diffs = [uniq[i + 1] - uniq[i] for i in range(len(uniq) - 1) if uniq[i + 1] > uniq[i]]
        # In 1e-4 fixed point, 0.001 ETF step = 10, 0.01 stock step = 100 (never 1 yuan steps like Moutai)
        if diffs and min(diffs) >= 10 and all(u % 10 == 0 for u in uniq):
            return 10_000.0
    return 1.0


def infer_target_price_scale(
    sample_prices_unit: list[float],
    symbol: str = "",
    is_etf: bool = False,
    requested: int | None = None,
) -> int:
    """Infer integer fixed-point tick multiplier (`price_scale`: 100, 1000, or 10000).

    - Standard stocks / BTC / ES / GC -> 100 ($0.01 / ¥0.01 precision)
    - China A-share ETFs (51/56/58/15/16/50xxxx) or 3-decimal quotes -> 1000 (¥0.001 precision)
    - Sub-cent altcoins / Treasuries (4-decimal quotes like $0.1534 or 109.0156) -> 10000
    """
    if requested is not None and int(requested) >= 100:
        return int(requested)
    if is_etf:
        return 1_000
    positives = [p for p in sample_prices_unit if p and p > 0]
    if not positives:
        return 100
    # Check fractional precision beyond 2 decimals
    has_4dec = any(abs(p * 1000.0 - round(p * 1000.0)) > 1e-4 for p in positives[:300])
    if has_4dec:
        return 10_000
    has_3dec = any(abs(p * 100.0 - round(p * 100.0)) > 1e-4 for p in positives[:300])
    if has_3dec:
        return 1_000
    return 100
