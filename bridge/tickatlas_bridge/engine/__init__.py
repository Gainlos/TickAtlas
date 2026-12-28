"""Core A-share order book and multi-scale frame engine."""

from .clock import (
    CLOSE_AUCTION_START_S,
    CONTINUOUS_START_S,
    CONTINUOUS_START_US,
    DAY_BUFFER_END_S,
    HALF_US,
    SECOND,
    TRADING_END_US,
    format_session_us,
    parse_a_share_time,
)
from .frame import compute_frame
from .orderbook import MarketTape, build_market_tape

__all__ = [
    "CLOSE_AUCTION_START_S",
    "CONTINUOUS_START_S",
    "CONTINUOUS_START_US",
    "DAY_BUFFER_END_S",
    "HALF_US",
    "SECOND",
    "TRADING_END_US",
    "MarketTape",
    "build_market_tape",
    "compute_frame",
    "format_session_us",
    "parse_a_share_time",
]
