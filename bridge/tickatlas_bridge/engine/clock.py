"""A-share trading session clock with folded lunch break and call auction support.

Folded session timeline (integer microseconds, non-negative):
  [0, 600s)         09:15:00 - 09:25:00  Opening call auction
  [600s, 900s)      09:25:00 - 09:30:00  Opening match prints & pre-open buffer
  [900s, 8100s)     09:30:00 - 11:30:00  Morning continuous trading (2 hours)
  --- 11:30:00 - 13:00:00 (90 min lunch break folded to 0 width at 8100s) ---
  [8100s, 15120s)   13:00:00 - 14:57:00  Afternoon continuous trading
  [15120s, 15300s)  14:57:00 - 15:00:00  Closing call auction (3 min)
  [15300s, 15305s)  15:00:00 - 15:00:05  Closing auction print tail buffer
"""

from __future__ import annotations

from dataclasses import dataclass
import re

SECOND = 1_000_000
MINIMUM_SPAN = 200_000  # 200 ms

OPEN_AUCTION_START_S = 0
OPEN_AUCTION_END_S = 600       # 09:25:00
CONTINUOUS_START_S = 900       # 09:30:00
MORNING_END_S = 8100           # 11:30:00 == 13:00:00
CLOSE_AUCTION_START_S = 15120  # 14:57:00
TRADING_END_S = 15300          # 15:00:00
DAY_BUFFER_END_S = 15305       # 15:00:05 (for closing match prints)

US_TRADING_END_S = 23400       # 09:30:00 - 16:00:00 (6.5h continuous, no lunch break)
US_DAY_BUFFER_END_S = 23405
US_WALL_OFFSET_S = 9 * 3600 + 30 * 60  # 34,200 (09:30:00 EST)


@dataclass(frozen=True)
class MarketCalendar:
    id: str                     # "CN_ASHARE" | "US_NASDAQ"
    currency: str               # "¥" | "$"
    tz: str                     # "CST" | "EST"
    continuous_start_s: int
    close_auction_start_s: int
    trading_end_s: int
    day_buffer_end_s: int
    lunch_fold_s: int           # 0 if no lunch break
    morning_wall_offset_s: int
    afternoon_wall_offset_s: int
    has_price_limits: bool

    def to_dict(self) -> dict[str, object]:
        return {
            "id": self.id,
            "currency": self.currency,
            "tz": self.tz,
            "continuousStartUs": self.continuous_start_s * SECOND,
            "closeAuctionStartUs": self.close_auction_start_s * SECOND,
            "tradingEndUs": self.trading_end_s * SECOND,
            "dayBufferEndS": self.day_buffer_end_s,
            "lunchFoldUs": self.lunch_fold_s * SECOND,
            "morningWallOffsetS": self.morning_wall_offset_s,
            "afternoonWallOffsetS": self.afternoon_wall_offset_s,
            "hasPriceLimits": self.has_price_limits,
        }


CALENDARS: dict[str, MarketCalendar] = {
    "CN_ASHARE": MarketCalendar(
        id="CN_ASHARE",
        currency="¥",
        tz="CST",
        continuous_start_s=CONTINUOUS_START_S,
        close_auction_start_s=CLOSE_AUCTION_START_S,
        trading_end_s=TRADING_END_S,
        day_buffer_end_s=DAY_BUFFER_END_S,
        lunch_fold_s=MORNING_END_S,
        morning_wall_offset_s=9 * 3600 + 15 * 60,
        afternoon_wall_offset_s=13 * 3600 - MORNING_END_S,
        has_price_limits=True,
    ),
    "US_NASDAQ": MarketCalendar(
        id="US_NASDAQ",
        currency="$",
        tz="EST",
        continuous_start_s=0,
        close_auction_start_s=US_TRADING_END_S,
        trading_end_s=US_TRADING_END_S,
        day_buffer_end_s=US_DAY_BUFFER_END_S,
        lunch_fold_s=0,
        morning_wall_offset_s=US_WALL_OFFSET_S,
        afternoon_wall_offset_s=US_WALL_OFFSET_S,
        has_price_limits=False,
    ),
}


def get_calendar(calendar_id: str | None) -> MarketCalendar:
    return CALENDARS.get(calendar_id or "CN_ASHARE", CALENDARS["CN_ASHARE"])

OPEN_AUCTION_END_US = OPEN_AUCTION_END_S * SECOND
CONTINUOUS_START_US = CONTINUOUS_START_S * SECOND
HALF_US = MORNING_END_S * SECOND
CLOSE_AUCTION_START_US = CLOSE_AUCTION_START_S * SECOND
TRADING_END_US = TRADING_END_S * SECOND
DAY_US = TRADING_END_US
MAX_US = DAY_BUFFER_END_S * SECOND

MORNING_WALL_OFFSET_S = 9 * 3600 + 15 * 60          # 33,300 (09:15:00)
AFTERNOON_WALL_OFFSET_S = 13 * 3600 - MORNING_END_S  # 38,700 (46,800 - 8,100)

PHASE_OPEN_AUCTION = 0
PHASE_PRE_OPEN = 1
PHASE_CONTINUOUS = 2
PHASE_CLOSE_AUCTION = 3

_HMS_RE = re.compile(r"(?:^|\s|T)(\d{1,2}):([0-5]\d):([0-5]\d)(?:\.(\d{1,9}))?")


def wall_us_to_session_us(wall_us: int) -> int | None:
    """Convert wall-clock microseconds since 00:00:00 to folded A-share session_us.

    Returns None if outside valid trading + call auction hours.
    """
    m_start = MORNING_WALL_OFFSET_S * SECOND         # 09:15:00
    m_end = (11 * 3600 + 30 * 60) * SECOND           # 11:30:00
    m_tail = (11 * 3600 + 30 * 60 + 5) * SECOND      # 11:30:05 tolerance
    a_start = (13 * 3600) * SECOND                   # 13:00:00
    a_end = (15 * 3600 + 5) * SECOND                 # 15:00:05 tolerance

    if m_start <= wall_us < m_end:
        return wall_us - m_start
    if m_end <= wall_us <= m_tail:
        # Clamp morning-close tail prints right before lunch boundary
        return HALF_US - 1
    if a_start <= wall_us < a_end:
        return wall_us - AFTERNOON_WALL_OFFSET_S * SECOND
    if a_end <= wall_us <= (15 * 3600 + 30) * SECOND:
        return MAX_US - 1
    return None


def parse_a_share_time(raw: object) -> int | None:
    """Parse common A-share timestamp representations into folded session_us.

    Supports:
      - '09:30:00.123', '09:30:00.123456', '2026-12-26 09:30:00.120'
      - Integer/string HHMMSSmmm (e.g. 93000120, '093000120')
      - Integer/string HHMMSScc  (SSE centiseconds, e.g. 9300012)
      - Integer/string YYYYMMDDHHMMSSmmm (17 digits, SZSE TransactTime)
      - Integer/string YYYYMMDDHHMMSSuuuuuu (20 digits)
      - Integer/string HHMMSS (e.g. 93000)
    """
    if raw is None:
        return None
    s = str(raw).strip()
    if not s:
        return None

    if ":" in s:
        m = _HMS_RE.search(s)
        if not m:
            return None
        hh, mm, ss = int(m.group(1)), int(m.group(2)), int(m.group(3))
        frac = (m.group(4) or "")[:6].ljust(6, "0")
        wall_us = (hh * 3600 + mm * 60 + ss) * SECOND + int(frac)
        return wall_us_to_session_us(wall_us)

    # Numeric string (possibly float like "93000120.0")
    if "." in s:
        s = s.split(".", 1)[0]
    if not s.isdigit():
        return None

    n = len(s)
    # Strip YYYYMMDD date prefix if present
    if n >= 14 and s[:2] in ("19", "20"):
        s = s[8:]
        n = len(s)

    # Normalize to HHMMSS + fractional digits
    if n == 5:        # HMMSS
        hh, mm, ss, us = int(s[0]), int(s[1:3]), int(s[3:5]), 0
    elif n == 6:      # HHMMSS
        hh, mm, ss, us = int(s[0:2]), int(s[2:4]), int(s[4:6]), 0
    elif n == 7:      # HMMSScc (SSE 10ms)
        hh, mm, ss, us = int(s[0]), int(s[1:3]), int(s[3:5]), int(s[5:7]) * 10_000
    elif n == 8:
        # Could be HHMMSScc (10..15) OR HMMSSmmm (9..9)
        if int(s[0:2]) <= 15 and int(s[2:4]) < 60 and int(s[4:6]) < 60 and s[0] != "9":
            hh, mm, ss, us = int(s[0:2]), int(s[2:4]), int(s[4:6]), int(s[6:8]) * 10_000
        else:
            hh, mm, ss, us = int(s[0]), int(s[1:3]), int(s[3:5]), int(s[5:8]) * 1_000
    elif n == 9:      # HHMMSSmmm (SZSE/SSE ms)
        hh, mm, ss, us = int(s[0:2]), int(s[2:4]), int(s[4:6]), int(s[6:9]) * 1_000
    elif n == 11:     # HMMSSuuuuuu
        hh, mm, ss, us = int(s[0]), int(s[1:3]), int(s[3:5]), int(s[5:11])
    elif n == 12:     # HHMMSSuuuuuu
        hh, mm, ss, us = int(s[0:2]), int(s[2:4]), int(s[4:6]), int(s[6:12])
    else:
        return None

    if mm >= 60 or ss >= 60 or hh > 23:
        return None
    wall_us = (hh * 3600 + mm * 60 + ss) * SECOND + us
    return wall_us_to_session_us(wall_us)


def parse_market_time(raw: object, calendar: str = "CN_ASHARE") -> int | None:
    """Parse market timestamp into session_us for either CN_ASHARE or US_NASDAQ."""
    if calendar != "US_NASDAQ":
        return parse_a_share_time(raw)
    if raw is None:
        return None
    s = str(raw).strip()
    if not s:
        return None
    if ":" in s:
        m = _HMS_RE.search(s)
        if not m:
            return None
        hh, mm, ss = int(m.group(1)), int(m.group(2)), int(m.group(3))
        frac = (m.group(4) or "")[:6].ljust(6, "0")
        wall_us = (hh * 3600 + mm * 60 + ss) * SECOND + int(frac)
        rel = wall_us - US_WALL_OFFSET_S * SECOND
        if 0 <= rel <= US_DAY_BUFFER_END_S * SECOND:
            return rel
        return None
    try:
        v = float(s)
        if US_WALL_OFFSET_S <= v <= US_WALL_OFFSET_S + US_DAY_BUFFER_END_S:
            return int(round((v - US_WALL_OFFSET_S) * SECOND))
        if 0 <= v <= US_DAY_BUFFER_END_S * SECOND:
            return int(v)
    except ValueError:
        pass
    return None


def format_session_us(t_us: int, decimals: int = 3, closing: bool = False, calendar: str = "CN_ASHARE") -> str:
    """Format session_us back to wall clock HH:MM:SS[.fff] for either CN_ASHARE or US_NASDAQ."""
    cal = get_calendar(calendar)
    max_u = cal.day_buffer_end_s * SECOND
    t = max(0, min(max_u, int(t_us)))
    if cal.lunch_fold_s > 0:
        half_u = cal.lunch_fold_s * SECOND
        offset_s = cal.morning_wall_offset_s if (t < half_u or (t == half_u and closing)) else cal.afternoon_wall_offset_s
    else:
        offset_s = cal.morning_wall_offset_s
    sec = t // SECOND + offset_s
    rem = t % SECOND
    hh = sec // 3600
    mm = (sec // 60) % 60
    ss = sec % 60
    base = f"{hh:02d}:{mm:02d}:{ss:02d}"
    if decimals <= 0:
        return base
    return f"{base}.{rem:06d}"[: 9 + decimals]


def session_phase(t_us: int) -> int:
    """Return trading phase code for a session_us timestamp."""
    if t_us < OPEN_AUCTION_END_US:
        return PHASE_OPEN_AUCTION
    if t_us < CONTINUOUS_START_US:
        return PHASE_PRE_OPEN
    if t_us < CLOSE_AUCTION_START_US:
        return PHASE_CONTINUOUS
    return PHASE_CLOSE_AUCTION
