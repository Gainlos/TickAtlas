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
    id: str                     # "CN_ASHARE" | "US_NASDAQ" | "CME_EST_HHMM_HHMM_Txx" | "CRYPTO_UTC_HH_HH"
    currency: str               # "¥" | "$"
    tz: str                     # "CST" | "EST" | "UTC"
    continuous_start_s: int
    close_auction_start_s: int
    trading_end_s: int
    day_buffer_end_s: int
    lunch_fold_s: int           # 0 if no lunch break
    morning_wall_offset_s: int
    afternoon_wall_offset_s: int
    has_price_limits: bool
    qty_scale: int = 1          # Fixed-point divisor (1 for shares/contracts, 100_000 for 0.00001 BTC)
    qty_unit: str = "股"        # "股" | "手" | "BTC"
    tick_size_cents: int = 1    # Native exchange price tick in cents (1=$0.01, 10=$0.10 GC, 25=$0.25 ES/NQ)
    price_scale: int = 100      # Fixed-point price multiplier (100 = 0.01 yuan/USD; 1000 = 0.001 ETF)
    lot_size: int = 1           # Minimum order quantity increment (100 shares CN A-share, 1 US/CME/Crypto)
    default_maker_fee_bps: float = 0.0
    default_taker_fee_bps: float = 0.0
    default_stamp_duty_bps: float = 0.0
    default_sim_qty: int = 100

    @property
    def is_crypto(self) -> bool:
        return self.id.startswith("CRYPTO_")

    @property
    def is_cme(self) -> bool:
        return self.id.startswith("CME_")

    @property
    def is_ashare(self) -> bool:
        return self.id == "CN_ASHARE" or self.id.startswith("CN_ASHARE_")

    @property
    def price_decimals(self) -> int:
        if self.price_scale >= 10_000:
            return 4
        if self.price_scale >= 1_000:
            return 3
        return 2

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
            "qtyScale": self.qty_scale,
            "qtyUnit": self.qty_unit,
            "tickSizeCents": self.tick_size_cents,
            "priceScale": self.price_scale,
            "priceDecimals": self.price_decimals,
            "lotSize": self.lot_size,
            "defaultMakerFeeBps": self.default_maker_fee_bps,
            "defaultTakerFeeBps": self.default_taker_fee_bps,
            "defaultStampDutyBps": self.default_stamp_duty_bps,
            "defaultSimQty": self.default_sim_qty,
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
        qty_scale=1,
        qty_unit="股",
        tick_size_cents=1,
        price_scale=100,
        lot_size=100,
        default_maker_fee_bps=1.5,
        default_taker_fee_bps=1.5,
        default_stamp_duty_bps=5.0,
        default_sim_qty=100,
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
        qty_scale=1,
        qty_unit="股",
        tick_size_cents=1,
        price_scale=100,
        lot_size=1,
        default_maker_fee_bps=-0.20,
        default_taker_fee_bps=0.30,
        default_stamp_duty_bps=0.0,
        default_sim_qty=100,
    ),
}

_CRYPTO_CAL_RE = re.compile(r"^CRYPTO_UTC_(\d{2})_(\d{2})(?:_([A-Z0-9]+))?(?:_P(\d+))?$")
_CME_CAL_RE = re.compile(r"^CME_EST_(\d{2})(\d{2})_(\d{2})(\d{2})(?:_T(\d+))?(?:_P(\d+))?$")
_ASHARE_CAL_RE = re.compile(r"^CN_ASHARE(?:_(ETF))?(?:_P(\d+))?$")


def is_a_share_etf(symbol: str) -> bool:
    """Detect China A-share ETF / LOF / fund codes (0.001 yuan tick, 0 stamp duty)."""
    s = symbol.strip().upper().split(".")[0]
    return len(s) == 6 and s.startswith(("51", "56", "58", "15", "16", "50"))


def make_ashare_calendar_id(price_scale: int = 100, is_etf: bool = False) -> str:
    ps = max(100, int(price_scale))
    if not is_etf and ps == 100:
        return "CN_ASHARE"
    parts = ["CN_ASHARE"]
    if is_etf:
        parts.append("ETF")
    if ps != 100:
        parts.append(f"P{ps}")
    return "_".join(parts)


def make_crypto_calendar_id(start_hour: int, end_hour: int, base_asset: str = "BTC", price_scale: int = 100) -> str:
    h0 = max(0, min(23, int(start_hour)))
    h1 = max(h0 + 1, min(24, int(end_hour)))
    unit = re.sub(r"[^A-Z0-9]", "", base_asset.upper()) or "BTC"
    ps = max(100, int(price_scale))
    return f"CRYPTO_UTC_{h0:02d}_{h1:02d}_{unit}" + (f"_P{ps}" if ps != 100 else "")


def make_cme_calendar_id(
    start_min: int,
    end_min: int,
    tick_size_cents: int = 25,
    price_scale: int = 100,
) -> str:
    m0 = max(0, min(23 * 60 + 59, int(start_min)))
    m1 = max(m0 + 15, min(24 * 60, int(end_min)))
    ts = max(1, int(tick_size_cents))
    ps = max(100, int(price_scale))
    return f"CME_EST_{m0 // 60:02d}{m0 % 60:02d}_{m1 // 60:02d}{m1 % 60:02d}_T{ts}" + (f"_P{ps}" if ps != 100 else "")


def get_calendar(calendar_id: str | None) -> MarketCalendar:
    cid = calendar_id or "CN_ASHARE"
    if cid in CALENDARS:
        return CALENDARS[cid]
    m_cn = _ASHARE_CAL_RE.match(cid)
    if m_cn:
        is_etf = bool(m_cn.group(1))
        ps = max(100, int(m_cn.group(2) or ("1000" if is_etf else "100")))
        cal = MarketCalendar(
            id=cid,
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
            qty_scale=1,
            qty_unit="股",
            tick_size_cents=1,
            price_scale=ps,
            lot_size=100,
            default_maker_fee_bps=0.5 if is_etf else 1.5,
            default_taker_fee_bps=0.5 if is_etf else 1.5,
            default_stamp_duty_bps=0.0 if is_etf else 5.0,
            default_sim_qty=100,
        )
        CALENDARS[cid] = cal
        return cal
    m_cme = _CME_CAL_RE.match(cid)
    if m_cme:
        m0 = int(m_cme.group(1)) * 60 + int(m_cme.group(2))
        m1 = int(m_cme.group(3)) * 60 + int(m_cme.group(4))
        ts = max(1, int(m_cme.group(5) or "25"))
        ps = max(100, int(m_cme.group(6) or "100"))
        dur_s = max(60, (m1 - m0) * 60)
        cal = MarketCalendar(
            id=cid,
            currency="$",
            tz="EST",
            continuous_start_s=0,
            close_auction_start_s=dur_s,
            trading_end_s=dur_s,
            day_buffer_end_s=dur_s + 5,
            lunch_fold_s=0,
            morning_wall_offset_s=m0 * 60,
            afternoon_wall_offset_s=m0 * 60,
            has_price_limits=False,
            qty_scale=1,
            qty_unit="手",
            tick_size_cents=ts,
            price_scale=ps,
            lot_size=1,
            default_maker_fee_bps=0.05,
            default_taker_fee_bps=0.05,
            default_stamp_duty_bps=0.0,
            default_sim_qty=5,
        )
        CALENDARS[cid] = cal
        return cal
    m = _CRYPTO_CAL_RE.match(cid)
    if m:
        h0 = int(m.group(1))
        h1 = max(h0 + 1, min(24, int(m.group(2))))
        unit = m.group(3) or "BTC"
        ps = max(100, int(m.group(4) or "100"))
        dur_s = (h1 - h0) * 3600
        cal = MarketCalendar(
            id=cid,
            currency="$",
            tz="UTC",
            continuous_start_s=0,
            close_auction_start_s=dur_s,
            trading_end_s=dur_s,
            day_buffer_end_s=dur_s + 5,
            lunch_fold_s=0,
            morning_wall_offset_s=h0 * 3600,
            afternoon_wall_offset_s=h0 * 3600,
            has_price_limits=False,
            qty_scale=100_000,
            qty_unit=unit,
            tick_size_cents=1,
            price_scale=ps,
            lot_size=1,
            default_maker_fee_bps=1.0,
            default_taker_fee_bps=2.5,
            default_stamp_duty_bps=0.0,
            default_sim_qty=10_000,
        )
        CALENDARS[cid] = cal
        return cal
    return CALENDARS["CN_ASHARE"]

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
    """Parse market timestamp into session_us for CN_ASHARE*, US_NASDAQ, CME_*, or CRYPTO_UTC slices."""
    cal = get_calendar(calendar)
    if cal.is_ashare:
        return parse_a_share_time(raw)
    if raw is None:
        return None
    s = str(raw).strip()
    if not s:
        return None
    max_u = cal.day_buffer_end_s * SECOND
    wall_off_s = cal.morning_wall_offset_s
    if ":" in s:
        m = _HMS_RE.search(s)
        if not m:
            return None
        hh, mm, ss = int(m.group(1)), int(m.group(2)), int(m.group(3))
        frac = (m.group(4) or "")[:6].ljust(6, "0")
        wall_us = (hh * 3600 + mm * 60 + ss) * SECOND + int(frac)
        rel = wall_us - wall_off_s * SECOND
        if 0 <= rel <= max_u:
            return rel
        return None
    try:
        v = float(s)
        if wall_off_s <= v <= wall_off_s + cal.day_buffer_end_s:
            return int(round((v - wall_off_s) * SECOND))
        if 0 <= v <= max_u:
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
