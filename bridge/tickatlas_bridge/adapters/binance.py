"""Real Binance BTCUSDT L2 Incremental + Raw Trades Adapter (Tardis Free 1st-of-Month Archive).

Ingests genuine microsecond-precision Binance Spot / Futures order book increments + trades
without downsampling, sliced cleanly to any UTC hour window (e.g. 00–04, 04–08, 12–16 UTC):

  1. Exact Opening-Book State at `start_hour`:
     Uses vectorized DuckDB `arg_max(amount, rn)` from the latest `is_snapshot = true` up to
     `slice_start_us` so mid-day slices (e.g. 12:00–16:00 UTC) begin with 100% accurate depth.
  2. Lossless Raw Microsecond Tick Stream inside `[start_hour, end_hour)`:
     Preserves every Top-40 active price-level update and every raw trade with exact aggressor
     side (`buy` / `sell`) and fixed-point fractional quantity (`qty_scale = 100_000`, 0.00001 BTC).
  3. Trade-vs-Cancel Separation in Native Rust (`ta_normalize_binance_l2`):
     Prevents trade-induced depth reductions from polluting `cancel_vol` and `>10-level far_cancel`.
  4. Automatic ZSTD Parquet Staging for Large `.csv.gz` Archives:
     Converts 100MB+ `.csv.gz` once into compact typed Parquet so switching between any of the
     6 daily 4-hour slices runs via Parquet predicate pushdown in milliseconds.
"""

from __future__ import annotations

import os
from pathlib import Path
import re
from typing import Any
from urllib.request import Request, urlopen

import duckdb
import numpy as np

from ..engine.clock import SECOND, get_calendar, make_crypto_calendar_id
from ..engine.rust_backend import normalize_binance_l2_rust
from .dual_csv import RawMergedStream
from .schema import DataAuditReport, DataCapabilities, infer_target_price_scale

TARDIS_BASE = "https://datasets.tardis.dev/v1"

BINANCE_CATALOG: dict[str, dict[str, Any]] = {
    "BTCUSDT": {
        "symbol": "BTCUSDT",
        "base_asset": "BTC",
        "name": "Bitcoin / Tether (Binance Spot)",
        "market": "spot",
        "tardis_exchange": "binance",
        "date": "2025-01-01",
        "l2_size_mb": 101.1,
        "trades_size_mb": 12.5,
        "qty_scale": 100_000,
        "slices": [
            {"label": "00–04 UTC (亚盘早段)", "startHour": 0, "endHour": 4},
            {"label": "04–08 UTC (亚盘午后)", "startHour": 4, "endHour": 8},
            {"label": "08–12 UTC (欧盘开盘)", "startHour": 8, "endHour": 12},
            {"label": "12–16 UTC (欧美重叠)", "startHour": 12, "endHour": 16},
            {"label": "16–20 UTC (美盘主力)", "startHour": 16, "endHour": 20},
            {"label": "20–24 UTC (美盘尾盘)", "startHour": 20, "endHour": 24},
        ],
        "desc": "Binance 真实 L2 逐笔增量盘口 + 逐笔真实主动成交 (2025-01-01 · 6×4h 无压缩微秒切片)",
    },
}


def _download_file(url: str, dest: Path, timeout: int = 180) -> Path:
    dest.parent.mkdir(parents=True, exist_ok=True)
    req = Request(url, headers={"User-Agent": "TickAtlas/0.7 (Real Binance Tardis L2 Loader)"})
    tmp = dest.with_suffix(dest.suffix + ".part")
    try:
        with urlopen(req, timeout=timeout) as resp, tmp.open("wb") as fh:
            while True:
                chunk = resp.read(512 * 1024)
                if not chunk:
                    break
                fh.write(chunk)
        os.replace(tmp, dest)
        return dest
    except Exception:
        tmp.unlink(missing_ok=True)
        raise


def ensure_binance_files(
    cache_dir: Path,
    symbol: str = "BTCUSDT",
    date: str | None = None,
    market: str = "spot",
) -> tuple[Path, Path, dict[str, Any]]:
    """Ensure Tardis Binance L2 incremental + trades archives are cached locally (and staged as Parquet)."""
    sym = symbol.strip().upper()
    info = dict(BINANCE_CATALOG.get(sym, BINANCE_CATALOG["BTCUSDT"]))
    dt_str = (date or info["date"]).strip()
    m_dt = re.match(r"^(\d{4})-(\d{2})-(\d{2})$", dt_str)
    if not m_dt:
        raise ValueError(f"日期格式应为 YYYY-MM-DD（如 2025-01-01），收到: {dt_str}")
    yyyy, mm, dd = m_dt.group(1), m_dt.group(2), m_dt.group(3)
    tardis_ex = "binance-futures" if market.lower() in ("futures", "um", "perp") else "binance"
    info["symbol"] = sym
    info["date"] = dt_str
    info["market"] = "futures" if tardis_ex == "binance-futures" else "spot"
    info["tardis_exchange"] = tardis_ex

    bdir = cache_dir / "binance" / f"{tardis_ex}_{sym}_{dt_str}"
    bdir.mkdir(parents=True, exist_ok=True)

    l2_gz = bdir / f"{sym}_{dt_str}_incremental_book_L2.csv.gz"
    tr_gz = bdir / f"{sym}_{dt_str}_trades.csv.gz"

    if not l2_gz.exists() or l2_gz.stat().st_size < 10_000:
        if os.environ.get("TICKATLAS_OFFLINE") == "1":
            raise OSError(f"Offline mode: Binance L2 file not cached ({l2_gz})")
        url_l2 = f"{TARDIS_BASE}/{tardis_ex}/incremental_book_L2/{yyyy}/{mm}/{dd}/{sym}.csv.gz"
        _download_file(url_l2, l2_gz)

    if not tr_gz.exists() or tr_gz.stat().st_size < 1_000:
        if os.environ.get("TICKATLAS_OFFLINE") == "1":
            raise OSError(f"Offline mode: Binance trades file not cached ({tr_gz})")
        url_tr = f"{TARDIS_BASE}/{tardis_ex}/trades/{yyyy}/{mm}/{dd}/{sym}.csv.gz"
        _download_file(url_tr, tr_gz)

    return l2_gz, tr_gz, info


def _ensure_typed_parquet(src: Path, kind: str, qty_scale: int, price_scale: int = 100) -> Path:
    """Convert large Tardis .csv.gz once into compact typed ZSTD Parquet for fast multi-slice pushdown."""
    if src.suffix.lower() == ".parquet" or src.stat().st_size < 4 * 1024 * 1024:
        return src
    p_suffix = f"_p{price_scale}" if price_scale != 100 else ""
    pq_path = src.with_name(f"{src.stem.replace('.csv', '')}_typed_q{qty_scale}{p_suffix}.parquet")
    if pq_path.exists() and pq_path.stat().st_size > 10_000:
        return pq_path
    tmp_pq = pq_path.with_suffix(".parquet.part")
    con = duckdb.connect(":memory:")
    try:
        if kind == "l2":
            con.execute(
                f"""
                COPY (
                    SELECT
                        row_number() OVER () AS rn,
                        CAST(timestamp AS BIGINT) AS ts_us,
                        CAST(is_snapshot AS BOOLEAN) AS is_snap,
                        CASE WHEN lower(side) = 'bid' THEN 1::TINYINT ELSE (-1)::TINYINT END AS side,
                        CAST(ROUND(CAST(price AS DOUBLE) * {price_scale}.0) AS INTEGER) AS tick,
                        CAST(ROUND(CAST(amount AS DOUBLE) * {qty_scale}.0) AS BIGINT) AS qty
                    FROM read_csv('{src.as_posix()}', header=true)
                    WHERE price IS NOT NULL AND amount IS NOT NULL
                ) TO '{tmp_pq.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 250000)
                """
            )
        else:
            con.execute(
                f"""
                COPY (
                    SELECT
                        row_number() OVER () AS rn,
                        CAST(timestamp AS BIGINT) AS ts_us,
                        CASE WHEN lower(side) = 'buy' THEN 1::TINYINT ELSE (-1)::TINYINT END AS side,
                        CAST(ROUND(CAST(price AS DOUBLE) * {price_scale}.0) AS INTEGER) AS tick,
                        CAST(ROUND(CAST(amount AS DOUBLE) * {qty_scale}.0) AS BIGINT) AS qty
                    FROM read_csv('{src.as_posix()}', header=true)
                    WHERE price IS NOT NULL AND amount IS NOT NULL
                ) TO '{tmp_pq.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 250000)
                """
            )
        os.replace(tmp_pq, pq_path)
        return pq_path
    except Exception:
        tmp_pq.unlink(missing_ok=True)
        raise
    finally:
        con.close()


def _detect_binance_price_scale(l2_p: Path, sym: str, requested: int | None) -> int:
    if requested is not None and int(requested) >= 100:
        return int(requested)
    if l2_p.suffix.lower() == ".parquet":
        return 100
    con = duckdb.connect(":memory:")
    try:
        rows = con.execute(
            f"SELECT CAST(price AS DOUBLE) FROM read_csv('{l2_p.as_posix()}', header=true) WHERE price IS NOT NULL LIMIT 250"
        ).fetchall()
        samples = [float(r[0]) for r in rows if r[0] is not None and float(r[0]) > 0]
        return infer_target_price_scale(samples, symbol=sym, is_etf=False, requested=requested)
    except Exception:
        return 100
    finally:
        con.close()


def _infer_base_asset(symbol: str) -> str:
    s = symbol.upper()
    for quote in ("USDT", "USDC", "FDUSD", "BUSD", "USD"):
        if s.endswith(quote) and len(s) > len(quote):
            return s[: -len(quote)]
    return s[:3] or "BTC"


def load_binance_tardis_slice(
    l2_path: str,
    trades_path: str | None = None,
    symbol: str | None = None,
    dataset_date: str | None = None,
    start_hour: int = 0,
    end_hour: int = 4,
    market: str = "spot",
    max_keep_levels: int = 40,
    target_price_scale: int | None = None,
) -> RawMergedStream:
    """Load an exact microsecond raw-tick UTC slice from Binance Tardis L2 + trades CSV/CSV.GZ/Parquet."""
    l2_p = Path(l2_path).expanduser().resolve()
    if not l2_p.exists():
        raise FileNotFoundError(f"Binance L2 文件不存在: {l2_p}")
    tr_p = Path(trades_path).expanduser().resolve() if trades_path else None
    if tr_p is not None and not tr_p.exists():
        tr_p = None

    h0 = max(0, min(23, int(start_hour)))
    h1 = max(h0 + 1, min(24, int(end_hour)))

    sym = (symbol or l2_p.name.split("_")[0].split(".")[0] or "BTCUSDT").upper()
    base_asset = _infer_base_asset(sym)
    px_scale = _detect_binance_price_scale(l2_p, sym, target_price_scale)
    cal_id = make_crypto_calendar_id(h0, h1, base_asset, price_scale=px_scale)
    cal = get_calendar(cal_id)
    qty_scale = cal.qty_scale

    # Stage large .csv.gz archives once as typed ZSTD Parquet for fast multi-slice queries
    l2_src = _ensure_typed_parquet(l2_p, "l2", qty_scale, price_scale=px_scale)
    tr_src = _ensure_typed_parquet(tr_p, "trades", qty_scale, price_scale=px_scale) if tr_p is not None else None

    con = duckdb.connect(":memory:")
    try:
        if l2_src.suffix.lower() == ".parquet":
            con.execute(f"CREATE VIEW raw_l2 AS SELECT * FROM read_parquet('{l2_src.as_posix()}')")
        else:
            con.execute(
                f"""
                CREATE VIEW raw_l2 AS
                SELECT
                    row_number() OVER () AS rn,
                    CAST(timestamp AS BIGINT) AS ts_us,
                    CAST(is_snapshot AS BOOLEAN) AS is_snap,
                    CASE WHEN lower(side) = 'bid' THEN 1::TINYINT ELSE (-1)::TINYINT END AS side,
                    CAST(ROUND(CAST(price AS DOUBLE) * {px_scale}.0) AS INTEGER) AS tick,
                    CAST(ROUND(CAST(amount AS DOUBLE) * {qty_scale}.0) AS BIGINT) AS qty
                FROM read_csv('{l2_src.as_posix()}', header=true)
                WHERE price IS NOT NULL AND amount IS NOT NULL
                """
            )

        if tr_src is not None:
            if tr_src.suffix.lower() == ".parquet":
                con.execute(f"CREATE VIEW raw_tr AS SELECT * FROM read_parquet('{tr_src.as_posix()}')")
            else:
                con.execute(
                    f"""
                    CREATE VIEW raw_tr AS
                    SELECT
                        row_number() OVER () AS rn,
                        CAST(timestamp AS BIGINT) AS ts_us,
                        CASE WHEN lower(side) = 'buy' THEN 1::TINYINT ELSE (-1)::TINYINT END AS side,
                        CAST(ROUND(CAST(price AS DOUBLE) * {px_scale}.0) AS INTEGER) AS tick,
                        CAST(ROUND(CAST(amount AS DOUBLE) * {qty_scale}.0) AS BIGINT) AS qty
                    FROM read_csv('{tr_src.as_posix()}', header=true)
                    WHERE price IS NOT NULL AND amount IS NOT NULL
                    """
                )

        # Resolve exact UTC midnight anchor from the archive timestamps
        min_ts_row = con.execute("SELECT MIN(ts_us) FROM raw_l2").fetchone()
        if not min_ts_row or min_ts_row[0] is None:
            raise ValueError(f"Binance L2 文件为空: {l2_p}")
        day_us = 86_400 * SECOND
        day_start_us = (int(min_ts_row[0]) // day_us) * day_us
        slice_start_us = day_start_us + h0 * 3600 * SECOND
        slice_end_us = day_start_us + h1 * 3600 * SECOND
        max_rel_us = cal.day_buffer_end_s * SECOND - 1

        # 1. Exact opening-book state at slice_start_us via latest snapshot + arg_max incremental replay
        ob_data = con.execute(
            f"""
            WITH last_snap AS (
                SELECT COALESCE(MAX(ts_us), -1) AS snap_ts
                FROM raw_l2
                WHERE is_snap AND ts_us <= {slice_start_us}
            ),
            latest_lvl AS (
                SELECT side, tick, arg_max(qty, rn) AS qty
                FROM raw_l2, last_snap
                WHERE snap_ts >= 0 AND ts_us >= snap_ts AND ts_us <= {slice_start_us}
                GROUP BY side, tick
            )
            SELECT side, tick, qty
            FROM latest_lvl
            WHERE qty > 0 AND tick > 0
            """
        ).fetchnumpy()

        # Strictly causal: do NOT pre-filter L2 updates using full-slice future trade min/max prices;
        # native Rust `ta_normalize_binance_l2` maintains an exact O(1) causal Top-K rolling window.
        # 2. Extract raw microsecond L2 updates/snapshots & trades inside [slice_start_us, slice_end_us)
        # Trade gets prio=1 BEFORE same-us L2 update (prio=2) so recent_fills separates trades from cancels!
        l2_ts_op = ">" if len(ob_data["tick"]) > 0 else ">="
        if tr_src is not None:
            merged = con.execute(
                f"""
                SELECT ts_rel, ev_kind, side, tick, qty
                FROM (
                    SELECT
                        LEAST({max_rel_us}, GREATEST(0, ts_us - {slice_start_us})) AS ts_rel,
                        CASE WHEN is_snap THEN 1::UTINYINT ELSE 0::UTINYINT END AS ev_kind,
                        CASE WHEN is_snap THEN 0::TINYINT ELSE 2::TINYINT END AS prio,
                        rn,
                        side,
                        tick,
                        qty
                    FROM raw_l2
                    WHERE ts_us {l2_ts_op} {slice_start_us} AND ts_us < {slice_end_us}
                    UNION ALL
                    SELECT
                        LEAST({max_rel_us}, GREATEST(0, ts_us - {slice_start_us})) AS ts_rel,
                        2::UTINYINT AS ev_kind,
                        1::TINYINT AS prio,
                        rn,
                        side,
                        tick,
                        qty
                    FROM raw_tr
                    WHERE ts_us >= {slice_start_us} AND ts_us < {slice_end_us} AND qty > 0 AND tick > 0
                )
                ORDER BY ts_rel, prio, rn
                """
            ).fetchnumpy()
        else:
            merged = con.execute(
                f"""
                SELECT
                    LEAST({max_rel_us}, GREATEST(0, ts_us - {slice_start_us})) AS ts_rel,
                    CASE WHEN is_snap THEN 1::UTINYINT ELSE 0::UTINYINT END AS ev_kind,
                    side,
                    tick,
                    qty
                FROM raw_l2
                WHERE ts_us {l2_ts_op} {slice_start_us} AND ts_us < {slice_end_us}
                ORDER BY ts_rel, rn
                """
            ).fetchnumpy()
    finally:
        con.close()

    ev_ts = np.asarray(merged["ts_rel"], dtype=np.int64)
    ev_kind = np.asarray(merged["ev_kind"], dtype=np.uint8)
    ev_side = np.asarray(merged["side"], dtype=np.int8)
    ev_tick = np.asarray(merged["tick"], dtype=np.int32)
    ev_qty = np.asarray(merged["qty"], dtype=np.int64)

    if len(ev_ts) == 0:
        raise ValueError(f"时间切片 {h0:02d}:00–{h1:02d}:00 UTC 内未找到有效 Binance 行情数据")

    norm = normalize_binance_l2_rust(
        np.asarray(ob_data["side"], dtype=np.int8),
        np.asarray(ob_data["tick"], dtype=np.int32),
        np.asarray(ob_data["qty"], dtype=np.int64),
        ev_ts,
        ev_kind,
        ev_side,
        ev_tick,
        ev_qty,
        max_keep_levels=max_keep_levels,
    )

    ts_us = norm["ts_us"]
    n_tot = len(ts_us)
    seq = np.arange(1, n_tot + 1, dtype=np.int64)
    n_raw_trades = int(np.count_nonzero(ev_kind == 2))
    n_raw_l2 = int(np.count_nonzero(ev_kind != 2))

    dt_label = dataset_date or (
        re.search(r"(\d{4}-\d{2}-\d{2})", l2_p.name).group(1) if re.search(r"(\d{4}-\d{2}-\d{2})", l2_p.name) else ""
    )
    ex_label = "BINANCE_FUTURES" if market.lower() in ("futures", "um", "perp") else "BINANCE"

    audit = DataAuditReport(
        raw_order_rows=n_raw_l2,
        raw_trade_rows=n_raw_trades,
        canonical_events=n_tot,
        continuous_events=n_tot - norm["n_seed"],
        detected_price_scale=1,
        warnings=[
            f"真实 Binance L2 原始微秒逐笔切片 ({dt_label} {h0:02d}:00–{h1:02d}:00 UTC)："
            f"切片起点还原 {norm['n_seed']:,} 档存量深度，保留 {n_raw_trades:,} 笔真实主被动成交，数量定点缩放 ×{qty_scale:,} (精度 0.00001 {base_asset})。"
            f"（Binance 协议为 L2 MBP，不含单笔 OrderID，已自动关闭 L3 砖块并启用动态价格分桶）"
        ],
    )
    caps = DataCapabilities(
        exchange=ex_label,
        symbol=sym,
        book_type="L2_BINANCE_MBP",
        has_aggressor=True,
        has_order_lifecycle=False,
        has_call_auction=False,
        max_depth=max_keep_levels,
        time_unit="us",
        source_files=[str(l2_p)] + ([str(tr_p)] if tr_p else []),
        calendar=cal_id,
        currency="$",
        dataset_date=dt_label,
        data_source=f"Binance {market.title()} L2 + Trades (Tardis {dt_label})",
    )
    return RawMergedStream(
        exchange=ex_label,
        symbol=sym,
        n=n_tot,
        ts_us=ts_us,
        seq=seq,
        raw_kind=norm["raw_kind"],
        primary_id=norm["primary_id"],
        secondary_id=norm["secondary_id"],
        side=norm["side"],
        tick=norm["tick"],
        qty=norm["qty"],
        ord_type=norm["ord_type"],
        capabilities=caps,
        audit=audit,
        calendar=cal_id,
    )
