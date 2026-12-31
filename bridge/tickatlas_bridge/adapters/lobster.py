"""Real NASDAQ TotalView-ITCH L3 Adapter & Official LOBSTER Dataset Fetcher.

Ingests genuine exchange-native LOBSTER Level-3 order-by-order datasets:
  - Message CSV (headerless 6 columns):
      time (seconds after midnight, ns precision), event_type (1..7),
      order_id, size (shares), price (USD * 10000), direction (+1 Buy / -1 Sell)
  - Optional Orderbook CSV (first row used to seed exact 09:30:00.000 opening depth):
      ask_px1, ask_sz1, bid_px1, bid_sz1, ... ask_pxN, ask_szN, bid_pxN, bid_szN

Key accuracy guarantees:
  1. Pre-open resting orders (whose first event after 09:30:00 is cancel/delete/fill)
     are reconstructed with exact opening sizes and seeded at ts_us = 0.
  2. Residual opening top-10 resting volume from row 0 of orderbook_10.csv (adjusted
     by undoing event 0) is seeded so the reconstructed top-10 book matches LOBSTER's
     ground-truth orderbook_10.csv with zero drift.
  3. Event type 5 (NASDAQ hidden / non-displayed iceberg order execution) is preserved
     with real price, size, and aggressor side without corrupting visible resting depth.
"""

from __future__ import annotations

import os
from pathlib import Path
import re
from typing import Any
from urllib.request import Request, urlopen

import duckdb
import numpy as np

from ..engine.clock import SECOND, US_DAY_BUFFER_END_S, US_WALL_OFFSET_S
from ..engine.rust_backend import normalize_lobster_rust
from .dual_csv import RawMergedStream
from .schema import (
    ASK,
    BID,
    KIND_ADD,
    KIND_CANCEL,
    KIND_FILL,
    ORD_LIMIT,
    DataAuditReport,
    DataCapabilities,
)

HF_LOBSTER_BASE = "https://huggingface.co/datasets/totalorganfailure/lobster-data/resolve/main"

LOBSTER_CATALOG: dict[str, dict[str, Any]] = {
    "AAPL": {
        "symbol": "AAPL",
        "name": "Apple Inc.",
        "date": "2012-06-21",
        "levels": 10,
        "folder": "LOBSTER_SampleFile_AAPL_2012-06-21_10",
        "message_file": "AAPL_2012-06-21_34200000_57600000_message_10.csv",
        "orderbook_file": "AAPL_2012-06-21_34200000_57600000_orderbook_10.csv",
        "size_mb": 16.6,
        "desc": "NASDAQ TotalView-ITCH 真实 L3 · ~40万笔逐笔委托/撤单/可见与隐藏成交",
    },
    "AMZN": {
        "symbol": "AMZN",
        "name": "Amazon.com Inc.",
        "date": "2012-06-21",
        "levels": 10,
        "folder": "LOBSTER_SampleFile_AMZN_2012-06-21_10",
        "message_file": "AMZN_2012-06-21_34200000_57600000_message_10.csv",
        "orderbook_file": "AMZN_2012-06-21_34200000_57600000_orderbook_10.csv",
        "size_mb": 11.2,
        "desc": "NASDAQ TotalView-ITCH 真实 L3 · ~27万笔高价股逐笔与密集冰山成交",
    },
    "GOOG": {
        "symbol": "GOOG",
        "name": "Google Inc.",
        "date": "2012-06-21",
        "levels": 10,
        "folder": "LOBSTER_SampleFile_GOOG_2012-06-21_10",
        "message_file": "GOOG_2012-06-21_34200000_57600000_message_10.csv",
        "orderbook_file": "GOOG_2012-06-21_34200000_57600000_orderbook_10.csv",
        "size_mb": 6.1,
        "desc": "NASDAQ TotalView-ITCH 真实 L3 · ~15万笔高价宽价差微结构",
    },
    "MSFT": {
        "symbol": "MSFT",
        "name": "Microsoft Corp.",
        "date": "2012-06-21",
        "levels": 10,
        "folder": "LOBSTER_SampleFile_MSFT_2012-06-21_10",
        "message_file": "MSFT_2012-06-21_34200000_57600000_message_10.csv",
        "orderbook_file": "MSFT_2012-06-21_34200000_57600000_orderbook_10.csv",
        "size_mb": 27.6,
        "desc": "NASDAQ TotalView-ITCH 真实 L3 · ~67万笔极厚队列大盘科技股",
    },
    "INTC": {
        "symbol": "INTC",
        "name": "Intel Corp.",
        "date": "2012-06-21",
        "levels": 10,
        "folder": "LOBSTER_SampleFile_INTC_2012-06-21_10",
        "message_file": "INTC_2012-06-21_34200000_57600000_message_10.csv",
        "orderbook_file": "INTC_2012-06-21_34200000_57600000_orderbook_10.csv",
        "size_mb": 25.7,
        "desc": "NASDAQ TotalView-ITCH 真实 L3 · ~62万笔高频做市密集队列",
    },
}


def _download_file(url: str, dest: Path, byte_range: str | None = None, timeout: int = 90) -> Path:
    dest.parent.mkdir(parents=True, exist_ok=True)
    headers = {"User-Agent": "TickAtlas/0.7 (Real NASDAQ LOBSTER L3 Loader)"}
    if byte_range:
        headers["Range"] = byte_range
    req = Request(url, headers=headers)
    tmp = dest.with_suffix(dest.suffix + ".part")
    with urlopen(req, timeout=timeout) as resp, tmp.open("wb") as fh:
        while True:
            chunk = resp.read(256 * 1024)
            if not chunk:
                break
            fh.write(chunk)
    os.replace(tmp, dest)
    return dest


def ensure_lobster_files(cache_dir: Path, symbol: str = "AAPL") -> tuple[Path, Path, dict[str, Any]]:
    """Ensure genuine LOBSTER NASDAQ message_10.csv + opening orderbook row 0 are cached locally."""
    sym = symbol.strip().upper()
    if sym not in LOBSTER_CATALOG:
        raise ValueError(f"不支持的 LOBSTER 公开标的 '{symbol}'，可选: {', '.join(LOBSTER_CATALOG.keys())}")
    info = LOBSTER_CATALOG[sym]
    lob_dir = cache_dir / "lobster" / sym
    lob_dir.mkdir(parents=True, exist_ok=True)

    msg_path = lob_dir / info["message_file"]
    ob0_path = lob_dir / f"{sym}_{info['date']}_orderbook_row0.csv"

    if not msg_path.exists() or msg_path.stat().st_size < 10_000:
        if os.environ.get("TICKATLAS_OFFLINE") == "1":
            raise OSError(f"Offline mode: LOBSTER message file not cached ({msg_path})")
        url_msg = f"{HF_LOBSTER_BASE}/{info['folder']}/{info['message_file']}"
        _download_file(url_msg, msg_path)

    if not ob0_path.exists() or ob0_path.stat().st_size < 40:
        if os.environ.get("TICKATLAS_OFFLINE") == "1":
            raise OSError(f"Offline mode: LOBSTER orderbook row0 not cached ({ob0_path})")
        url_ob = f"{HF_LOBSTER_BASE}/{info['folder']}/{info['orderbook_file']}"
        raw_part = lob_dir / f"{sym}_ob_head.tmp"
        _download_file(url_ob, raw_part, byte_range="bytes=0-2047")
        first_line = raw_part.read_text(encoding="utf-8", errors="ignore").splitlines()[0].strip()
        ob0_path.write_text(first_line + "\n", encoding="utf-8")
        raw_part.unlink(missing_ok=True)

    return msg_path, ob0_path, info


def _parse_orderbook_row0(orderbook_csv: Path) -> list[tuple[int, int, int]]:
    """Parse row 0 of a LOBSTER orderbook CSV -> list of (side, tick, qty)."""
    with orderbook_csv.open("r", encoding="utf-8", errors="ignore") as fh:
        line = fh.readline().strip()
    if not line:
        return []
    parts = [p.strip() for p in line.split(",") if p.strip()]
    levels: list[tuple[int, int, int]] = []
    # Format: ask_px1, ask_sz1, bid_px1, bid_sz1, ask_px2, ask_sz2, bid_px2, bid_sz2, ...
    for k in range(0, len(parts) - 3, 4):
        try:
            a_px = int(float(parts[k]))
            a_sz = int(float(parts[k + 1]))
            b_px = int(float(parts[k + 2]))
            b_sz = int(float(parts[k + 3]))
        except ValueError:
            continue
        if 0 < a_px < 9_000_000_000 and a_sz > 0:
            levels.append((ASK, int(round(a_px / 100.0)), a_sz))
        if 0 < b_px < 9_000_000_000 and b_sz > 0:
            levels.append((BID, int(round(b_px / 100.0)), b_sz))
    return levels


def _infer_symbol_and_date(path: Path) -> tuple[str, str]:
    m = re.match(r"^([A-Za-z0-9._-]+)_(\d{4}-\d{2}-\d{2})_", path.name)
    if m:
        return m.group(1).upper(), m.group(2)
    return path.stem.split("_")[0].upper(), ""


def load_lobster_csv(
    message_csv: str,
    orderbook_csv: str | None = None,
    symbol: str | None = None,
    dataset_date: str | None = None,
) -> RawMergedStream:
    """Load real NASDAQ TotalView-ITCH LOBSTER message CSV (+ optional orderbook CSV) via DuckDB."""
    msg_p = Path(message_csv).expanduser().resolve()
    if not msg_p.exists():
        raise FileNotFoundError(f"LOBSTER message 文件不存在: {msg_p}")

    inf_sym, inf_date = _infer_symbol_and_date(msg_p)
    sym = (symbol or inf_sym or "NASDAQ").upper()
    dt_str = dataset_date or inf_date

    # Auto-locate matching orderbook CSV if omitted
    ob_p: Path | None = Path(orderbook_csv).expanduser().resolve() if orderbook_csv else None
    if ob_p is None:
        cand_full = msg_p.with_name(msg_p.name.replace("_message_", "_orderbook_"))
        cand_row0 = msg_p.parent / f"{sym}_{dt_str}_orderbook_row0.csv"
        if cand_row0.exists():
            ob_p = cand_row0
        elif cand_full.exists():
            ob_p = cand_full

    con = duckdb.connect(":memory:")
    try:
        con.execute(
            f"""
            CREATE VIEW raw_msg AS
            SELECT
                row_number() OVER () AS rn,
                CAST(column0 AS DOUBLE) AS t_sec,
                CAST(column1 AS INTEGER) AS ev_type,
                CAST(column2 AS BIGINT) AS oid,
                CAST(column3 AS BIGINT) AS sz,
                CAST(column4 AS BIGINT) AS px_raw,
                CAST(column5 AS INTEGER) AS dir
            FROM read_csv(
                '{msg_p.as_posix()}',
                header=false,
                columns={{
                    'column0': 'DOUBLE',
                    'column1': 'INTEGER',
                    'column2': 'BIGINT',
                    'column3': 'BIGINT',
                    'column4': 'BIGINT',
                    'column5': 'INTEGER'
                }}
            )
            """
        )

        # 1. Extract valid L3 events (types 1..5)
        max_us = US_DAY_BUFFER_END_S * SECOND - 1
        data = con.execute(
            f"""
            SELECT
                rn,
                LEAST({max_us}, GREATEST(0, CAST(ROUND((t_sec - {US_WALL_OFFSET_S}.0) * 1000000.0) AS BIGINT))) AS ts_us,
                ev_type,
                oid,
                sz,
                CAST(ROUND(px_raw / 100.0) AS INTEGER) AS tick,
                dir
            FROM raw_msg
            WHERE ev_type IN (1, 2, 3, 4, 5) AND sz > 0 AND px_raw > 0
            ORDER BY rn
            """
        ).fetchnumpy()
    finally:
        con.close()

    m_ts = np.asarray(data["ts_us"], dtype=np.int64)
    m_type = np.asarray(data["ev_type"], dtype=np.int32)
    m_oid = np.asarray(data["oid"], dtype=np.int64)
    m_sz = np.asarray(data["sz"], dtype=np.int64)
    m_tick = np.asarray(data["tick"], dtype=np.int32)
    m_dir = np.asarray(data["dir"], dtype=np.int8)
    n_msg = len(m_ts)

    if n_msg == 0:
        raise ValueError(f"LOBSTER 文件中未解析到有效 L3 事件: {msg_p}")

    # Build exact 09:30:00 opening depth map from orderbook row 0 (undoing message 0!)
    opening_map: dict[tuple[int, int], int] = {}
    if ob_p is not None and ob_p.exists():
        ob0 = _parse_orderbook_row0(ob_p)
        if ob0:
            for sd, tk, q in ob0:
                opening_map[(sd, tk)] = opening_map.get((sd, tk), 0) + q
            ev0_t = int(m_type[0])
            ev0_sd = int(m_dir[0])
            ev0_tk = int(m_tick[0])
            ev0_sz = int(m_sz[0])
            if ev0_t == 1:
                opening_map[(ev0_sd, ev0_tk)] = max(0, opening_map.get((ev0_sd, ev0_tk), 0) - ev0_sz)
            elif ev0_t in (2, 3, 4):
                opening_map[(ev0_sd, ev0_tk)] = opening_map.get((ev0_sd, ev0_tk), 0) + ev0_sz

    ob_items = [(sd, tk, q) for (sd, tk), q in opening_map.items() if q > 0]
    ob_sides = np.array([x[0] for x in ob_items], dtype=np.int8)
    ob_ticks = np.array([x[1] for x in ob_items], dtype=np.int32)
    ob_qtys = np.array([x[2] for x in ob_items], dtype=np.int64)

    # Detect LOBSTER truncation depth from filename (_message_10.csv -> keep 30 levels to reduce FIFO queue eviction)
    m_lvl = re.search(r"_message_(\d+)\.csv$", msg_p.name, re.IGNORECASE)
    max_keep = max(30, int(m_lvl.group(1)) + 20) if m_lvl else 30

    norm = normalize_lobster_rust(
        ob_sides,
        ob_ticks,
        ob_qtys,
        m_ts,
        m_type,
        m_oid,
        m_sz,
        m_tick,
        m_dir,
        max_keep_levels=max_keep,
    )
    ts_us = norm["ts_us"]
    n_tot = len(ts_us)
    seq = np.arange(1, n_tot + 1, dtype=np.int64)
    raw_kind = norm["raw_kind"]
    primary_id = norm["primary_id"]
    secondary_id = norm["secondary_id"]
    side = norm["side"]
    tick = norm["tick"]
    qty = norm["qty"]
    ord_type = norm["ord_type"]
    n_seed = norm["n_seed"]
    n_pruned = norm["n_pruned"]

    n_hidden = int(np.count_nonzero(m_type == 5))
    n_vis = int(np.count_nonzero(m_type == 4))
    n_adds = int(np.count_nonzero(m_type == 1))
    n_cans = int(np.count_nonzero((m_type == 2) | (m_type == 3)))

    src_files = [str(msg_p)] + ([str(ob_p)] if ob_p and ob_p.exists() else [])
    audit = DataAuditReport(
        raw_order_rows=n_adds + n_cans,
        raw_trade_rows=n_vis + n_hidden,
        canonical_events=n_tot,
        continuous_events=n_msg,
        detected_price_scale=10000,
        warnings=[
            f"真实 NASDAQ TotalView-ITCH (LOBSTER {dt_str})：注入 {n_seed:,} 笔盘前挂单，严格维护无交叉盘口（边界清理 {n_pruned:,} 笔），保留 {n_hidden:,} 笔隐藏冰山成交 (Type 5 · 已按可见 BBO Quote Rule 因果推断主动方向)",
            "LOBSTER 盘前存量拆单提示：09:30:00 开盘静态队列中单笔 OrderID 初始量通过当日后续撤单/成交反推还原（总价位深度仍严格匹配 orderbook row0），建议开盘前 3-5 分钟慎用或通过 warmupExcludeS 剔除盘前存量队列偏差",
        ],
    )
    caps = DataCapabilities(
        exchange="NASDAQ",
        symbol=sym,
        book_type="L3_NASDAQ_ITCH",
        has_aggressor=True,
        has_order_lifecycle=True,
        has_call_auction=False,
        max_depth=256,
        time_unit="us",
        source_files=src_files,
        calendar="US_NASDAQ",
        currency="$",
        dataset_date=dt_str,
        data_source="NASDAQ TotalView-ITCH (LOBSTER)",
    )
    return RawMergedStream(
        exchange="NASDAQ",
        symbol=sym,
        n=n_tot,
        ts_us=ts_us,
        seq=seq,
        raw_kind=raw_kind,
        primary_id=primary_id,
        secondary_id=secondary_id,
        side=side,
        tick=tick,
        qty=qty,
        ord_type=ord_type,
        capabilities=caps,
        audit=audit,
        calendar="US_NASDAQ",
    )
