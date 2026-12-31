"""Universal CME Globex MDP 3.0 / Databento MBO (True L3) Parquet Adapter.

Ingests genuine order-by-order (MBO / Level 3) futures & equity streams using the
standard Databento MBO schema (`ts_recv, ts_event, action, side, price, size, order_id, symbol`):

  - Out-of-the-box zero-auth CME Globex L3 samples (Hugging Face `ticksstart`):
      * `ES`  — E-mini S&P 500 Futures (`$0.25` tick, thick institutional walls, 19.4M rows)
      * `GC`  — COMEX Gold Futures (`$0.10` tick, crisp liquidity bands, 8.2M rows)
      * `NQ`  — E-mini Nasdaq-100 Futures (`$0.25` tick, high-momentum sweeps)
  - Universal Databento MBO compatibility:
      Any `.parquet` / `.csv` exported from Databento (`GLBX.MDP3` `ZN`/`ES`/`CL`/`GC`,
      `XNAS.ITCH` `SPY`/`QQQ`/`NVDA`) auto-detects contract, price scaling (`1e-9` or float),
      native exchange tick size, and New York timezone (EST/EDT).
  - Exact Pre-Slice Opening Book & FIFO Priority:
      Native Rust `ta_normalize_cme_mbo` replays all pre-slice `R/A/M/C/F` events from
      Sunday open / snapshot so opening depth and original FIFO queue rank at `start_min`
      are 100% preserved, while keeping `Modify` in-place size reductions in-queue.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import math
import os
from pathlib import Path
import re
from typing import Any
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

import duckdb
import numpy as np

from ..engine.clock import SECOND, get_calendar, make_cme_calendar_id
from ..engine.rust_backend import normalize_cme_mbo_rust
from .dual_csv import RawMergedStream
from .schema import DataAuditReport, DataCapabilities, infer_target_price_scale

NY_TZ = ZoneInfo("America/New_York")

CME_CATALOG: dict[str, dict[str, Any]] = {
    "ES": {
        "symbol": "ES",
        "front_symbol": "ESZ6",
        "name": "E-mini S&P 500 期货",
        "exchange": "CME",
        "date": "2026-11-09",
        "tick_size_cents": 25,
        "size_mb": 286.2,
        "hf_repo": "ticksstart/cme-es-futures-order-book-mbo-tick-data-1-day",
        "filename": "es-mbo-2026-11-09.parquet",
        "url": "https://huggingface.co/datasets/ticksstart/cme-es-futures-order-book-mbo-tick-data-1-day/resolve/main/es-mbo-2026-11-09.parquet",
        "default_start_min": 9 * 60 + 30,   # 09:30 NY
        "default_end_min": 10 * 60 + 30,    # 10:30 NY
        "slices": [
            {"label": "08:30–09:30", "desc": "盘前宏观", "startMin": 8 * 60 + 30, "endMin": 9 * 60 + 30},
            {"label": "09:30–10:30", "desc": "美股开盘", "startMin": 9 * 60 + 30, "endMin": 10 * 60 + 30},
            {"label": "10:30–12:00", "desc": "上午主力", "startMin": 10 * 60 + 30, "endMin": 12 * 60},
            {"label": "12:00–14:30", "desc": "午盘博弈", "startMin": 12 * 60, "endMin": 14 * 60 + 30},
            {"label": "14:30–16:00", "desc": "尾盘冲刺", "startMin": 14 * 60 + 30, "endMin": 16 * 60},
        ],
        "desc": "CME Globex 标普500迷你期货真实 L3 MBO（$0.25 厚盘口大单墙 · 带交易所 OrderID）",
    },
    "GC": {
        "symbol": "GC",
        "front_symbol": "GCZ6",
        "name": "COMEX 黄金期货",
        "exchange": "CME",
        "date": "2026-11-09",
        "tick_size_cents": 10,
        "size_mb": 155.8,
        "hf_repo": "ticksstart/cme-gold-gc-futures-order-book-mbo-tick-data-1-day",
        "filename": "gc-mbo-2026-11-09.parquet",
        "url": "https://huggingface.co/datasets/ticksstart/cme-gold-gc-futures-order-book-mbo-tick-data-1-day/resolve/main/gc-mbo-2026-11-09.parquet",
        "default_start_min": 8 * 60 + 20,   # 08:20 NY (COMEX Gold Open)
        "default_end_min": 10 * 60 + 30,    # 10:30 NY
        "slices": [
            {"label": "08:20–10:30", "desc": "COMEX开盘", "startMin": 8 * 60 + 20, "endMin": 10 * 60 + 30},
            {"label": "10:30–13:30", "desc": "美盘中段", "startMin": 10 * 60 + 30, "endMin": 13 * 60 + 30},
            {"label": "13:30–16:00", "desc": "COMEX尾盘", "startMin": 13 * 60 + 30, "endMin": 16 * 60},
        ],
        "desc": "CME COMEX 黄金期货真实 L3 MBO（$0.10 跳动 · 清晰机构挂单墙）",
    },
    "NQ": {
        "symbol": "NQ",
        "front_symbol": "NQU6",
        "name": "E-mini 纳指100 期货",
        "exchange": "CME",
        "date": "2026-08-24",
        "tick_size_cents": 25,
        "size_mb": 369.2,
        "hf_repo": "ticksstart/cme-nq-futures-order-book-mbo-1-day",
        "filename": "nq-mbo-2026-08-24.parquet",
        "url": "https://huggingface.co/datasets/ticksstart/cme-nq-futures-order-book-mbo-1-day/resolve/main/nq-mbo-2026-08-24.parquet",
        "default_start_min": 9 * 60 + 30,
        "default_end_min": 10 * 60 + 30,
        "slices": [
            {"label": "09:30–10:30", "desc": "美股开盘", "startMin": 9 * 60 + 30, "endMin": 10 * 60 + 30},
            {"label": "10:30–12:00", "desc": "上午主力", "startMin": 10 * 60 + 30, "endMin": 12 * 60},
            {"label": "14:30–16:00", "desc": "尾盘冲刺", "startMin": 14 * 60 + 30, "endMin": 16 * 60},
        ],
        "desc": "CME Globex 纳斯达克100迷你期货真实 L3 MBO（$0.25 跳动 · 高频扫盘样本）",
    },
}

_ROOT_TICK_CENTS: dict[str, int] = {
    "ES": 25,
    "MES": 25,
    "NQ": 25,
    "MNQ": 25,
    "GC": 10,
    "MGC": 10,
    "RTY": 10,
    "YM": 100,
    "CL": 1,
    "NG": 1,
}


def _download_file(url: str, dest: Path, timeout: int = 300) -> Path:
    dest.parent.mkdir(parents=True, exist_ok=True)
    req = Request(url, headers={"User-Agent": "TickAtlas/0.7 (CME MBO L3 Loader)"})
    tmp = dest.with_suffix(dest.suffix + ".part")
    try:
        with urlopen(req, timeout=timeout) as resp, tmp.open("wb") as fh:
            while True:
                chunk = resp.read(1024 * 1024)
                if not chunk:
                    break
                fh.write(chunk)
        os.replace(tmp, dest)
        return dest
    except Exception:
        tmp.unlink(missing_ok=True)
        raise


def ensure_cme_file(cache_dir: Path, symbol: str = "ES") -> tuple[Path, dict[str, Any]]:
    """Ensure genuine CME MBO Parquet file is cached locally (auto-downloads from HF on first use)."""
    sym = symbol.strip().upper()
    if sym not in CME_CATALOG:
        raise ValueError(f"不支持的内置 CME 标的: {sym}（可选: {', '.join(CME_CATALOG.keys())}）")
    info = dict(CME_CATALOG[sym])
    cdir = cache_dir / "cme" / sym
    cdir.mkdir(parents=True, exist_ok=True)
    pq_path = cdir / info["filename"]
    if not pq_path.exists() or pq_path.stat().st_size < 100_000:
        if os.environ.get("TICKATLAS_OFFLINE") == "1":
            raise OSError(f"Offline mode: CME MBO file not cached ({pq_path})")
        _download_file(info["url"], pq_path)
    return pq_path, info


def _infer_root_symbol(contract: str) -> str:
    s = contract.strip().upper()
    m = re.match(r"^([A-Z]{1,4})[FGHJKMNQUVXZ]\d{1,2}$", s)
    if m:
        return m.group(1)
    return s


def _detect_tick_size_ticks(ticks: np.ndarray, root_symbol: str, price_scale: int = 100) -> int:
    if root_symbol in _ROOT_TICK_CENTS:
        return max(1, _ROOT_TICK_CENTS[root_symbol] * max(1, price_scale // 100))
    uniq = np.unique(ticks[ticks > 0])
    if len(uniq) < 2:
        return 1
    diffs = np.diff(uniq)
    diffs = diffs[diffs > 0]
    if len(diffs) == 0:
        return 1
    g = int(np.gcd.reduce(diffs[:256]))
    if g in (1, 2, 5, 10, 20, 25, 50, 100, 156, 250, 500, 1000):
        return g
    return 1


def load_cme_mbo_slice(
    mbo_path: str,
    symbol: str | None = None,
    start_min: int | None = None,
    end_min: int | None = None,
    dataset_date: str | None = None,
    tick_size_cents: int | None = None,
    band_ticks_each_side: int = 120,
    target_price_scale: int | None = None,
) -> RawMergedStream:
    """Load an exact microsecond L3 slice from a CME Globex / Databento MBO Parquet or CSV file."""
    p = Path(mbo_path).expanduser().resolve()
    if not p.exists():
        raise FileNotFoundError(f"CME / Databento MBO 文件不存在: {p}")

    is_parquet = p.suffix.lower() == ".parquet"
    con = duckdb.connect(":memory:")
    try:
        if is_parquet:
            con.execute(f"CREATE VIEW raw_mbo AS SELECT * FROM read_parquet('{p.as_posix()}')")
        else:
            con.execute(f"CREATE VIEW raw_mbo AS SELECT * FROM read_csv('{p.as_posix()}', header=true)")

        cols = [r[0] for r in con.execute("DESCRIBE raw_mbo").fetchall()]
        col_lower = {c.lower(): c for c in cols}
        ts_col = col_lower.get("ts_recv") or col_lower.get("ts_event") or col_lower.get("timestamp")
        act_col = col_lower.get("action")
        side_col = col_lower.get("side")
        px_col = col_lower.get("price")
        sz_col = col_lower.get("size") or col_lower.get("qty")
        oid_col = col_lower.get("order_id")
        sym_col = col_lower.get("symbol")

        if not all((ts_col, act_col, side_col, px_col, sz_col, oid_col)):
            raise ValueError(f"文件缺少标准 Databento MBO 必需列 (ts_recv, action, side, price, size, order_id): {cols}")

        # 1. Resolve target outright contract (exclude calendar spreads with '-')
        target_sym: str | None = None
        if sym_col:
            req = symbol.strip().upper() if symbol else None
            if req:
                exact_cnt = con.execute(
                    f'SELECT COUNT(*) FROM raw_mbo WHERE "{sym_col}" = ?', [req]
                ).fetchone()[0]
                if exact_cnt > 0:
                    target_sym = req
                else:
                    # Match front-month outright starting with root symbol (e.g. ES -> ESZ6)
                    cand = con.execute(
                        f"""
                        SELECT "{sym_col}", COUNT(*) AS c
                        FROM raw_mbo
                        WHERE upper("{sym_col}") LIKE ? AND NOT contains("{sym_col}", '-')
                        GROUP BY 1 ORDER BY c DESC LIMIT 1
                        """,
                        [f"{req}%"],
                    ).fetchone()
                    if cand:
                        target_sym = str(cand[0])
            if target_sym is None:
                cand = con.execute(
                    f"""
                    SELECT "{sym_col}", COUNT(*) AS c
                    FROM raw_mbo
                    WHERE "{sym_col}" IS NOT NULL AND NOT contains("{sym_col}", '-')
                    GROUP BY 1 ORDER BY c DESC LIMIT 1
                    """
                ).fetchone()
                if cand:
                    target_sym = str(cand[0])

        esc_sym = target_sym.replace("'", "''") if target_sym else ""
        sym_where = f"\"{sym_col}\" = '{esc_sym}'" if (sym_col and target_sym) else "1=1"
        root_sym = _infer_root_symbol(target_sym or (symbol or p.stem.split("-")[0]))

        # 2. Detect timestamp unit (ns vs us vs timestamp type) and primary NY trading date
        ts_type_row = con.execute(f'SELECT typeof("{ts_col}") FROM raw_mbo LIMIT 1').fetchone()
        ts_type = str(ts_type_row[0]).upper() if ts_type_row else "BIGINT"
        if "TIMESTAMP" in ts_type:
            ts_ns_expr = f'CAST(epoch_ns("{ts_col}") AS BIGINT)'
        else:
            ts_ns_expr = f'CAST("{ts_col}" AS BIGINT)'

        bounds_row = con.execute(
            f'SELECT MIN({ts_ns_expr}), MAX({ts_ns_expr}) FROM raw_mbo WHERE {sym_where}'
        ).fetchone()
        if not bounds_row or bounds_row[0] is None or bounds_row[1] is None:
            raise ValueError(f"MBO 文件中未找到合约 {target_sym or symbol} 的有效事件")
        min_ts_raw, max_ts_raw = int(bounds_row[0]), int(bounds_row[1])
        # Normalize to nanoseconds if file is in microseconds
        ts_mul = 1_000 if max_ts_raw < 10**16 else 1
        min_ns = min_ts_raw * ts_mul
        max_ns = max_ts_raw * ts_mul

        # Use MAX timestamp converted to America/New_York to identify the primary trading date
        # (CME Globex files start Sunday evening and finish Monday 17:00 NY -> max_dt.date() is Monday!)
        max_dt_ny = datetime.fromtimestamp(max_ns / 1e9, tz=timezone.utc).astimezone(NY_TZ)
        min_dt_ny = datetime.fromtimestamp(min_ns / 1e9, tz=timezone.utc).astimezone(NY_TZ)
        trade_date = max_dt_ny.date()

        cat_entry = CME_CATALOG.get(root_sym)
        if start_min is None or end_min is None:
            # Default to catalog RTH slice if it overlaps file; otherwise cover the file's actual span
            def_s = cat_entry["default_start_min"] if cat_entry else 9 * 60 + 30
            def_e = cat_entry["default_end_min"] if cat_entry else 10 * 60 + 30
            s_min = def_s if start_min is None else int(start_min)
            e_min = def_e if end_min is None else int(end_min)
        else:
            s_min = int(start_min)
            e_min = int(end_min)
        s_min = max(0, min(23 * 60 + 45, s_min))
        e_min = max(s_min + 15, min(24 * 60, e_min))

        dt_start_ny = datetime(trade_date.year, trade_date.month, trade_date.day, 0, 0, tzinfo=NY_TZ) + timedelta(minutes=s_min)
        dt_end_ny = datetime(trade_date.year, trade_date.month, trade_date.day, 0, 0, tzinfo=NY_TZ) + timedelta(minutes=e_min)
        slice_start_ns = int(dt_start_ny.timestamp() * 1_000_000_000)
        slice_end_ns = int(dt_end_ny.timestamp() * 1_000_000_000)

        # If a custom user Databento file only spans a short arbitrary window (e.g. 13:30-14:30),
        # auto-snap to the file's actual NY minute window if requested slice has 0 overlap!
        if slice_end_ns <= min_ns or slice_start_ns >= max_ns:
            s_min = min_dt_ny.hour * 60 + min_dt_ny.minute
            e_min = max(s_min + 15, min(24 * 60, max_dt_ny.hour * 60 + max_dt_ny.minute + 1))
            dt_start_ny = datetime(min_dt_ny.year, min_dt_ny.month, min_dt_ny.day, 0, 0, tzinfo=NY_TZ) + timedelta(minutes=s_min)
            dt_end_ny = datetime(min_dt_ny.year, min_dt_ny.month, min_dt_ny.day, 0, 0, tzinfo=NY_TZ) + timedelta(minutes=e_min)
            slice_start_ns = int(dt_start_ny.timestamp() * 1_000_000_000)
            slice_end_ns = int(dt_end_ny.timestamp() * 1_000_000_000)

        # 3. Causally detect price encoding (Databento int64 * 1e9 vs float dollars) & decimal precision
        sample_px_rows = con.execute(
            f"""
            SELECT CAST("{px_col}" AS DOUBLE)
            FROM raw_mbo
            WHERE {sym_where}
              AND CAST("{px_col}" AS DOUBLE) > 0
              AND CAST("{px_col}" AS DOUBLE) < 9e18
              AND "{act_col}" IN ('A', 'F', 'T')
            LIMIT 400
            """
        ).fetchall()
        raw_samples = [float(r[0]) for r in sample_px_rows if r[0] is not None and float(r[0]) > 0]
        med_px = float(np.median(raw_samples)) if raw_samples else 0.0
        is_int64_1e9 = med_px > 1e8
        unit_samples = [p / 1e9 for p in raw_samples] if is_int64_1e9 else raw_samples
        px_scale = infer_target_price_scale(
            unit_samples, symbol=root_sym, is_etf=False, requested=target_price_scale
        )
        px_div_to_tick = (1e9 / px_scale) if is_int64_1e9 else (1.0 / px_scale)

        # 4. Detect feed protocol ('F' fill messages vs 'T'-only) strictly WITHOUT future price MIN/MAX!
        proto_row = con.execute(
            f"""
            SELECT
                COUNT(*) FILTER (WHERE "{act_col}" = 'F') AS n_f,
                COUNT(*) FILTER (WHERE "{act_col}" = 'T') AS n_t
            FROM (
                SELECT "{act_col}"
                FROM raw_mbo
                WHERE {sym_where} AND "{act_col}" IN ('F', 'T')
                LIMIT 2000
            )
            """
        ).fetchone()
        n_f_sample = int(proto_row[0] or 0) if proto_row else 0
        n_t_sample = int(proto_row[1] or 0) if proto_row else 0
        emit_t_as_fill = n_f_sample == 0 and n_t_sample > 0

        # Extract all relevant MBO rows from start of file up to slice_end_ns in STRICT chronological order!
        # (DuckDB parallel Parquet scans can reorder row groups without explicit ORDER BY.)
        seq_col = col_lower.get("sequence")
        order_expr = f'ts_ns, COALESCE(CAST("{seq_col}" AS BIGINT), 0)' if seq_col else "ts_ns"
        slice_end_raw = (slice_end_ns + ts_mul - 1) // ts_mul
        arrs = con.execute(
            f"""
            SELECT
                ({ts_ns_expr} * {ts_mul})::BIGINT AS ts_ns,
                CASE "{act_col}"
                    WHEN 'A' THEN 0::UTINYINT
                    WHEN 'M' THEN 1::UTINYINT
                    WHEN 'C' THEN 2::UTINYINT
                    WHEN 'F' THEN 3::UTINYINT
                    WHEN 'T' THEN 4::UTINYINT
                    WHEN 'R' THEN 5::UTINYINT
                    ELSE 9::UTINYINT
                END AS act,
                CASE "{side_col}"
                    WHEN 'B' THEN 1::TINYINT
                    WHEN 'A' THEN (-1)::TINYINT
                    ELSE 0::TINYINT
                END AS side,
                CASE
                    WHEN CAST("{px_col}" AS DOUBLE) > 0 AND CAST("{px_col}" AS DOUBLE) < 9e18
                    THEN CAST(ROUND(CAST("{px_col}" AS DOUBLE) / {px_div_to_tick}) AS INTEGER)
                    ELSE 0::INTEGER
                END AS tick,
                COALESCE(CAST("{sz_col}" AS BIGINT), 0::BIGINT) AS qty,
                COALESCE(CAST("{oid_col}" AS BIGINT), 0::BIGINT) AS oid
            FROM raw_mbo
            WHERE {sym_where}
              AND "{ts_col}" IS NOT NULL
              AND {ts_ns_expr} < {slice_end_raw}
              AND "{act_col}" IN ('A', 'M', 'C', 'F', 'T', 'R')
            ORDER BY {order_expr}
            """
        ).fetchnumpy()
    finally:
        con.close()

    ev_ts_ns = np.asarray(arrs["ts_ns"], dtype=np.int64)
    ev_act = np.asarray(arrs["act"], dtype=np.uint8)
    ev_side = np.asarray(arrs["side"], dtype=np.int8)
    ev_tick = np.asarray(arrs["tick"], dtype=np.int32)
    ev_qty = np.asarray(arrs["qty"], dtype=np.int64)
    ev_oid = np.asarray(arrs["oid"], dtype=np.int64)

    if len(ev_ts_ns) == 0:
        raise ValueError(f"切片 {s_min // 60:02d}:{s_min % 60:02d}–{e_min // 60:02d}:{e_min % 60:02d} NY 内无有效 MBO 数据")

    # Resolve native exchange tick size causally from contract root or early fills
    early_fill_ticks = ev_tick[(ev_act == 3) | (ev_act == 4)][:512]
    inferred_tick = (
        int(tick_size_cents)
        if tick_size_cents is not None and tick_size_cents > 0
        else _detect_tick_size_ticks(early_fill_ticks, root_sym, price_scale=px_scale)
    )
    cal_id = make_cme_calendar_id(s_min, e_min, tick_size_cents=inferred_tick, price_scale=px_scale)
    cal = get_calendar(cal_id)
    max_rel_us = cal.day_buffer_end_s * SECOND - 1

    # Strictly causal dynamic rolling band radius around live BBO/last-trade (ZERO future min/max lookahead!)
    band_radius_ticks = max(px_scale, int(band_ticks_each_side) * inferred_tick) if band_ticks_each_side > 0 else 0

    norm = normalize_cme_mbo_rust(
        ev_ts_ns,
        ev_act,
        ev_side,
        ev_tick,
        ev_qty,
        ev_oid,
        slice_start_ns=slice_start_ns,
        slice_end_ns=slice_end_ns,
        max_rel_us=max_rel_us,
        band_radius_ticks=band_radius_ticks,
        emit_t_as_fill=emit_t_as_fill,
    )

    ts_us = norm["ts_us"]
    n_tot = len(ts_us)
    if n_tot == 0:
        raise ValueError(f"切片 {s_min // 60:02d}:{s_min % 60:02d}–{e_min // 60:02d}:{e_min % 60:02d} NY 标准化后无有效事件")

    seq = np.arange(1, n_tot + 1, dtype=np.int64)
    in_slice_mask = ev_ts_ns >= slice_start_ns
    n_raw_slice = int(np.count_nonzero(in_slice_mask))
    n_raw_fills = int(np.count_nonzero(in_slice_mask & (ev_act == (4 if emit_t_as_fill else 3))))

    dt_label = dataset_date or str(trade_date)
    disp_sym = target_sym or root_sym
    s_lbl = f"{s_min // 60:02d}:{s_min % 60:02d}–{e_min // 60:02d}:{e_min % 60:02d} NY"

    audit = DataAuditReport(
        raw_order_rows=n_raw_slice,
        raw_trade_rows=n_raw_fills,
        canonical_events=n_tot,
        continuous_events=n_tot - norm["n_seed"],
        detected_price_scale=1,
        warnings=[
            f"真实 CME Globex L3 MBO 逐笔委托流 ({disp_sym} · {dt_label} {s_lbl})："
            f"开盘前严格因果回放至切片起点还原 {norm['n_seed']:,} 笔存量委托（保留真实 FIFO 队序，无未来价格带泄露），"
            f"原生最小跳动 ${inferred_tick / px_scale:.{cal.price_decimals}f}（热力图 1:1 对齐交易所跳动无黑缝），含完整 OrderID 与被动成交明细。"
        ],
    )
    caps = DataCapabilities(
        exchange="CME",
        symbol=disp_sym,
        book_type="L3_CME_MBO",
        has_aggressor=True,
        has_order_lifecycle=True,
        has_call_auction=False,
        max_depth=256,
        time_unit="us",
        source_files=[str(p)],
        calendar=cal_id,
        currency="$",
        dataset_date=dt_label,
        data_source=f"CME Globex MDP 3.0 MBO L3 ({disp_sym} · {dt_label})",
    )
    return RawMergedStream(
        exchange="CME",
        symbol=disp_sym,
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
