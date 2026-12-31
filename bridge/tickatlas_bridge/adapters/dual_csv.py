"""DuckDB SQL vectorized dual-table CSV/Parquet adapters for A-share SZSE, SSE, and single-file MBO."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import re
from typing import Any

import duckdb
import numpy as np

from ..engine.clock import is_a_share_etf, make_ashare_calendar_id
from .schema import (
    ASK,
    BID,
    KIND_ADD,
    KIND_CANCEL,
    KIND_FILL,
    ORD_BEST_OWN,
    ORD_LIMIT,
    ORD_MARKET,
    ORDER_ALIASES,
    TRADE_ALIASES,
    UNKNOWN_SIDE,
    DataAuditReport,
    DataCapabilities,
    detect_price_scale,
    infer_target_price_scale,
    resolve_columns,
)


@dataclass
class RawMergedStream:
    """Normalized, strictly ordered raw A-share event stream ready for Rust/Python OrderBook replay."""

    exchange: str
    symbol: str
    n: int
    ts_us: np.ndarray          # int64[n]
    seq: np.ndarray            # int64[n]
    raw_kind: np.ndarray       # uint8[n]
    primary_id: np.ndarray     # int64[n]  (order_id for ADD/CANCEL, buy_id for FILL)
    secondary_id: np.ndarray   # int64[n]  (0 for ADD/CANCEL, sell_id for FILL)
    side: np.ndarray           # int8[n]   (order side for ADD/CANCEL; aggressor for FILL)
    tick: np.ndarray           # int32[n]  (integer cents; 0 if market/best-own/cancel without price)
    qty: np.ndarray            # int64[n]
    ord_type: np.ndarray       # uint8[n]
    capabilities: DataCapabilities
    audit: DataAuditReport
    calendar: str = "CN_ASHARE"


def _sql_session_us_expr(col_quoted: str) -> str:
    """Vectorized DuckDB SQL expression converting ALL A-share vendor time formats to folded session_us.

    Handles in C++ SIMD:
      - 'HH:MM:SS[.ffffff]' / 'YYYY-MM-DD HH:MM:SS.fff'
      - YYYYMMDDHHMMSSmmm (17 digits, SZSE) & YYYYMMDDHHMMSSuuuuuu (20 digits)
      - HHMMSSmmm / HMMSSmmm (8-9 digits), HHMMSScc / HMMSScc (7-8 digits SSE 10ms), HHMMSS (5-6 digits)
    Returns NULL if outside [09:15:00, 11:30:05] and [13:00:00, 15:00:30].
    """
    s = f"trim(CAST({col_quoted} AS VARCHAR))"
    # Clean numeric part without decimals/date prefix
    num_only = f"split_part({s}, '.', 1)"
    stripped = (
        f"CASE WHEN length({num_only}) >= 14 AND left({num_only}, 2) IN ('19','20') "
        f"THEN substr({num_only}, 9) ELSE {num_only} END"
    )
    # Wall microseconds from colon-formatted string or digit string
    hms_match = f"regexp_extract({s}, '([0-9]{{1,2}}):([0-5][0-9]):([0-5][0-9])(?:\\.([0-9]{{1,9}}))?', ['h','m','s','f'])"
    wall_colon = (
        f"((CAST({hms_match}.h AS BIGINT) * 3600 + CAST({hms_match}.m AS BIGINT) * 60 "
        f"+ CAST({hms_match}.s AS BIGINT)) * 1000000 "
        f"+ CAST(rpad(left(COALESCE({hms_match}.f, ''), 6), 6, '0') AS BIGINT))"
    )
    wall_digits = f"""
      CASE length({stripped})
        WHEN 5 THEN (CAST(substr({stripped},1,1) AS BIGINT)*3600 + CAST(substr({stripped},2,2) AS BIGINT)*60 + CAST(substr({stripped},4,2) AS BIGINT))*1000000
        WHEN 6 THEN (CAST(substr({stripped},1,2) AS BIGINT)*3600 + CAST(substr({stripped},3,2) AS BIGINT)*60 + CAST(substr({stripped},5,2) AS BIGINT))*1000000
        WHEN 7 THEN (CAST(substr({stripped},1,1) AS BIGINT)*3600 + CAST(substr({stripped},2,2) AS BIGINT)*60 + CAST(substr({stripped},4,2) AS BIGINT))*1000000 + CAST(substr({stripped},6,2) AS BIGINT)*10000
        WHEN 8 THEN
          CASE WHEN CAST(substr({stripped},1,2) AS INT) <= 15 AND substr({stripped},1,1) <> '9'
               AND CAST(substr({stripped},3,2) AS INT) < 60 AND CAST(substr({stripped},5,2) AS INT) < 60
          THEN (CAST(substr({stripped},1,2) AS BIGINT)*3600 + CAST(substr({stripped},3,2) AS BIGINT)*60 + CAST(substr({stripped},5,2) AS BIGINT))*1000000 + CAST(substr({stripped},7,2) AS BIGINT)*10000
          ELSE (CAST(substr({stripped},1,1) AS BIGINT)*3600 + CAST(substr({stripped},2,2) AS BIGINT)*60 + CAST(substr({stripped},4,2) AS BIGINT))*1000000 + CAST(substr({stripped},6,3) AS BIGINT)*1000
          END
        WHEN 9 THEN (CAST(substr({stripped},1,2) AS BIGINT)*3600 + CAST(substr({stripped},3,2) AS BIGINT)*60 + CAST(substr({stripped},5,2) AS BIGINT))*1000000 + CAST(substr({stripped},7,3) AS BIGINT)*1000
        WHEN 11 THEN (CAST(substr({stripped},1,1) AS BIGINT)*3600 + CAST(substr({stripped},2,2) AS BIGINT)*60 + CAST(substr({stripped},4,2) AS BIGINT))*1000000 + CAST(substr({stripped},6,6) AS BIGINT)
        WHEN 12 THEN (CAST(substr({stripped},1,2) AS BIGINT)*3600 + CAST(substr({stripped},3,2) AS BIGINT)*60 + CAST(substr({stripped},5,2) AS BIGINT))*1000000 + CAST(substr({stripped},7,6) AS BIGINT)
        ELSE NULL
      END
    """
    wall = f"(CASE WHEN contains({s}, ':') THEN {wall_colon} ELSE {wall_digits} END)"
    return f"""
      CASE
        WHEN {wall} >= 33300000000 AND {wall} < 41400000000 THEN {wall} - 33300000000
        WHEN {wall} >= 41400000000 AND {wall} <= 41405000000 THEN 8099999999
        WHEN {wall} >= 46800000000 AND {wall} < 54005000000 THEN {wall} - 38700000000
        WHEN {wall} >= 54005000000 AND {wall} <= 54030000000 THEN 15304999999
        ELSE NULL
      END
    """


def _sql_side_expr(col_quoted: str) -> str:
    s = f"upper(trim(CAST({col_quoted} AS VARCHAR)))"
    return f"CASE WHEN {s} IN ('B','1','49','BUY','BID','+1') THEN 1 WHEN {s} IN ('S','2','50','SELL','ASK','-1') THEN -1 ELSE 0 END"


def _sql_int_expr(col_quoted: str, default: str = "0") -> str:
    return f"COALESCE(TRY_CAST(round(TRY_CAST({col_quoted} AS DOUBLE)) AS BIGINT), {default})"


def _read_rel(con: duckdb.DuckDBPyConnection, path: str) -> duckdb.DuckDBPyRelation:
    p = Path(path).expanduser().resolve()
    if p.suffix.lower() == ".parquet":
        return con.read_parquet(str(p))
    return con.read_csv(str(p), header=True, all_varchar=True, sample_size=-1)


def inspect_csv_headers(path: str, preview_rows: int = 3) -> dict[str, Any]:
    """Quickly inspect CSV/Parquet columns and sample rows using DuckDB for import wizard."""
    con = duckdb.connect(":memory:")
    try:
        p = Path(path).expanduser().resolve()
        rel = con.read_parquet(str(p)) if p.suffix.lower() == ".parquet" else con.read_csv(str(p), header=True, all_varchar=True, sample_size=2000)
        cols = list(rel.columns)
        rows = rel.limit(preview_rows).fetchall()
        order_map = resolve_columns(cols, ORDER_ALIASES)
        trade_map = resolve_columns(cols, TRADE_ALIASES)
        lower_set = {c.lower() for c in cols}
        guess = "mbo"
        if {"ts_recv", "action", "order_id", "price", "size"} <= lower_set or (
            {"ts_event", "action", "order_id", "price", "size"} <= lower_set
        ):
            guess = "cme_mbo"
        elif "incremental_book_l2" in p.name.lower() or (
            {"exchange", "symbol", "timestamp", "is_snapshot", "side", "price", "amount"} <= lower_set
        ):
            guess = "binance"
        elif "_orderbook_" in p.name.lower():
            guess = "lobster_orderbook"
        elif "_message_" in p.name.lower() and len(cols) == 6:
            guess = "lobster"
        elif len(cols) == 6:
            # Headerless LOBSTER message CSV: col0 is float seconds in [34200, 57600], col1 in 1..7
            try:
                t0 = float(cols[0])
                et0 = int(cols[1])
                if 30000.0 <= t0 <= 60000.0 and et0 in (1, 2, 3, 4, 5, 7):
                    guess = "lobster"
            except ValueError:
                pass
        if guess == "mbo":
            if any(k in lower_set for k in ("bid_px1", "bidprice1", "bp1", "bid1")):
                guess = "mbp"
            elif "applseqnum" in lower_set or "bidapplseqnum" in lower_set or "exectype" in lower_set:
                guess = "szse"
            elif "bizindex" in lower_set or "tradebsflag" in lower_set or "tradebuyno" in lower_set:
                guess = "sse"
        return {
            "path": str(p),
            "columns": cols,
            "preview": [dict(zip(cols, r)) for r in rows],
            "guessedExchange": guess,
            "suggestedOrderMap": order_map,
            "suggestedTradeMap": trade_map,
        }
    finally:
        con.close()


def _detect_exchange_auto(order_cols: list[str], trade_cols: list[str]) -> str:
    ol = {c.lower() for c in order_cols}
    tl = {c.lower() for c in trade_cols}
    if (
        "exectype" in tl
        or "bidapplseqnum" in tl
        or "offerapplseqnum" in tl
        or "applseqnum" in ol
        or "ex_order_id" in ol
        or "bid_order_id" in tl
    ):
        return "SZSE"
    if "bizindex" in ol or "bizindex" in tl or "tradebsflag" in tl or "tradebuyno" in tl or "buyorderno" in tl:
        return "SSE"
    return "SZSE"


def _normalize_date_str(raw: str) -> str:
    m = re.search(r"(19|20)\d{2}[-_/\.]?\d{2}[-_/\.]?\d{2}", raw)
    if not m:
        return ""
    digits = re.sub(r"[^0-9]", "", m.group(0))
    if len(digits) == 8:
        return f"{digits[:4]}-{digits[4:6]}-{digits[6:8]}"
    return ""


def _infer_dataset_date_from_table(
    con: duckdb.DuckDBPyConnection,
    table_name: str,
    cols: list[str],
    time_col: str | None,
    where_clause: str,
    fallback_path: str,
) -> str:
    date_candidates = ("tradingday", "tradedate", "actionday", "date", "md_date", "交易日期", "日期")
    lm = {c.lower().strip(): c for c in cols}
    for cand in date_candidates:
        if cand in lm:
            row = con.execute(
                f'SELECT trim(CAST("{lm[cand]}" AS VARCHAR)) FROM {table_name} {where_clause} LIMIT 1'
            ).fetchone()
            if row and row[0]:
                norm = _normalize_date_str(str(row[0]))
                if norm:
                    return norm
    if time_col:
        row = con.execute(
            f'SELECT trim(CAST("{time_col}" AS VARCHAR)) FROM {table_name} {where_clause} LIMIT 1'
        ).fetchone()
        if row and row[0]:
            s = str(row[0]).strip()
            norm = _normalize_date_str(s)
            if norm:
                return norm
    return _normalize_date_str(str(Path(fallback_path)))


def load_dual_table_csv(
    order_csv: str,
    trade_csv: str,
    exchange: str = "auto",
    symbol: str | None = None,
    order_col_map: dict[str, str] | None = None,
    trade_col_map: dict[str, str] | None = None,
    price_scale: str | float = "auto",
    target_price_scale: int | None = None,
    dataset_date: str | None = None,
) -> RawMergedStream:
    """Ingest A-share SZSE or SSE dual-table CSV/Parquet fully vectorized in DuckDB SQL."""
    con = duckdb.connect(":memory:")
    try:
        o_rel = _read_rel(con, order_csv)
        t_rel = _read_rel(con, trade_csv)
        o_cols = list(o_rel.columns)
        t_cols = list(t_rel.columns)

        ex = exchange.upper() if exchange and exchange.lower() != "auto" else _detect_exchange_auto(o_cols, t_cols)
        if ex not in ("SZSE", "SSE"):
            raise ValueError(f"Unsupported dual-table exchange: {exchange}. Expected 'szse', 'sse', or 'auto'.")

        omap = resolve_columns(o_cols, ORDER_ALIASES, order_col_map)
        tmap = resolve_columns(t_cols, TRADE_ALIASES, trade_col_map)
        for req in ("time", "price", "qty", "side"):
            if not omap[req]:
                raise ValueError(f"委托表缺少必要字段 '{req}'（现有列：{o_cols}）")
        if not omap["order_id"] and not omap["seq"]:
            raise ValueError(f"委托表缺少委托号/序号列（现有列：{o_cols}）")
        for req in ("time", "price", "qty", "buy_id", "sell_id"):
            if not tmap[req]:
                raise ValueError(f"成交表缺少必要字段 '{req}'（现有列：{t_cols}）")

        con.register("_raw_orders", o_rel)
        con.register("_raw_trades", t_rel)

        # Optional symbol predicate pushdown; if full-market file has >1 symbols and none requested,
        # auto-pick the most active A-share equity (avoid mixing multiple tickers into one order book!)
        o_where = ""
        t_where = ""
        auto_picked_note: str | None = None
        eff_sym = symbol.strip() if symbol else None
        if not eff_sym and omap["symbol"]:
            sc = omap["symbol"]
            distinct_two = con.execute(f'SELECT DISTINCT trim(CAST("{sc}" AS VARCHAR)) FROM _raw_orders LIMIT 2').fetchall()
            if len(distinct_two) > 1:
                # Pick most active A-share stock (00/30/60/68 prefix) before falling back to any ticker
                top_eq = con.execute(
                    f"""
                    SELECT trim(CAST("{sc}" AS VARCHAR)) AS s, COUNT(*) AS c
                    FROM _raw_orders
                    WHERE left(trim(CAST("{sc}" AS VARCHAR)), 2) IN ('00','30','60','68')
                    GROUP BY 1 ORDER BY c DESC LIMIT 1
                    """
                ).fetchone()
                if not top_eq:
                    top_eq = con.execute(
                        f'SELECT trim(CAST("{sc}" AS VARCHAR)) AS s, COUNT(*) AS c FROM _raw_orders GROUP BY 1 ORDER BY c DESC LIMIT 1'
                    ).fetchone()
                if top_eq and top_eq[0]:
                    eff_sym = str(top_eq[0])
                    auto_picked_note = f"检测到全市场多股文件且未指定代码，已自动筛选最活跃 A 股标的 {eff_sym}（可在导入框「股票代码过滤」中切换任意个股）"

        if eff_sym and omap["symbol"]:
            esc = eff_sym.replace("'", "''")
            o_where = f'WHERE trim(CAST("{omap["symbol"]}" AS VARCHAR)) = \'{esc}\''
            # Also support matching bare 6-digit code like '000725' against '000725.SZ'
            if "." not in eff_sym:
                o_where = f'WHERE (trim(CAST("{omap["symbol"]}" AS VARCHAR)) = \'{esc}\' OR split_part(trim(CAST("{omap["symbol"]}" AS VARCHAR)), \'.\', 1) = \'{esc}\')'
        if eff_sym and tmap["symbol"]:
            esc = eff_sym.replace("'", "''")
            t_where = f'WHERE trim(CAST("{tmap["symbol"]}" AS VARCHAR)) = \'{esc}\''
            if "." not in eff_sym:
                t_where = f'WHERE (trim(CAST("{tmap["symbol"]}" AS VARCHAR)) = \'{esc}\' OR split_part(trim(CAST("{tmap["symbol"]}" AS VARCHAR)), \'.\', 1) = \'{esc}\')'

        n_ord = int(con.execute(f"SELECT count(*) FROM _raw_orders {o_where}").fetchone()[0])
        n_trd = int(con.execute(f"SELECT count(*) FROM _raw_trades {t_where}").fetchone()[0])
        audit = DataAuditReport(raw_order_rows=n_ord, raw_trade_rows=n_trd)
        if auto_picked_note:
            audit.warnings.append(auto_picked_note)

        det_sym = eff_sym or ""
        if (not det_sym or "." not in det_sym) and omap["symbol"] and n_ord > 0:
            row0 = con.execute(f'SELECT trim(CAST("{omap["symbol"]}" AS VARCHAR)) FROM _raw_orders {o_where} LIMIT 1').fetchone()
            if row0 and row0[0]:
                det_sym = row0[0]
        if not det_sym:
            det_sym = Path(order_csv).stem

        # Auto-detect price scale via DuckDB sample
        sample_px_rows = con.execute(
            f'SELECT TRY_CAST("{omap["price"]}" AS DOUBLE) AS p FROM _raw_orders {o_where} LIMIT 400'
        ).fetchall()
        sample_px = [float(r[0]) for r in sample_px_rows if r[0] is not None and r[0] > 0]
        if not sample_px:
            sample_px_rows = con.execute(
                f'SELECT TRY_CAST("{tmap["price"]}" AS DOUBLE) AS p FROM _raw_trades {t_where} LIMIT 400'
            ).fetchall()
            sample_px = [float(r[0]) for r in sample_px_rows if r[0] is not None and r[0] > 0]
        scale = detect_price_scale(sample_px, price_scale)
        audit.detected_price_scale = scale

        is_etf = is_a_share_etf(det_sym)
        unit_px_samples = [p / scale for p in sample_px if p > 0]
        px_scale = infer_target_price_scale(
            unit_px_samples,
            symbol=det_sym,
            is_etf=is_etf,
            requested=target_price_scale,
        )
        cal_id = make_ashare_calendar_id(px_scale, is_etf=is_etf)
        dt_str = _normalize_date_str(dataset_date or "") or _infer_dataset_date_from_table(
            con, "_raw_orders", o_cols, omap["time"], o_where, order_csv
        )
        if is_etf or px_scale > 100:
            audit.warnings.append(
                f"已启用高精度价格刻度 ¥{1.0 / px_scale:.3f} (price_scale={px_scale}, calendar={cal_id}"
                + ("，ETF 免印花税" if is_etf else "")
                + ")"
            )

        has_unified_seq = bool(omap["seq"] and tmap["seq"])
        if ex == "SSE":
            o_sn = (omap["seq"] or "").lower()
            t_sn = (tmap["seq"] or "").lower()
            if "biz" not in o_sn and "main" not in o_sn and o_sn != t_sn:
                has_unified_seq = False

        # Build SQL projections for Orders and Trades
        o_time_sql = _sql_session_us_expr(f'"{omap["time"]}"')
        o_id_sql = _sql_int_expr(f'"{omap["order_id"] or omap["seq"]}"')
        o_seq_sql = _sql_int_expr(f'"{omap["seq"] or omap["order_id"]}"', "row_number() OVER ()")
        o_ch_sql = _sql_int_expr(f'"{omap["channel"]}"') if omap["channel"] else "0::BIGINT"
        o_qty_sql = _sql_int_expr(f'"{omap["qty"]}"')
        o_side_sql = _sql_side_expr(f'"{omap["side"]}"')
        o_tk_sql = f'COALESCE(CAST(round((TRY_CAST("{omap["price"]}" AS DOUBLE) / {scale}) * {px_scale}.0) AS INTEGER), 0)'
        if omap["ord_type"]:
            ot_u = f'upper(trim(CAST("{omap["ord_type"]}" AS VARCHAR)))'
            if ex == "SSE":
                o_kind_sql = f"CASE WHEN {ot_u} IN ('D','CANCEL','C','DEL') THEN {KIND_CANCEL} ELSE {KIND_ADD} END"
                o_prio_sql = f"CASE WHEN {ot_u} IN ('D','CANCEL','C','DEL') THEN 2 ELSE 0 END"
                o_ot_sql = f"CASE WHEN {ot_u} IN ('D','CANCEL','C','DEL') THEN {ORD_LIMIT} WHEN {o_tk_sql} = 0 THEN {ORD_MARKET} ELSE {ORD_LIMIT} END"
                o_filter_status = f"AND {ot_u} NOT IN ('S','STATUS')"
            else:
                o_kind_sql = f"{KIND_ADD}"
                o_prio_sql = "0"
                o_ot_sql = f"CASE WHEN {ot_u} IN ('1','M','MARKET') THEN {ORD_MARKET} WHEN {ot_u} IN ('U','BEST','OWN') THEN {ORD_BEST_OWN} ELSE {ORD_LIMIT} END"
                o_filter_status = ""
        else:
            o_kind_sql = f"{KIND_ADD}"
            o_prio_sql = "0"
            o_ot_sql = f"{ORD_LIMIT}"
            o_filter_status = ""

        t_time_sql = _sql_session_us_expr(f'"{tmap["time"]}"')
        t_seq_sql = _sql_int_expr(f'"{tmap["seq"]}"', "row_number() OVER ()") if tmap["seq"] else "row_number() OVER ()"
        t_ch_sql = _sql_int_expr(f'"{tmap["channel"]}"') if tmap["channel"] else "0::BIGINT"
        t_qty_sql = _sql_int_expr(f'"{tmap["qty"]}"')
        t_bid_sql = _sql_int_expr(f'"{tmap["buy_id"]}"')
        t_ask_sql = _sql_int_expr(f'"{tmap["sell_id"]}"')
        t_tk_sql = f'COALESCE(CAST(round((TRY_CAST("{tmap["price"]}" AS DOUBLE) / {scale}) * {px_scale}.0) AS INTEGER), 0)'
        t_agg_sql = _sql_side_expr(f'"{tmap["bs_flag"]}"') if tmap["bs_flag"] else "0"

        if tmap["exec_type"]:
            et_u = f'upper(trim(CAST("{tmap["exec_type"]}" AS VARCHAR)))'
            is_can_cond = f"({et_u} IN ('4','52','C','CANCEL','D') OR ({ex == 'SZSE'} AND (({t_bid_sql} > 0) <> ({t_ask_sql} > 0)) AND {t_tk_sql} = 0))"
        else:
            is_can_cond = f"({ex == 'SZSE'} AND (({t_bid_sql} > 0) <> ({t_ask_sql} > 0)) AND {t_tk_sql} = 0)"

        # Single vectorized DuckDB query: normalize, UNION ALL, count channels & sort!
        sql_merged = f"""
        WITH o_norm AS (
            SELECT
                {o_time_sql} AS ts_us,
                {o_seq_sql} AS seq,
                {o_ch_sql} AS ch,
                CAST({o_prio_sql} AS TINYINT) AS prio,
                CAST({o_kind_sql} AS UTINYINT) AS raw_kind,
                {o_id_sql} AS primary_id,
                0::BIGINT AS secondary_id,
                CAST({o_side_sql} AS TINYINT) AS side,
                {o_tk_sql} AS tick,
                {o_qty_sql} AS qty,
                CAST({o_ot_sql} AS UTINYINT) AS ord_type
            FROM _raw_orders
            {o_where}
        ),
        t_norm AS (
            SELECT
                {t_time_sql} AS ts_us,
                {t_seq_sql} AS seq,
                {t_ch_sql} AS ch,
                CAST(CASE WHEN {is_can_cond} THEN 2 ELSE 1 END AS TINYINT) AS prio,
                CAST(CASE WHEN {is_can_cond} THEN {KIND_CANCEL} ELSE {KIND_FILL} END AS UTINYINT) AS raw_kind,
                CASE WHEN {is_can_cond} THEN (CASE WHEN {t_bid_sql} > 0 THEN {t_bid_sql} ELSE {t_ask_sql} END) ELSE {t_bid_sql} END AS primary_id,
                CASE WHEN {is_can_cond} THEN 0::BIGINT ELSE {t_ask_sql} END AS secondary_id,
                CAST(CASE WHEN {is_can_cond} THEN (CASE WHEN {t_bid_sql} > 0 THEN 1 WHEN {t_ask_sql} > 0 THEN -1 ELSE 0 END) ELSE {t_agg_sql} END AS TINYINT) AS side,
                {t_tk_sql} AS tick,
                {t_qty_sql} AS qty,
                CAST({ORD_LIMIT} AS UTINYINT) AS ord_type
            FROM _raw_trades
            {t_where}
        ),
        merged AS (
            SELECT * FROM o_norm WHERE ts_us IS NOT NULL AND qty > 0 {o_filter_status.replace(f'"{omap["ord_type"]}"', 'ord_type') if False else ''}
            UNION ALL
            SELECT * FROM t_norm WHERE ts_us IS NOT NULL AND qty > 0 AND (raw_kind <> {KIND_CANCEL} OR primary_id > 0)
        )
        SELECT * FROM merged
        """
        # Filter SSE status rows inside o_norm directly before UNION
        if ex == "SSE" and omap["ord_type"]:
            ot_u = f'upper(trim(CAST("{omap["ord_type"]}" AS VARCHAR)))'
            if o_where:
                o_where_eff = f"{o_where} AND {ot_u} NOT IN ('S','STATUS')"
            else:
                o_where_eff = f"WHERE {ot_u} NOT IN ('S','STATUS')"
            sql_merged = sql_merged.replace(f"FROM _raw_orders\n            {o_where}", f"FROM _raw_orders\n            {o_where_eff}")

        con.execute(f"CREATE TEMP TABLE _merged AS {sql_merged}")
        n_valid = int(con.execute("SELECT count(*) FROM _merged").fetchone()[0])
        if n_valid == 0:
            raise ValueError("导入的委托/成交表中没有处于 A 股交易时段 (09:15–15:00) 的有效记录")

        audit.dropped_out_of_session = max(0, (n_ord + n_trd) - n_valid)
        audit.market_or_best_orders = int(con.execute(f"SELECT count(*) FROM _merged WHERE ord_type <> {ORD_LIMIT}").fetchone()[0])

        n_ch = int(con.execute("SELECT count(DISTINCT ch) FROM _merged").fetchone()[0])
        if has_unified_seq and n_ch <= 1:
            order_clause = "ORDER BY seq ASC, prio ASC"
        elif has_unified_seq:
            order_clause = "ORDER BY ts_us ASC, seq ASC, prio ASC"
        else:
            order_clause = "ORDER BY ts_us ASC, prio ASC, seq ASC"
            audit.warnings.append("检测到非统一序号双表，已按 (时间戳, 委托→成交→撤单, 表内序号) 归并")

        out = con.execute(
            f"SELECT ts_us, seq, raw_kind, primary_id, secondary_id, side, tick, qty, ord_type FROM _merged {order_clause}"
        ).fetchnumpy()
    finally:
        con.close()

    caps = DataCapabilities(
        exchange=ex,
        symbol=det_sym,
        book_type="L3_MBO",
        has_aggressor=True,
        has_order_lifecycle=True,
        has_call_auction=True,
        max_depth=256,
        time_unit="us",
        source_files=[Path(order_csv).name, Path(trade_csv).name],
        calendar=cal_id,
        dataset_date=dt_str,
    )
    return RawMergedStream(
        exchange=ex,
        symbol=det_sym,
        n=n_valid,
        ts_us=np.ascontiguousarray(out["ts_us"], dtype=np.int64),
        seq=np.ascontiguousarray(out["seq"], dtype=np.int64),
        raw_kind=np.ascontiguousarray(out["raw_kind"], dtype=np.uint8),
        primary_id=np.ascontiguousarray(out["primary_id"], dtype=np.int64),
        secondary_id=np.ascontiguousarray(out["secondary_id"], dtype=np.int64),
        side=np.ascontiguousarray(out["side"], dtype=np.int8),
        tick=np.ascontiguousarray(out["tick"], dtype=np.int32),
        qty=np.ascontiguousarray(out["qty"], dtype=np.int64),
        ord_type=np.ascontiguousarray(out["ord_type"], dtype=np.uint8),
        capabilities=caps,
        audit=audit,
        calendar=cal_id,
    )


def load_single_mbo_csv(
    csv_path: str,
    symbol: str | None = None,
    target_price_scale: int | None = None,
    dataset_date: str | None = None,
) -> RawMergedStream:
    """Backward-compatible vectorized DuckDB adapter for TickAtlas v0.1 single-table MBO CSV."""
    con = duckdb.connect(":memory:")
    try:
        rel = _read_rel(con, csv_path)
        cols = list(rel.columns)
        omap = resolve_columns(cols, ORDER_ALIASES)
        for req in ("time", "order_id", "ord_type", "side", "price", "qty"):
            if not omap[req]:
                raise ValueError(f"单表 MBO CSV 缺少字段 '{req}'（现有列：{cols}）")
        con.register("_mbo", rel)
        n_raw = int(con.execute("SELECT count(*) FROM _mbo").fetchone()[0])
        det_sym = symbol or Path(csv_path).stem
        sample_rows = con.execute(
            f'SELECT TRY_CAST("{omap["price"]}" AS DOUBLE) FROM _mbo LIMIT 300'
        ).fetchall()
        sample_px = [float(r[0]) for r in sample_rows if r[0] is not None and r[0] > 0]
        is_etf = is_a_share_etf(det_sym)
        px_scale = infer_target_price_scale(
            sample_px, symbol=det_sym, is_etf=is_etf, requested=target_price_scale
        )
        cal_id = make_ashare_calendar_id(px_scale, is_etf=is_etf)
        dt_str = _normalize_date_str(dataset_date or "") or _infer_dataset_date_from_table(
            con, "_mbo", cols, omap["time"], "", csv_path
        )

        t_sql = _sql_session_us_expr(f'"{omap["time"]}"')
        id_sql = _sql_int_expr(f'"{omap["order_id"]}"')
        sd_sql = _sql_side_expr(f'"{omap["side"]}"')
        tk_sql = f'COALESCE(CAST(round(TRY_CAST("{omap["price"]}" AS DOUBLE) * {px_scale}.0) AS INTEGER), 0)'
        qty_sql = _sql_int_expr(f'"{omap["qty"]}"')
        act_u = f'upper(trim(CAST("{omap["ord_type"]}" AS VARCHAR)))'

        out = con.execute(
            f"""
            SELECT
                {t_sql} AS ts_us,
                row_number() OVER () AS seq,
                CAST(CASE WHEN {act_u}='ADD' THEN {KIND_ADD} WHEN {act_u}='FILL' THEN {KIND_FILL} ELSE {KIND_CANCEL} END AS UTINYINT) AS raw_kind,
                CASE WHEN {act_u}='FILL' AND {sd_sql} = -1 THEN 0::BIGINT ELSE {id_sql} END AS primary_id,
                CASE WHEN {act_u}='FILL' AND {sd_sql} = -1 THEN {id_sql} ELSE 0::BIGINT END AS secondary_id,
                CAST(CASE WHEN {act_u}='FILL' THEN (-{sd_sql}) ELSE {sd_sql} END AS TINYINT) AS side,
                {tk_sql} AS tick,
                {qty_sql} AS qty
            FROM _mbo
            WHERE {t_sql} IS NOT NULL AND {qty_sql} > 0 AND {act_u} IN ('ADD','FILL','CANCEL')
            """
        ).fetchnumpy()
    finally:
        con.close()

    n = len(out["ts_us"])
    audit = DataAuditReport(raw_order_rows=n_raw, raw_trade_rows=0, dropped_out_of_session=max(0, n_raw - n))
    caps = DataCapabilities(
        exchange="MBO",
        symbol=det_sym,
        book_type="L3_MBO",
        has_aggressor=False,
        has_order_lifecycle=True,
        has_call_auction=False,
        max_depth=256,
        time_unit="us",
        source_files=[Path(csv_path).name],
        calendar=cal_id,
        dataset_date=dt_str,
    )
    return RawMergedStream(
        exchange="MBO",
        symbol=det_sym,
        n=n,
        ts_us=np.ascontiguousarray(out["ts_us"], dtype=np.int64),
        seq=np.ascontiguousarray(out["seq"], dtype=np.int64),
        raw_kind=np.ascontiguousarray(out["raw_kind"], dtype=np.uint8),
        primary_id=np.ascontiguousarray(out["primary_id"], dtype=np.int64),
        secondary_id=np.ascontiguousarray(out["secondary_id"], dtype=np.int64),
        side=np.ascontiguousarray(out["side"], dtype=np.int8),
        tick=np.ascontiguousarray(out["tick"], dtype=np.int32),
        qty=np.ascontiguousarray(out["qty"], dtype=np.int64),
        ord_type=np.zeros(n, dtype=np.uint8),
        capabilities=caps,
        audit=audit,
        calendar=cal_id,
    )
