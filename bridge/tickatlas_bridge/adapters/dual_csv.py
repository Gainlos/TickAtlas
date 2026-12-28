"""DuckDB-powered dual-table CSV adapters for A-share SZSE, SSE, and single-file MBO."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb
import numpy as np

from ..engine.clock import parse_a_share_time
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
    parse_side,
    resolve_columns,
)


@dataclass
class RawMergedStream:
    """Normalized, strictly ordered raw A-share event stream ready for OrderBook replay.

    Row types (raw_kind):
      0 = ORDER_ADD     (order_id = primary_id, side, tick, qty, ord_type)
      1 = TRADE_FILL    (buy_id = primary_id, sell_id = secondary_id, tick, qty, aggressor)
      2 = ORDER_CANCEL  (order_id = primary_id, side [optional], tick [optional], qty)
    """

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


def _read_csv_duckdb(con: duckdb.DuckDBPyConnection, path: str, symbol: str | None = None) -> tuple[list[str], dict[str, np.ndarray]]:
    p = str(Path(path).expanduser().resolve())
    rel = con.read_csv(p, header=True, all_varchar=True, sample_size=-1)
    cols = list(rel.columns)
    con.register("_tmp_csv", rel)
    try:
        if symbol:
            sym_col = resolve_columns(cols, {"symbol": ORDER_ALIASES["symbol"]})["symbol"]
            if sym_col:
                q = f'SELECT * FROM _tmp_csv WHERE trim("{sym_col}") = ?'
                data = con.execute(q, [symbol.strip()]).fetchnumpy()
                return cols, data
        data = con.execute("SELECT * FROM _tmp_csv").fetchnumpy()
        return cols, data
    finally:
        con.unregister("_tmp_csv")


def inspect_csv_headers(path: str, preview_rows: int = 3) -> dict[str, Any]:
    """Quickly inspect CSV columns and sample rows using DuckDB for import wizard."""
    con = duckdb.connect(":memory:")
    try:
        p = str(Path(path).expanduser().resolve())
        rel = con.read_csv(p, header=True, all_varchar=True, sample_size=2000)
        cols = list(rel.columns)
        rows = rel.limit(preview_rows).fetchall()
        order_map = resolve_columns(cols, ORDER_ALIASES)
        trade_map = resolve_columns(cols, TRADE_ALIASES)
        lower_set = {c.lower() for c in cols}
        guess = "mbo"
        if "applseqnum" in lower_set or "bidapplseqnum" in lower_set or "exectype" in lower_set:
            guess = "szse"
        elif "bizindex" in lower_set or "tradebsflag" in lower_set or "tradebuyno" in lower_set:
            guess = "sse"
        return {
            "path": p,
            "columns": cols,
            "preview": [dict(zip(cols, r)) for r in rows],
            "guessedExchange": guess,
            "suggestedOrderMap": order_map,
            "suggestedTradeMap": trade_map,
        }
    finally:
        con.close()


def _to_int(val: object, default: int = 0) -> int:
    if val is None:
        return default
    s = str(val).strip()
    if not s:
        return default
    if "." in s:
        try:
            return int(round(float(s)))
        except ValueError:
            return default
    try:
        return int(s)
    except ValueError:
        return default


def _to_float(val: object, default: float = 0.0) -> float:
    if val is None:
        return default
    s = str(val).strip()
    if not s:
        return default
    try:
        return float(s)
    except ValueError:
        return default


def _parse_szse_ord_type(val: object) -> int:
    s = str(val or "").strip().upper()
    if s in ("1", "M", "MARKET"):
        return ORD_MARKET
    if s in ("U", "BEST", "OWN"):
        return ORD_BEST_OWN
    return ORD_LIMIT


def _detect_exchange_auto(order_cols: list[str], trade_cols: list[str]) -> str:
    ol = {c.lower() for c in order_cols}
    tl = {c.lower() for c in trade_cols}
    if "exectype" in tl or "bidapplseqnum" in tl or "offerapplseqnum" in tl or "applseqnum" in ol:
        return "SZSE"
    if "bizindex" in ol or "bizindex" in tl or "tradebsflag" in tl or "tradebuyno" in tl or "buyorderno" in tl:
        return "SSE"
    return "SZSE"


def load_dual_table_csv(
    order_csv: str,
    trade_csv: str,
    exchange: str = "auto",
    symbol: str | None = None,
    order_col_map: dict[str, str] | None = None,
    trade_col_map: dict[str, str] | None = None,
    price_scale: str | float = "auto",
) -> RawMergedStream:
    """Ingest A-share SZSE or SSE dual-table (order + trade) CSVs via DuckDB.

    Handles:
      - SZSE: unified ApplSeqNum merge, ExecType='4' cancels in trade table, market/best-own orders
      - SSE:  unified BizIndex (or fallback time+seq merge), OrderType='D' cancels in order table,
              TradeBSFlag aggressor, immediate aggressive fills without prior order rows
    """
    con = duckdb.connect(":memory:")
    try:
        o_cols, o_data = _read_csv_duckdb(con, order_csv, symbol=symbol)
        t_cols, t_data = _read_csv_duckdb(con, trade_csv, symbol=symbol)
    finally:
        con.close()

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

    n_ord = len(o_data[omap["time"]])
    n_trd = len(t_data[tmap["time"]])
    audit = DataAuditReport(raw_order_rows=n_ord, raw_trade_rows=n_trd)

    # Detect symbol name
    det_sym = symbol or ""
    if not det_sym and omap["symbol"] and n_ord > 0:
        det_sym = str(o_data[omap["symbol"]][0]).strip()
    if not det_sym:
        det_sym = Path(order_csv).stem

    # Detect price scale from samples
    sample_px: list[float] = []
    o_px_arr = o_data[omap["price"]]
    t_px_arr = t_data[tmap["price"]]
    for i in range(0, min(n_ord, 500)):
        v = _to_float(o_px_arr[i])
        if v > 0:
            sample_px.append(v)
    for i in range(0, min(n_trd, 500)):
        v = _to_float(t_px_arr[i])
        if v > 0:
            sample_px.append(v)
    scale = detect_price_scale(sample_px, price_scale)
    audit.detected_price_scale = scale

    # Allocate output buffers (upper bound n_ord + n_trd)
    cap = n_ord + n_trd
    ts_us = np.empty(cap, dtype=np.int64)
    seq_arr = np.empty(cap, dtype=np.int64)
    ch_arr = np.empty(cap, dtype=np.int64)
    prio_arr = np.empty(cap, dtype=np.int8)
    raw_kind = np.empty(cap, dtype=np.uint8)
    primary_id = np.empty(cap, dtype=np.int64)
    secondary_id = np.empty(cap, dtype=np.int64)
    side_arr = np.empty(cap, dtype=np.int8)
    tick_arr = np.empty(cap, dtype=np.int32)
    qty_arr = np.empty(cap, dtype=np.int64)
    ord_type_arr = np.empty(cap, dtype=np.uint8)

    # Check if both tables share unified sequence numbers
    has_unified_seq = bool(omap["seq"] and tmap["seq"])
    if ex == "SSE":
        # Legacy SSE has separate OrderIndex and TradeIndex (not comparable directly)
        o_seq_name = (omap["seq"] or "").lower()
        t_seq_name = (tmap["seq"] or "").lower()
        if "biz" not in o_seq_name and "main" not in o_seq_name and o_seq_name != t_seq_name:
            has_unified_seq = False

    w = 0
    # 1) Parse order rows
    o_time = o_data[omap["time"]]
    o_id_col = o_data[omap["order_id"] or omap["seq"]]
    o_seq_col = o_data[omap["seq"] or omap["order_id"]]
    o_ch_col = o_data[omap["channel"]] if omap["channel"] else None
    o_qty = o_data[omap["qty"]]
    o_side = o_data[omap["side"]]
    o_otype = o_data[omap["ord_type"]] if omap["ord_type"] else None

    for i in range(n_ord):
        t = parse_a_share_time(o_time[i])
        if t is None:
            audit.dropped_out_of_session += 1
            continue
        q = _to_int(o_qty[i])
        if q <= 0:
            continue
        oid = _to_int(o_id_col[i])
        sq = _to_int(o_seq_col[i], i + 1)
        sd = parse_side(o_side[i])
        px = _to_float(o_px_arr[i]) / scale
        tk = int(round(px * 100)) if px > 0 else 0
        ch = _to_int(o_ch_col[i]) if o_ch_col is not None else 0

        ot_str = str(o_otype[i]).strip().upper() if o_otype is not None else ""
        if ex == "SSE":
            if ot_str in ("S", "STATUS"):
                continue
            if ot_str in ("D", "CANCEL", "C", "DEL"):
                rk = KIND_CANCEL
                ot = ORD_LIMIT
                pr = 2
            else:
                rk = KIND_ADD
                ot = ORD_MARKET if tk == 0 else ORD_LIMIT
                pr = 0
        else:
            rk = KIND_ADD
            ot = _parse_szse_ord_type(ot_str)
            if ot != ORD_LIMIT:
                audit.market_or_best_orders += 1
            pr = 0

        ts_us[w] = t
        seq_arr[w] = sq
        ch_arr[w] = ch
        prio_arr[w] = pr
        raw_kind[w] = rk
        primary_id[w] = oid
        secondary_id[w] = 0
        side_arr[w] = sd
        tick_arr[w] = tk
        qty_arr[w] = q
        ord_type_arr[w] = ot
        w += 1

    # 2) Parse trade rows
    t_time = t_data[tmap["time"]]
    t_seq_col = t_data[tmap["seq"]] if tmap["seq"] else None
    t_ch_col = t_data[tmap["channel"]] if tmap["channel"] else None
    t_qty = t_data[tmap["qty"]]
    t_buy = t_data[tmap["buy_id"]]
    t_sell = t_data[tmap["sell_id"]]
    t_exec = t_data[tmap["exec_type"]] if tmap["exec_type"] else None
    t_bs = t_data[tmap["bs_flag"]] if tmap["bs_flag"] else None

    for i in range(n_trd):
        t = parse_a_share_time(t_time[i])
        if t is None:
            audit.dropped_out_of_session += 1
            continue
        q = _to_int(t_qty[i])
        if q <= 0:
            continue
        bid_id = _to_int(t_buy[i])
        ask_id = _to_int(t_sell[i])
        sq = _to_int(t_seq_col[i], i + 1) if t_seq_col is not None else (i + 1)
        ch = _to_int(t_ch_col[i]) if t_ch_col is not None else 0
        px = _to_float(t_px_arr[i]) / scale
        tk = int(round(px * 100)) if px > 0 else 0

        exec_str = str(t_exec[i]).strip().upper() if t_exec is not None else "F"
        is_cancel = exec_str in ("4", "52", "C", "CANCEL", "D") or (
            ex == "SZSE" and ((bid_id == 0) ^ (ask_id == 0)) and tk == 0
        )

        if is_cancel:
            target_id = bid_id if bid_id > 0 else ask_id
            target_side = BID if bid_id > 0 else (ASK if ask_id > 0 else UNKNOWN_SIDE)
            if target_id <= 0:
                continue
            ts_us[w] = t
            seq_arr[w] = sq
            ch_arr[w] = ch
            prio_arr[w] = 2
            raw_kind[w] = KIND_CANCEL
            primary_id[w] = target_id
            secondary_id[w] = 0
            side_arr[w] = target_side
            tick_arr[w] = tk
            qty_arr[w] = q
            ord_type_arr[w] = ORD_LIMIT
            w += 1
        else:
            agg = parse_side(t_bs[i]) if t_bs is not None else UNKNOWN_SIDE
            ts_us[w] = t
            seq_arr[w] = sq
            ch_arr[w] = ch
            prio_arr[w] = 1
            raw_kind[w] = KIND_FILL
            primary_id[w] = bid_id
            secondary_id[w] = ask_id
            side_arr[w] = agg
            tick_arr[w] = tk
            qty_arr[w] = q
            ord_type_arr[w] = ORD_LIMIT
            w += 1

    if w == 0:
        raise ValueError("导入的委托/成交表中没有处于 A 股交易时段 (09:15–15:00) 的有效记录")

    # Trim to valid count w
    ts_us = ts_us[:w]
    seq_arr = seq_arr[:w]
    ch_arr = ch_arr[:w]
    prio_arr = prio_arr[:w]
    raw_kind = raw_kind[:w]
    primary_id = primary_id[:w]
    secondary_id = secondary_id[:w]
    side_arr = side_arr[:w]
    tick_arr = tick_arr[:w]
    qty_arr = qty_arr[:w]
    ord_type_arr = ord_type_arr[:w]

    # Stable merge sort:
    # Unified sequence (SZSE ApplSeqNum / SSE BizIndex): sort by (channel, seq, prio)
    # Wait: if single stock spans multiple channels (rare), fall back to (ts_us, seq)
    unique_channels = len(np.unique(ch_arr))
    if has_unified_seq and unique_channels <= 1:
        order = np.lexsort((prio_arr, seq_arr))
    elif has_unified_seq:
        order = np.lexsort((prio_arr, seq_arr, ts_us))
    else:
        # Legacy SSE: separate sequence spaces -> sort by (ts_us, prio[ADD<FILL<CANCEL], seq)
        order = np.lexsort((seq_arr, prio_arr, ts_us))
        audit.warnings.append("检测到非统一序号双表，已按 (时间戳, 委托→成交→撤单, 表内序号) 归并")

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
    )
    return RawMergedStream(
        exchange=ex,
        symbol=det_sym,
        n=w,
        ts_us=ts_us[order],
        seq=seq_arr[order],
        raw_kind=raw_kind[order],
        primary_id=primary_id[order],
        secondary_id=secondary_id[order],
        side=side_arr[order],
        tick=tick_arr[order],
        qty=qty_arr[order],
        ord_type=ord_type_arr[order],
        capabilities=caps,
        audit=audit,
    )


def load_single_mbo_csv(csv_path: str, symbol: str | None = None) -> RawMergedStream:
    """Backward-compatible adapter for TickAtlas v0.1 single-table MBO CSV."""
    con = duckdb.connect(":memory:")
    try:
        cols, data = _read_csv_duckdb(con, csv_path, symbol=symbol)
    finally:
        con.close()

    omap = resolve_columns(cols, ORDER_ALIASES)
    for req in ("time", "order_id", "ord_type", "side", "price", "qty"):
        if not omap[req]:
            raise ValueError(f"单表 MBO CSV 缺少字段 '{req}'（现有列：{cols}）")

    n = len(data[omap["time"]])
    audit = DataAuditReport(raw_order_rows=n, raw_trade_rows=0)
    ts_us = np.empty(n, dtype=np.int64)
    seq_arr = np.empty(n, dtype=np.int64)
    raw_kind = np.empty(n, dtype=np.uint8)
    primary_id = np.empty(n, dtype=np.int64)
    secondary_id = np.zeros(n, dtype=np.int64)
    side_arr = np.empty(n, dtype=np.int8)
    tick_arr = np.empty(n, dtype=np.int32)
    qty_arr = np.empty(n, dtype=np.int64)
    ord_type_arr = np.zeros(n, dtype=np.uint8)

    c_time = data[omap["time"]]
    c_id = data[omap["order_id"]]
    c_act = data[omap["ord_type"]]
    c_side = data[omap["side"]]
    c_px = data[omap["price"]]
    c_qty = data[omap["qty"]]

    w = 0
    for i in range(n):
        t = parse_a_share_time(c_time[i])
        if t is None:
            audit.dropped_out_of_session += 1
            continue
        act = str(c_act[i]).strip().upper()
        sd = parse_side(c_side[i])
        oid = _to_int(c_id[i])
        tk = int(round(_to_float(c_px[i]) * 100))
        q = _to_int(c_qty[i])
        if q <= 0:
            continue
        ts_us[w] = t
        seq_arr[w] = i + 1
        tick_arr[w] = tk
        qty_arr[w] = q
        if act == "ADD":
            raw_kind[w] = KIND_ADD
            primary_id[w] = oid
            side_arr[w] = sd
        elif act == "CANCEL":
            raw_kind[w] = KIND_CANCEL
            primary_id[w] = oid
            side_arr[w] = sd
        elif act == "FILL":
            raw_kind[w] = KIND_FILL
            # Passive side in v0.1 MBO: resting BID fill => aggressive SELL (-1)
            if sd == BID:
                primary_id[w] = oid
                secondary_id[w] = 0
                side_arr[w] = ASK
            else:
                primary_id[w] = 0
                secondary_id[w] = oid
                side_arr[w] = BID
        else:
            continue
        w += 1

    det_sym = symbol or Path(csv_path).stem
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
    )
    return RawMergedStream(
        exchange="MBO",
        symbol=det_sym,
        n=w,
        ts_us=ts_us[:w],
        seq=seq_arr[:w],
        raw_kind=raw_kind[:w],
        primary_id=primary_id[:w],
        secondary_id=secondary_id[:w],
        side=side_arr[:w],
        tick=tick_arr[:w],
        qty=qty_arr[:w],
        ord_type=ord_type_arr[:w],
        capabilities=caps,
        audit=audit,
    )
