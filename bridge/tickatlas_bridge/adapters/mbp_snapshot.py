"""L2 10-Level MBP Snapshot (+ optional Trade) CSV/Parquet adapter.

Converts standard A-share 3s/500ms 10-level order book snapshots (bid_px1..10, bid_vol1..10,
ask_px1..10, ask_vol1..10, last_px, volume) into a canonical MarketTape with
`capabilities.book_type = "L2_MBP_SNAPSHOT"` and `has_order_lifecycle = False`.
"""

from __future__ import annotations

from pathlib import Path
import re

import duckdb
import numpy as np

from ..engine.clock import is_a_share_etf, make_ashare_calendar_id, parse_a_share_time
from .dual_csv import RawMergedStream
from .schema import (
    ASK,
    BID,
    KIND_ADD,
    KIND_CANCEL,
    KIND_FILL,
    ORD_LIMIT,
    UNKNOWN_SIDE,
    DataAuditReport,
    DataCapabilities,
    detect_price_scale,
    infer_target_price_scale,
)


def _find_col(cols: list[str], candidates: list[str]) -> str | None:
    lm = {c.lower().strip(): c for c in cols}
    for cand in candidates:
        if cand.lower() in lm:
            return lm[cand.lower()]
    return None


def load_mbp_snapshot_csv(
    snapshot_csv: str,
    symbol: str | None = None,
    price_scale: str | float = "auto",
    target_price_scale: int | None = None,
    dataset_date: str | None = None,
) -> RawMergedStream:
    """Ingest L2 MBP 10-level snapshot CSV/Parquet by computing exact level deltas per snapshot."""
    p = Path(snapshot_csv).expanduser().resolve()
    con = duckdb.connect(":memory:")
    try:
        if p.suffix.lower() == ".parquet":
            rel = con.read_parquet(str(p))
        else:
            rel = con.read_csv(str(p), header=True, all_varchar=True, sample_size=-1)
        cols = list(rel.columns)
        con.register("_snap", rel)
        sym_col = _find_col(cols, ["SecurityID", "Symbol", "Code", "WindCode", "symbol"])
        if symbol and sym_col:
            data = con.execute(
                f'SELECT * EXCLUDE (_rn) FROM (SELECT *, row_number() OVER () AS _rn FROM _snap) WHERE trim("{sym_col}") = ? ORDER BY _rn',
                [symbol.strip()],
            ).fetchnumpy()
        else:
            data = con.execute("SELECT * EXCLUDE (_rn) FROM (SELECT *, row_number() OVER () AS _rn FROM _snap) ORDER BY _rn").fetchnumpy()
    finally:
        con.close()

    t_col = _find_col(cols, ["Time", "time", "DateTime", "UpdateTime", "MDTime", "Timestamp", "TransactTime"])
    if not t_col:
        raise ValueError(f"MBP 快照表缺少时间列（现有列：{cols}）")

    # Resolve 10-level bid/ask price & volume columns
    bid_px_cols = [
        _find_col(cols, [f"bid_px{k}", f"BidPrice{k}", f"bp{k}", f"b{k}_p", f"BidPx{k}", f"bid{k}"])
        for k in range(1, 11)
    ]
    bid_vol_cols = [
        _find_col(cols, [f"bid_vol{k}", f"BidVolume{k}", f"bv{k}", f"b{k}_v", f"BidQty{k}", f"bid_qty{k}"])
        for k in range(1, 11)
    ]
    ask_px_cols = [
        _find_col(cols, [f"ask_px{k}", f"AskPrice{k}", f"ap{k}", f"a{k}_p", f"AskPx{k}", f"ask{k}"])
        for k in range(1, 11)
    ]
    ask_vol_cols = [
        _find_col(cols, [f"ask_vol{k}", f"AskVolume{k}", f"av{k}", f"a{k}_v", f"AskQty{k}", f"ask_qty{k}"])
        for k in range(1, 11)
    ]
    if not bid_px_cols[0] or not ask_px_cols[0] or not bid_vol_cols[0] or not ask_vol_cols[0]:
        raise ValueError("MBP 快照表至少需要包含 bid_px1/bid_vol1/ask_px1/ask_vol1（或 BidPrice1/BidVolume1 等）")

    last_px_col = _find_col(cols, ["LastPx", "last_px", "Price", "price", "Close"])
    vol_col = _find_col(cols, ["Volume", "volume", "TotalVolume", "AccVolume", "TradeVol"])

    n_rows = len(data[t_col])
    det_sym = symbol or (str(data[sym_col][0]).strip() if sym_col and n_rows else p.stem)
    sample_px = []
    for i in range(min(n_rows, 200)):
        try:
            v = float(data[bid_px_cols[0]][i])
            if v > 0:
                sample_px.append(v)
        except (TypeError, ValueError):
            pass
    scale = detect_price_scale(sample_px, price_scale)
    is_etf = is_a_share_etf(det_sym)
    px_scale = infer_target_price_scale(
        [v / scale for v in sample_px if v > 0],
        symbol=det_sym,
        is_etf=is_etf,
        requested=target_price_scale,
    )
    cal_id = make_ashare_calendar_id(px_scale, is_etf=is_etf)
    dt_m = re.search(r"(19|20)\d{2}[-_]?\d{2}[-_]?\d{2}", dataset_date or str(p))
    dt_str = ""
    if dt_m:
        dg = re.sub(r"[^0-9]", "", dt_m.group(0))
        if len(dg) == 8:
            dt_str = f"{dg[:4]}-{dg[4:6]}-{dg[6:8]}"

    audit = DataAuditReport(raw_order_rows=n_rows, raw_trade_rows=0, detected_price_scale=scale)
    audit.warnings.append("数据源为 L2 MBP 十档快照（无逐笔 OrderID），L3 队列砖块已自动切换为价位汇总口径")

    # Emit synthetic level-sync ADD/CANCEL/FILL events to drive the exact same OrderBook & Pyramid!
    ts_list: list[int] = []
    seq_list: list[int] = []
    kind_list: list[int] = []
    pid_list: list[int] = []
    sid_list: list[int] = []
    side_list: list[int] = []
    tick_list: list[int] = []
    qty_list: list[int] = []

    # Synthetic resting order per (side, tick) to maintain exact book levels cleanly
    prev_levels: dict[tuple[int, int], tuple[int, int]] = {}  # (sd, tk) -> (oid, qty)
    next_oid = 1
    seq = 0
    prev_cum_vol: int | None = None
    prev_mid = 0.0

    def emit(t_us: int, kd: int, pid: int, sid: int, sd: int, tk: int, q: int) -> None:
        nonlocal seq
        seq += 1
        ts_list.append(t_us)
        seq_list.append(seq)
        kind_list.append(kd)
        pid_list.append(pid)
        sid_list.append(sid)
        side_list.append(sd)
        tick_list.append(tk)
        qty_list.append(q)

    for i in range(n_rows):
        t_us = parse_a_share_time(data[t_col][i])
        if t_us is None:
            audit.dropped_out_of_session += 1
            continue

        cur_levels: dict[tuple[int, int], int] = {}
        for k in range(10):
            if bid_px_cols[k] and bid_vol_cols[k]:
                try:
                    bp = float(data[bid_px_cols[k]][i]) / scale
                    bv = int(round(float(data[bid_vol_cols[k]][i])))
                    if bp > 0 and bv > 0:
                        cur_levels[(BID, int(round(bp * px_scale)))] = bv
                except (TypeError, ValueError):
                    pass
            if ask_px_cols[k] and ask_vol_cols[k]:
                try:
                    ap = float(data[ask_px_cols[k]][i]) / scale
                    av = int(round(float(data[ask_vol_cols[k]][i])))
                    if ap > 0 and av > 0:
                        cur_levels[(ASK, int(round(ap * px_scale)))] = av
                except (TypeError, ValueError):
                    pass

        # 1. Remove levels that disappeared
        for key in list(prev_levels.keys()):
            if key not in cur_levels:
                oid, old_q = prev_levels.pop(key)
                emit(t_us, KIND_CANCEL, oid, 0, key[0], key[1], old_q)

        # 2. Update/add active levels
        for key, new_q in cur_levels.items():
            sd, tk = key
            if key not in prev_levels:
                oid = next_oid
                next_oid += 1
                prev_levels[key] = (oid, new_q)
                emit(t_us, KIND_ADD, oid, 0, sd, tk, new_q)
            else:
                oid, old_q = prev_levels[key]
                if new_q > old_q:
                    # Replace/top-up cleanly by adding new synthetic slice or cancel+add
                    emit(t_us, KIND_CANCEL, oid, 0, sd, tk, old_q)
                    oid = next_oid
                    next_oid += 1
                    prev_levels[key] = (oid, new_q)
                    emit(t_us, KIND_ADD, oid, 0, sd, tk, new_q)
                elif new_q < old_q:
                    prev_levels[key] = (oid, new_q)
                    emit(t_us, KIND_CANCEL, oid, 0, sd, tk, old_q - new_q)

        # 3. Emit snapshot interval trade volume if cumulative volume column present
        if vol_col and last_px_col:
            try:
                cv = int(round(float(data[vol_col][i])))
                lp = float(data[last_px_col][i]) / scale
                if prev_cum_vol is not None and cv > prev_cum_vol and lp > 0:
                    dv = cv - prev_cum_vol
                    l_tk = int(round(lp * px_scale))
                    # Lee-Ready tick rule approximation for snapshot aggressor
                    agg = BID if (prev_mid > 0 and lp >= prev_mid) else (ASK if prev_mid > 0 else UNKNOWN_SIDE)
                    emit(t_us, KIND_FILL, 0, 0, agg, l_tk, dv)
                prev_cum_vol = cv
            except (TypeError, ValueError):
                pass

        b1_ticks = [tk for (sd, tk) in cur_levels if sd == BID]
        a1_ticks = [tk for (sd, tk) in cur_levels if sd == ASK]
        if b1_ticks and a1_ticks:
            prev_mid = (max(b1_ticks) + min(a1_ticks)) / (2.0 * px_scale)

    m = len(ts_list)
    if m == 0:
        raise ValueError("MBP 快照文件中无有效盘口记录")

    caps = DataCapabilities(
        exchange="MBP",
        symbol=det_sym,
        book_type="L2_MBP_SNAPSHOT",
        has_aggressor=False,
        has_order_lifecycle=False,
        has_call_auction=True,
        max_depth=10,
        time_unit="us",
        source_files=[p.name],
        calendar=cal_id,
        dataset_date=dt_str,
    )
    return RawMergedStream(
        exchange="MBP",
        symbol=det_sym,
        n=m,
        ts_us=np.array(ts_list, dtype=np.int64),
        seq=np.array(seq_list, dtype=np.int64),
        raw_kind=np.array(kind_list, dtype=np.uint8),
        primary_id=np.array(pid_list, dtype=np.int64),
        secondary_id=np.array(sid_list, dtype=np.int64),
        side=np.array(side_list, dtype=np.int8),
        tick=np.array(tick_list, dtype=np.int32),
        qty=np.array(qty_list, dtype=np.int64),
        ord_type=np.full(m, ORD_LIMIT, dtype=np.uint8),
        capabilities=caps,
        audit=audit,
        calendar=cal_id,
    )
