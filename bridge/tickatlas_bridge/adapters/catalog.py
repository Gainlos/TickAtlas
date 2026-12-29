"""Local folder & multi-stock CSV/Parquet catalog browser powered by DuckDB."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import duckdb

from .schema import ORDER_ALIASES, resolve_columns


def scan_local_catalog(directory: str, max_files: int = 80) -> dict[str, Any]:
    """Scan a local directory for SZSE/SSE dual-table CSVs, MBP snapshots, and Parquet datasets."""
    raw = Path(directory).expanduser()
    root = raw.resolve()
    if (not root.exists() or not root.is_dir()) and not raw.is_absolute():
        alt = (Path.cwd().parent / raw).resolve()
        if alt.exists() and alt.is_dir():
            root = alt
    if not root.exists() or not root.is_dir():
        raise ValueError(f"目录不存在: {root}")

    files = sorted(
        [p for p in root.rglob("*") if p.is_file() and p.suffix.lower() in (".csv", ".parquet")],
        key=lambda p: p.name,
    )[:max_files]

    entries: list[dict[str, Any]] = []
    con = duckdb.connect(":memory:")
    try:
        for p in files:
            try:
                if p.suffix.lower() == ".parquet":
                    rel = con.read_parquet(str(p))
                else:
                    rel = con.read_csv(str(p), header=True, all_varchar=True, sample_size=200)
                cols = list(rel.columns)
                lower = {c.lower() for c in cols}
                fname = p.name.lower()
                kind = "mbo"
                if {"ts_recv", "action", "order_id", "price", "size"} <= lower or (
                    {"ts_event", "action", "order_id", "price", "size"} <= lower
                ):
                    kind = "databento_mbo"
                elif "_message_" in fname and len(cols) == 6:
                    kind = "lobster_l3"
                elif "_orderbook_" in fname:
                    kind = "lobster_orderbook"
                elif any(k in lower for k in ("bid_px1", "bidprice1", "bp1", "bid1", "买一价", "申买价1")) or "行情" in p.name:
                    kind = "mbp_snapshot"
                elif (
                    any(k in lower for k in ("bidapplseqnum", "offerapplseqnum", "exectype", "bid_order_id", "ask_order_id", "nbidorder", "bidorder", "叫买序号"))
                    or "逐笔成交" in p.name
                ):
                    kind = "szse_trade"
                elif "applseqnum" in lower or "ex_order_id" in lower or "逐笔委托" in p.name:
                    kind = "szse_order"
                elif any(k in lower for k in ("tradebsflag", "buyorderno", "tradebuyno", "买方委托号")):
                    kind = "sse_trade"
                elif "bizindex" in lower or "ordertype" in lower or "orderkind" in lower:
                    kind = "sse_order"

                sym_col = resolve_columns(cols, {"symbol": ORDER_ALIASES["symbol"]})["symbol"]
                symbols: list[str] = []
                if sym_col:
                    con.register("_cat_rel", rel)
                    try:
                        sym_rows = con.execute(
                            f'SELECT DISTINCT trim(CAST("{sym_col}" AS VARCHAR)) AS s FROM _cat_rel LIMIT 25'
                        ).fetchall()
                        symbols = [r[0] for r in sym_rows if r[0]]
                    finally:
                        con.unregister("_cat_rel")

                entries.append({
                    "name": p.name,
                    "path": str(p),
                    "relPath": str(p.relative_to(root)),
                    "sizeBytes": p.stat().st_size,
                    "kind": kind,
                    "columns": cols,
                    "symbols": symbols,
                })
            except Exception:
                continue
    finally:
        con.close()

    # Auto-pair orders + trades in same directory by stem prefix
    pairs: list[dict[str, Any]] = []
    order_files = [e for e in entries if e["kind"] in ("szse_order", "sse_order")]
    trade_files = [e for e in entries if e["kind"] in ("szse_trade", "sse_trade")]
    for o in order_files:
        o_key = (
            o["name"]
            .lower()
            .replace("逐笔委托", "")
            .replace("委托", "")
            .replace("orders", "")
            .replace("order", "")
            .replace("entrust", "")
        )
        match = next(
            (
                t
                for t in trade_files
                if Path(t["path"]).parent == Path(o["path"]).parent
                and t["name"]
                .lower()
                .replace("逐笔成交", "")
                .replace("成交", "")
                .replace("trades", "")
                .replace("trade", "")
                .replace("exec", "")
                == o_key
            ),
            None,
        )
        if match:
            ex_pair = "auto" if ("逐笔委托" in o["name"] or "逐笔成交" in match["name"]) else ("SZSE" if o["kind"] == "szse_order" else "SSE")
            pairs.append({
                "exchange": ex_pair,
                "orderCsv": o["path"],
                "tradeCsv": match["path"],
                "symbols": o["symbols"] or match["symbols"],
                "label": f"{Path(o['path']).parent.name}/{Path(o['path']).stem} + {Path(match['path']).stem}",
            })

    # Also auto-pair LOBSTER message + orderbook files in same directory
    lob_msgs = [e for e in entries if e["kind"] == "lobster_l3"]
    lob_obs = [e for e in entries if e["kind"] == "lobster_orderbook"]
    for m in lob_msgs:
        m_dir = Path(m["path"]).parent
        ob_match = next(
            (ob for ob in lob_obs if Path(ob["path"]).parent == m_dir),
            None,
        )
        if ob_match:
            pairs.append({
                "exchange": "LOBSTER",
                "orderCsv": m["path"],
                "tradeCsv": ob_match["path"],
                "symbols": [Path(m["path"]).name.split("_")[0].upper()],
                "label": f"{Path(m['path']).name} + {Path(ob_match['path']).name}",
            })

    return {"root": str(root), "files": entries, "pairs": pairs}
