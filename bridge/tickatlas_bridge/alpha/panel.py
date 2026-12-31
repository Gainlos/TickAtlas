"""Offline Disk-Cache Panel Runner (v0.9):
Streams fingerprinted v0.9 cached tapes (`cache/sessions/<fp>/`) via zero-copy `mmap`,
evaluates an Alpha formula + full Maker v2 diagnostics + Cross-Sectional RankIC + IS/OOS split
across 10–100+ symbol-days with O(1) resident memory (never bloats `SessionStore` LRU).
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from ..engine.cache import CACHE_VERSION, load_tape_cache
from .batch import aggregate_batch_results, evaluate_single_session_for_batch


def list_cached_sessions(cache_dir: str | Path) -> list[dict[str, Any]]:
    """Scan `cache_dir/sessions/*/meta.json` and return all valid v0.9 cached tapes without loading arrays."""
    root = Path(cache_dir) / "sessions"
    if not root.exists():
        return []
    items: list[dict[str, Any]] = []
    for d in sorted(root.iterdir()):
        if not d.is_dir():
            continue
        meta_p = d / "meta.json"
        if not meta_p.exists():
            continue
        try:
            meta = json.loads(meta_p.read_text(encoding="utf-8"))
        except Exception:
            continue
        if meta.get("version") != CACHE_VERSION:
            continue
        caps = meta.get("capabilities", {})
        items.append({
            "fingerprint": d.name,
            "symbol": str(meta.get("symbol", "")),
            "exchange": str(meta.get("exchange", "")),
            "calendar": str(meta.get("calendar", "CN_ASHARE")),
            "datasetDate": str(caps.get("datasetDate", "")),
            "events": int(meta.get("n", 0)),
            "bookType": str(caps.get("bookType", "L3_MBO")),
            "sourceFiles": caps.get("sourceFiles", []),
        })
    items.sort(key=lambda x: (x["datasetDate"] or "9999-99-99", x["symbol"], x["fingerprint"]))
    return items


def run_offline_panel(
    cache_dir: str | Path,
    code: str,
    name: str = "离线 Panel 批量 Alpha",
    grid: str = "1s",
    threshold: float = 2.0,
    signal_mode: str = "upper",
    direction: int = 1,
    focus_horizon: int = 30,
    latency_ms: int = 0,
    symbols: list[str] | None = None,
    exchange: str | None = None,
    date_from: str | None = None,
    date_to: str | None = None,
    fingerprints: list[str] | None = None,
    limit: int | None = None,
    fee_bps: float | None = None,
    maker_fee_bps: float | None = None,
    taker_fee_bps: float | None = None,
    stamp_duty_bps: float | None = None,
    max_wait_ms: int = 10_000,
    cancel_latency_ms: int = 20,
    chase_on_timeout: bool = False,
    exit_mode: str = "taker_sweep",
    exit_max_wait_ms: int = 5_000,
    warmup_exclude_s: int = 0,
    sim_qty: int | None = None,
    oos_split_ratio: float | None = None,
    oos_split_date: str | None = None,
) -> dict[str, Any]:
    """Stream cached tapes from disk one-by-one (O(1) RAM) and aggregate full Panel IC / CS-IC / IS-OOS."""
    cdir = Path(cache_dir)
    catalog = list_cached_sessions(cdir)
    sym_set = {s.strip().upper() for s in symbols if s.strip()} if symbols else None
    ex_u = exchange.strip().upper() if exchange else None
    fp_set = set(fingerprints) if fingerprints else None

    selected: list[dict[str, Any]] = []
    for item in catalog:
        if fp_set is not None and item["fingerprint"] not in fp_set:
            continue
        if sym_set is not None and item["symbol"].upper() not in sym_set:
            continue
        if ex_u and item["exchange"].upper() != ex_u:
            continue
        dt = item["datasetDate"]
        if date_from and dt and dt < date_from:
            continue
        if date_to and dt and dt > date_to:
            continue
        selected.append(item)

    if limit is not None and limit > 0:
        selected = selected[: int(limit)]

    if not selected:
        raise ValueError("离线磁盘缓存中未找到符合条件的 v0.9 会话（请先导入或加载若干标的/交易日）")

    results: list[dict[str, Any]] = []
    for item in selected:
        fp = item["fingerprint"]
        tape = load_tape_cache(cdir, fp)
        if tape is None:
            continue
        dt_part = f"[{item['datasetDate']}] " if item["datasetDate"] else ""
        lbl = f"{dt_part}{item['symbol']} ({item['exchange']} · 离线缓存)"
        try:
            res = evaluate_single_session_for_batch(
                sid=f"cache:{fp[:8]}",
                label=lbl,
                tape=tape,
                code=code,
                grid=grid,
                threshold=threshold,
                signal_mode=signal_mode,
                direction=direction,
                focus_horizon=focus_horizon,
                latency_ms=latency_ms,
                fee_bps=fee_bps,
                maker_fee_bps=maker_fee_bps,
                taker_fee_bps=taker_fee_bps,
                stamp_duty_bps=stamp_duty_bps,
                max_wait_ms=max_wait_ms,
                cancel_latency_ms=cancel_latency_ms,
                chase_on_timeout=chase_on_timeout,
                exit_mode=exit_mode,
                exit_max_wait_ms=exit_max_wait_ms,
                warmup_exclude_s=warmup_exclude_s,
                sim_qty=sim_qty,
            )
            results.append(res)
        finally:
            if tape.duck is not None:
                try:
                    tape.duck.close()
                except Exception:
                    pass
            del tape

    if not results:
        raise ValueError("离线磁盘缓存加载失败，没有可评估的有效会话")

    return aggregate_batch_results(
        results,
        name=name,
        grid=grid,
        focus_horizon=focus_horizon,
        latency_ms=latency_ms,
        oos_split_ratio=oos_split_ratio,
        oos_split_date=oos_split_date,
        source="offline_disk_cache",
    )
