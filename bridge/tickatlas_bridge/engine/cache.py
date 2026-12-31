"""Fingerprinted zero-copy mmap (.npy directory) + Parquet session cache (v0.7).

Storing raw uncompressed .npy arrays per column lets OS `mmap_mode="r"` reload
1,000,000-event L3 tapes in < 30ms with minimal RSS while remaining zero-copy
compatible with native Rust ctypes pointers and DuckDB/PyArrow.
"""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import shutil
from typing import Any
import uuid

import duckdb
import numpy as np

from ..adapters.schema import DataAuditReport, DataCapabilities
from .orderbook import L3Checkpoint, MarketTape, Primitives100ms, Primitives1s, Pyramid1s, _dict_to_arrow

CACHE_VERSION = "v0.9.0"


def compute_fingerprint(files: list[str], extra: dict[str, Any]) -> str:
    h = hashlib.sha256()
    h.update(CACHE_VERSION.encode("utf-8"))
    for f in files:
        p = Path(f).expanduser().resolve()
        st = p.stat()
        h.update(f"|{p}|{st.st_size}|{st.st_mtime_ns}".encode("utf-8"))
    h.update(json.dumps(extra, sort_keys=True, default=str).encode("utf-8"))
    return h.hexdigest()[:16]


def save_tape_cache(tape: MarketTape, cache_root: Path, fingerprint: str) -> Path:
    sessions_dir = cache_root / "sessions"
    sessions_dir.mkdir(parents=True, exist_ok=True)
    d = sessions_dir / fingerprint
    tmp_dir = sessions_dir / f".{fingerprint}.{uuid.uuid4().hex[:8]}.tmp"
    arr_dir = tmp_dir / "arrays"
    arr_dir.mkdir(parents=True, exist_ok=True)

    l2_offsets = [0]
    l2_chunks: list[np.ndarray] = []
    for cp in tape.l2_checkpoints:
        l2_chunks.append(cp)
        l2_offsets.append(l2_offsets[-1] + len(cp))
    l2_data = np.concatenate(l2_chunks) if l2_chunks else np.empty(0, dtype=np.int64)

    l3_off, l3_oids, l3_sides, l3_ticks, l3_qtys, l3_seqs = tape.ensure_l3_csr()
    cr = tape.cage_releases
    if cr is None:
        cr = (
            np.empty(0, dtype=np.int32),
            np.empty(0, dtype=np.int64),
            np.empty(0, dtype=np.int8),
            np.empty(0, dtype=np.int32),
            np.empty(0, dtype=np.int64),
            np.empty(0, dtype=np.int32),
        )

    arrays: dict[str, np.ndarray] = {
        "ts_us": tape.ts_us,
        "seq": tape.seq,
        "kind": tape.kind,
        "side": tape.side,
        "aggressor": tape.aggressor,
        "tick": tape.tick,
        "qty": tape.qty,
        "buy_id": tape.buy_id,
        "sell_id": tape.sell_id,
        "order_id": tape.order_id,
        "order_left": tape.order_left,
        "level_qty": tape.level_qty,
        "opp_tick": tape.opp_tick,
        "opp_level_qty": tape.opp_level_qty,
        "phase": tape.phase,
        "is_far_cancel": tape.is_far_cancel,
        "traded_cum": tape.traded_cum,
        "cvd_cum": tape.cvd_cum,
        "vwap_pv_cum": tape.vwap_pv_cum,
        "mid_tick": tape.mid_tick,
        "best_bid_tick": tape.best_bid_tick,
        "best_ask_tick": tape.best_ask_tick,
        "best_bid_qty": tape.best_bid_qty,
        "best_ask_qty": tape.best_ask_qty,
        "twap_area": tape.twap_area,
        "twap_covered": tape.twap_covered,
        "l2_offsets": np.array(l2_offsets, dtype=np.int32),
        "l2_data": l2_data,
        "l3_offsets": l3_off,
        "l3_oids": l3_oids,
        "l3_sides": l3_sides,
        "l3_ticks": l3_ticks,
        "l3_qtys": l3_qtys,
        "l3_seqs": l3_seqs,
        "cage_rel_ev_idx": cr[0],
        "cage_rel_oid": cr[1],
        "cage_rel_side": cr[2],
        "cage_rel_tick": cr[3],
        "cage_rel_qty": cr[4],
        "cage_rel_enter_seq": cr[5],
        "big_adds": tape.big_adds,
        "big_cancels": tape.big_cancels,
        "big_fills": tape.big_fills,
        "far_cancels": tape.far_cancels,
        "pyr_offsets": tape.pyramid.sec_offsets,
        "pyr_side": tape.pyramid.side,
        "pyr_tick": tape.pyramid.tick,
        "pyr_area": tape.pyramid.tw_area,
        "pyr_dur": tape.pyramid.active_us,
        "pyr_peak_q": tape.pyramid.peak_qty,
        "pyr_peak_t": tape.pyramid.peak_us,
        "pyr_last_q": tape.pyramid.last_qty,
        "pyr_add_q": tape.pyramid.add_qty,
        "pyr_fill_q": tape.pyramid.fill_qty,
        "pyr_cancel_q": tape.pyramid.cancel_qty,
    }
    for k, v in tape.primitives.raw_fields().items():
        arrays[f"p1_{k}"] = v
    for k, v in tape.primitives_100ms.raw_fields().items():
        arrays[f"p100_{k}"] = v

    try:
        for k, arr in arrays.items():
            np.save(arr_dir / f"{k}.npy", np.ascontiguousarray(arr), allow_pickle=False)

        if tape.duck is not None:
            tape.duck.execute(f"COPY primitives_1s TO '{(tmp_dir / 'primitives_1s.parquet').as_posix()}' (FORMAT PARQUET)")

        meta = {
            "version": CACHE_VERSION,
            "format": "mmap_npy_v1",
            "symbol": tape.symbol,
            "exchange": tape.exchange,
            "calendar": tape.calendar,
            "n": tape.n,
            "limit_up_tick": tape.limit_up_tick,
            "limit_down_tick": tape.limit_down_tick,
            "stats": tape.stats,
            "capabilities": tape.capabilities.__dict__,
            "audit": tape.audit.__dict__,
            "keys": list(arrays.keys()),
        }
        (tmp_dir / "meta.json").write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")

        if d.exists():
            shutil.rmtree(d, ignore_errors=True)
        os.replace(tmp_dir, d)
        return d
    except Exception:
        shutil.rmtree(tmp_dir, ignore_errors=True)
        raise


class _MmapStore:
    """Lazy read-only mmap loader over saved .npy columns."""

    def __init__(self, arr_dir: Path):
        self.arr_dir = arr_dir
        self._cache: dict[str, np.ndarray] = {}

    def __getitem__(self, key: str) -> np.ndarray:
        val = self._cache.get(key)
        if val is None:
            p = self.arr_dir / f"{key}.npy"
            val = np.load(p, mmap_mode="r", allow_pickle=False)
            self._cache[key] = val
        return val


def load_tape_cache(cache_root: Path, fingerprint: str) -> MarketTape | None:
    d = cache_root / "sessions" / fingerprint
    meta_p = d / "meta.json"
    arr_dir = d / "arrays"
    if not meta_p.exists() or not arr_dir.exists():
        return None
    try:
        meta = json.loads(meta_p.read_text(encoding="utf-8"))
        if meta.get("version") != CACHE_VERSION or meta.get("format") != "mmap_npy_v1":
            return None
        for k in meta.get("keys", ()):
            if not (arr_dir / f"{k}.npy").exists():
                return None
    except Exception:
        return None

    z = _MmapStore(arr_dir)
    l2_off = z["l2_offsets"]
    l2_d = z["l2_data"]
    l2_cps = [l2_d[int(l2_off[i]) : int(l2_off[i + 1])] for i in range(len(l2_off) - 1)]

    l3_off = z["l3_offsets"]
    l3_oids = z["l3_oids"]
    l3_sides = z["l3_sides"]
    l3_ticks = z["l3_ticks"]
    l3_qtys = z["l3_qtys"]
    l3_seqs = z["l3_seqs"]
    l3_cps = [
        L3Checkpoint(
            oids=l3_oids[int(l3_off[i]) : int(l3_off[i + 1])],
            sides=l3_sides[int(l3_off[i]) : int(l3_off[i + 1])],
            ticks=l3_ticks[int(l3_off[i]) : int(l3_off[i + 1])],
            qtys=l3_qtys[int(l3_off[i]) : int(l3_off[i + 1])],
            enter_seqs=l3_seqs[int(l3_off[i]) : int(l3_off[i + 1])],
        )
        for i in range(len(l3_off) - 1)
    ]

    pyr = Pyramid1s(
        n_seconds=len(z["pyr_offsets"]) - 1,
        sec_offsets=z["pyr_offsets"],
        side=z["pyr_side"],
        tick=z["pyr_tick"],
        tw_area=z["pyr_area"],
        active_us=z["pyr_dur"],
        peak_qty=z["pyr_peak_q"],
        peak_us=z["pyr_peak_t"],
        last_qty=z["pyr_last_q"],
        add_qty=z["pyr_add_q"],
        fill_qty=z["pyr_fill_q"],
        cancel_qty=z["pyr_cancel_q"],
    )
    prim1 = Primitives1s.from_prefixed(z, "p1_")
    prim100 = Primitives100ms.from_prefixed(z, "p100_")

    duck_con = duckdb.connect(":memory:")
    pq_p = d / "primitives_1s.parquet"
    if pq_p.exists():
        duck_con.execute(f"CREATE VIEW primitives_1s AS SELECT * FROM read_parquet('{pq_p.as_posix()}')")
    else:
        duck_con.register("primitives_1s_view", _dict_to_arrow(prim1.as_dict()))
        duck_con.execute("CREATE TABLE primitives_1s AS SELECT * FROM primitives_1s_view")
        duck_con.unregister("primitives_1s_view")

    return MarketTape(
        symbol=meta["symbol"],
        exchange=meta["exchange"],
        n=int(meta["n"]),
        ts_us=z["ts_us"],
        seq=z["seq"],
        kind=z["kind"],
        side=z["side"],
        aggressor=z["aggressor"],
        tick=z["tick"],
        qty=z["qty"],
        buy_id=z["buy_id"],
        sell_id=z["sell_id"],
        order_id=z["order_id"],
        order_left=z["order_left"],
        level_qty=z["level_qty"],
        opp_tick=z["opp_tick"],
        opp_level_qty=z["opp_level_qty"],
        phase=z["phase"],
        is_far_cancel=z["is_far_cancel"],
        traded_cum=z["traded_cum"],
        cvd_cum=z["cvd_cum"],
        vwap_pv_cum=z["vwap_pv_cum"],
        mid_tick=z["mid_tick"],
        best_bid_tick=z["best_bid_tick"],
        best_ask_tick=z["best_ask_tick"],
        best_bid_qty=z["best_bid_qty"],
        best_ask_qty=z["best_ask_qty"],
        twap_area=z["twap_area"],
        twap_covered=z["twap_covered"],
        l2_checkpoints=l2_cps,
        l3_checkpoints=l3_cps,
        big_adds=z["big_adds"],
        big_cancels=z["big_cancels"],
        big_fills=z["big_fills"],
        far_cancels=z["far_cancels"],
        pyramid=pyr,
        primitives=prim1,
        primitives_100ms=prim100,
        limit_up_tick=int(meta.get("limit_up_tick", 0)),
        limit_down_tick=int(meta.get("limit_down_tick", 0)),
        capabilities=DataCapabilities(**meta["capabilities"]),
        audit=DataAuditReport(**meta["audit"]),
        stats=meta["stats"],
        calendar=meta.get("calendar", "CN_ASHARE"),
        duck=duck_con,
        l3_csr=(l3_off, l3_oids, l3_sides, l3_ticks, l3_qtys, l3_seqs),
        cage_releases=(
            z["cage_rel_ev_idx"],
            z["cage_rel_oid"],
            z["cage_rel_side"],
            z["cage_rel_tick"],
            z["cage_rel_qty"],
            z["cage_rel_enter_seq"],
        ),
    )
