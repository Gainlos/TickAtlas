"""Fingerprinted NPZ + Parquet session cache so reopening multi-hundred-MB CSVs takes < 300ms."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

import duckdb
import numpy as np

from ..adapters.schema import DataAuditReport, DataCapabilities
from .orderbook import L3Checkpoint, MarketTape, Primitives100ms, Primitives1s, Pyramid1s, _dict_to_arrow

CACHE_VERSION = "v0.3.0"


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
    d = cache_root / "sessions" / fingerprint
    d.mkdir(parents=True, exist_ok=True)
    # Pack L2/L3 checkpoints as CSR arrays
    l2_offsets = [0]
    l2_chunks: list[np.ndarray] = []
    for cp in tape.l2_checkpoints:
        l2_chunks.append(cp)
        l2_offsets.append(l2_offsets[-1] + len(cp))
    l2_data = np.concatenate(l2_chunks) if l2_chunks else np.empty(0, dtype=np.int64)

    l3_offsets = [0]
    l3_oids, l3_sides, l3_ticks, l3_qtys, l3_seqs = [], [], [], [], []
    for cp in tape.l3_checkpoints:
        l3_oids.append(cp.oids)
        l3_sides.append(cp.sides)
        l3_ticks.append(cp.ticks)
        l3_qtys.append(cp.qtys)
        l3_seqs.append(cp.enter_seqs)
        l3_offsets.append(l3_offsets[-1] + len(cp.oids))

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
        "twap_area": tape.twap_area,
        "twap_covered": tape.twap_covered,
        "l2_offsets": np.array(l2_offsets, dtype=np.int32),
        "l2_data": l2_data,
        "l3_offsets": np.array(l3_offsets, dtype=np.int32),
        "l3_oids": np.concatenate(l3_oids) if l3_oids else np.empty(0, dtype=np.int64),
        "l3_sides": np.concatenate(l3_sides) if l3_sides else np.empty(0, dtype=np.int8),
        "l3_ticks": np.concatenate(l3_ticks) if l3_ticks else np.empty(0, dtype=np.int32),
        "l3_qtys": np.concatenate(l3_qtys) if l3_qtys else np.empty(0, dtype=np.int64),
        "l3_seqs": np.concatenate(l3_seqs) if l3_seqs else np.empty(0, dtype=np.int32),
        "big_adds": tape.big_adds,
        "big_cancels": tape.big_cancels,
        "big_fills": tape.big_fills,
        "far_cancels": tape.far_cancels,
        # Pyramid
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
    # Add 1s primitives
    for k, v in tape.primitives.raw_fields().items():
        arrays[f"p1_{k}"] = v
    # Add 100ms primitives
    for k, v in tape.primitives_100ms.raw_fields().items():
        arrays[f"p100_{k}"] = v

    np.savez(d / "tape.npz", **arrays)

    # Also persist 1s primitives as Parquet for DuckDB batch queries across days!
    if tape.duck is not None:
        tape.duck.execute(f"COPY primitives_1s TO '{(d / 'primitives_1s.parquet').as_posix()}' (FORMAT PARQUET)")

    meta = {
        "version": CACHE_VERSION,
        "symbol": tape.symbol,
        "exchange": tape.exchange,
        "n": tape.n,
        "limit_up_tick": tape.limit_up_tick,
        "limit_down_tick": tape.limit_down_tick,
        "stats": tape.stats,
        "capabilities": tape.capabilities.__dict__,
        "audit": tape.audit.__dict__,
    }
    (d / "meta.json").write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")
    return d


def load_tape_cache(cache_root: Path, fingerprint: str) -> MarketTape | None:
    d = cache_root / "sessions" / fingerprint
    meta_p = d / "meta.json"
    npz_p = d / "tape.npz"
    if not meta_p.exists() or not npz_p.exists():
        return None
    meta = json.loads(meta_p.read_text(encoding="utf-8"))
    if meta.get("version") != CACHE_VERSION:
        return None

    with np.load(npz_p, allow_pickle=False) as z:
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

        arrays_loaded = {
            k: z[k]
            for k in (
                "ts_us",
                "seq",
                "kind",
                "side",
                "aggressor",
                "tick",
                "qty",
                "buy_id",
                "sell_id",
                "order_id",
                "order_left",
                "level_qty",
                "opp_tick",
                "opp_level_qty",
                "phase",
                "is_far_cancel",
                "traded_cum",
                "cvd_cum",
                "vwap_pv_cum",
                "mid_tick",
                "best_bid_tick",
                "best_ask_tick",
                "twap_area",
                "twap_covered",
                "big_adds",
                "big_cancels",
                "big_fills",
                "far_cancels",
            )
        }

    duck_con = duckdb.connect(":memory:")
    duck_con.register("primitives_1s_view", _dict_to_arrow(prim1.as_dict()))
    duck_con.execute("CREATE TABLE primitives_1s AS SELECT * FROM primitives_1s_view")
    duck_con.unregister("primitives_1s_view")

    return MarketTape(
        symbol=meta["symbol"],
        exchange=meta["exchange"],
        n=int(meta["n"]),
        ts_us=arrays_loaded["ts_us"],
        seq=arrays_loaded["seq"],
        kind=arrays_loaded["kind"],
        side=arrays_loaded["side"],
        aggressor=arrays_loaded["aggressor"],
        tick=arrays_loaded["tick"],
        qty=arrays_loaded["qty"],
        buy_id=arrays_loaded["buy_id"],
        sell_id=arrays_loaded["sell_id"],
        order_id=arrays_loaded["order_id"],
        order_left=arrays_loaded["order_left"],
        level_qty=arrays_loaded["level_qty"],
        opp_tick=arrays_loaded["opp_tick"],
        opp_level_qty=arrays_loaded["opp_level_qty"],
        phase=arrays_loaded["phase"],
        is_far_cancel=arrays_loaded["is_far_cancel"],
        traded_cum=arrays_loaded["traded_cum"],
        cvd_cum=arrays_loaded["cvd_cum"],
        vwap_pv_cum=arrays_loaded["vwap_pv_cum"],
        mid_tick=arrays_loaded["mid_tick"],
        best_bid_tick=arrays_loaded["best_bid_tick"],
        best_ask_tick=arrays_loaded["best_ask_tick"],
        twap_area=arrays_loaded["twap_area"],
        twap_covered=arrays_loaded["twap_covered"],
        l2_checkpoints=l2_cps,
        l3_checkpoints=l3_cps,
        big_adds=arrays_loaded["big_adds"],
        big_cancels=arrays_loaded["big_cancels"],
        big_fills=arrays_loaded["big_fills"],
        far_cancels=arrays_loaded["far_cancels"],
        pyramid=pyr,
        primitives=prim1,
        primitives_100ms=prim100,
        limit_up_tick=int(meta.get("limit_up_tick", 0)),
        limit_down_tick=int(meta.get("limit_down_tick", 0)),
        capabilities=DataCapabilities(**meta["capabilities"]),
        audit=DataAuditReport(**meta["audit"]),
        stats=meta["stats"],
        duck=duck_con,
    )
