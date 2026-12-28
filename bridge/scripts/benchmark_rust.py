"""End-to-end 1,000,000-event Rust L3 Core + Cache + Multi-Grid Alpha + Maker Simulator benchmark."""

from __future__ import annotations

import platform
import tempfile
import time
from pathlib import Path

import numpy as np

from tickatlas_bridge.adapters.dual_csv import RawMergedStream
from tickatlas_bridge.adapters.schema import (
    ASK,
    BID,
    DataAuditReport,
    DataCapabilities,
    KIND_ADD,
    KIND_CANCEL,
    KIND_FILL,
    ORD_LIMIT,
)
from tickatlas_bridge.alpha.diagnostics import diagnose_factor
from tickatlas_bridge.alpha.runtime import evaluate_alpha_formula
from tickatlas_bridge.engine.cache import compute_fingerprint, load_tape_cache, save_tape_cache
from tickatlas_bridge.engine.frame import compute_frame
from tickatlas_bridge.engine.orderbook import build_market_tape
from tickatlas_bridge.engine.rust_backend import is_rust_available


def synth_million_stream(n: int = 1_000_000) -> RawMergedStream:
    """Synthesize a realistic 1,000,000-event continuous-session L3 stream in vectorized NumPy."""
    rng = np.random.default_rng(2026)
    ts_us = np.linspace(900_000_000, 15_120_000_000, n, dtype=np.int64)
    seq = np.arange(1, n + 1, dtype=np.int64)

    # 55% ADD, 25% FILL, 20% CANCEL
    u = rng.random(n)
    raw_kind = np.where(u < 0.55, KIND_ADD, np.where(u < 0.80, KIND_FILL, KIND_CANCEL)).astype(np.uint8)
    side = np.where(rng.random(n) < 0.5, BID, ASK).astype(np.int8)

    steps = rng.choice([-1, 0, 0, 0, 0, 1], size=n)
    mid = np.clip(2500 + np.cumsum(steps) // 60, 2260, 2740)
    offset = rng.integers(0, 12, size=n)
    tick = np.where(side == BID, mid - offset, mid + 1 + offset).astype(np.int32)
    qty = (rng.integers(1, 25, size=n) * 100).astype(np.int64)

    # Assign monotonic order IDs for ADD, and reference recent prior IDs for FILL/CANCEL
    add_mask = raw_kind == KIND_ADD
    add_ids = np.arange(10_000, 10_000 + int(np.sum(add_mask)), dtype=np.int64)
    oid = np.zeros(n, dtype=np.int64)
    oid[add_mask] = add_ids
    seen_adds = np.cumsum(add_mask)
    non_add = ~add_mask
    back = rng.integers(1, 65, size=int(np.sum(non_add)))
    ref_pos = np.maximum(0, seen_adds[non_add] - back)
    oid[non_add] = np.where(seen_adds[non_add] > 0, 10_000 + ref_pos, 10_000)

    is_fill = raw_kind == KIND_FILL
    # For FILL: primary_id = buy_id, secondary_id = sell_id; side = aggressor
    primary_id = np.where(is_fill & (side == ASK), oid + 10_000_000, oid).astype(np.int64)
    secondary_id = np.where(is_fill, np.where(side == ASK, oid, oid + 10_000_000), 0).astype(np.int64)
    # In FILL, passive side is opposite of aggressor; keep side as aggressor (-side for passive)
    raw_side = np.where(is_fill, -side, side).astype(np.int8)
    ord_type = np.full(n, ORD_LIMIT, dtype=np.uint8)

    return RawMergedStream(
        exchange="SZSE",
        symbol="000001.SZ",
        n=n,
        ts_us=ts_us,
        seq=seq,
        raw_kind=raw_kind,
        primary_id=primary_id,
        secondary_id=secondary_id,
        side=raw_side,
        tick=tick,
        qty=qty,
        ord_type=ord_type,
        capabilities=DataCapabilities(
            exchange="SZSE",
            symbol="000001.SZ",
            book_type="L3_MBO",
            has_aggressor=True,
            has_order_lifecycle=True,
            has_call_auction=False,
            max_depth=256,
            time_unit="us",
            source_files=["synthetic_1m"],
        ),
        audit=DataAuditReport(raw_order_rows=n, raw_trade_rows=0, canonical_events=n, continuous_events=n),
    )


def main() -> None:
    print(f"TickAtlas v0.7 Benchmark | Python {platform.python_version()} | {platform.machine()} | Rust Core: {is_rust_available()}")
    n = 1_000_000
    t0 = time.perf_counter()
    stream = synth_million_stream(n)
    t_gen = (time.perf_counter() - t0) * 1000
    print(f"[1] Vectorized 1,000,000-event stream synthesis: {t_gen:.1f} ms")

    t1 = time.perf_counter()
    tape = build_market_tape(stream)
    t_rust = (time.perf_counter() - t1) * 1000
    print(
        f"[2] Rust L3 full replay + checkpoints + 1s/100ms primitives ({tape.stats.get('engineBackend', 'rust_l3_core')}): "
        f"{t_rust:.1f} ms ({n / (t_rust / 1000):,.0f} events/s)"
    )

    for label, span_us in [("Full-day 4h", 14_400_000_000), ("15-min", 900_000_000), ("60-sec", 60_000_000), ("1-sec", 1_000_000)]:
        ts = []
        for k in range(10):
            s0 = 900_000_000 + k * 200_000_000
            a = time.perf_counter()
            compute_frame(tape, clock="physical", start=s0, end=min(15_300_000_000, s0 + span_us), agg="tw_avg", max_cols=480)
            ts.append((time.perf_counter() - a) * 1000)
        ts.sort()
        print(f"[3] Frame ({label:11s}): p50={ts[5]:.2f} ms  p95={ts[9]:.2f} ms")

    b_times = []
    for idx in range(50_000, 950_000, 45_000):
        a = time.perf_counter()
        tape.book_l3_at(idx)
        b_times.append((time.perf_counter() - a) * 1000)
    b_times.sort()
    print(f"[4] Exact L3 FIFO book_l3_at (20 random points): p50={b_times[len(b_times)//2]:.2f} ms  p95={b_times[-1]:.2f} ms")

    a0 = time.perf_counter()
    res = evaluate_alpha_formula(
        tape,
        "alpha = ops.rolling_sum(cols.ofi_1, 10) / (cols.ask1_qty + cols.bid1_qty + 1.0)",
        grid="100ms",
        threshold=0.05,
        signal_mode="symmetric",
        direction=1,
    )
    t_alpha = (time.perf_counter() - a0) * 1000
    d0 = time.perf_counter()
    diag = diagnose_factor(
        tape,
        res["values"],
        res["signals"],
        ts_us=res["ts_us"],
        is_continuous=res["is_continuous"],
        grid="100ms",
        bar_sec_approx=res["bar_sec_approx"],
        focus_horizon=30,
        latency_ms=20,
        chase_on_timeout=True,
    )
    t_diag = (time.perf_counter() - d0) * 1000
    mk = diag["maker"]
    print(
        f"[5] 100ms Alpha ({len(res['values']):,} bars) eval+causality={t_alpha:.1f} ms | "
        f"diagnostics+RustMakerV2={t_diag:.1f} ms (passive={mk['filledPassive']}, race={mk['filledCancelRace']}, chase={mk['filledChase']}, sims={mk['simulatedSignals']})"
    )

    with tempfile.TemporaryDirectory() as td:
        fp = Path(td) / "dummy.csv"
        fp.write_text("x\n1\n")
        key = compute_fingerprint([str(fp)], {"ex": "SZSE", "sym": "000001.SZ"})
        c0 = time.perf_counter()
        save_tape_cache(tape, Path(td), key)
        t_save = (time.perf_counter() - c0) * 1000
        c1 = time.perf_counter()
        loaded = load_tape_cache(Path(td), key)
        t_load = (time.perf_counter() - c1) * 1000
        assert loaded is not None and loaded.n == n
        print(f"[6] mmap_npy_v1+Parquet cache save={t_save:.1f} ms | warm reload={t_load:.1f} ms")


if __name__ == "__main__":
    main()
