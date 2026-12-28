"""Comprehensive pytest suite for TickAtlas v0.3–v0.6 (Rust L3 + DuckDB + Maker Sim + Batch + Live)."""

from __future__ import annotations

import csv
from pathlib import Path
import time

from fastapi.testclient import TestClient
import numpy as np
import pytest

from tickatlas_bridge.adapters.catalog import scan_local_catalog
from tickatlas_bridge.adapters.dual_csv import load_dual_table_csv, load_single_mbo_csv
from tickatlas_bridge.adapters.mbp_snapshot import load_mbp_snapshot_csv
from tickatlas_bridge.adapters.schema import BID, KIND_ADD, KIND_CANCEL, KIND_FILL
from tickatlas_bridge.alpha.diagnostics import diagnose_factor
from tickatlas_bridge.alpha.runtime import ALPHA_TEMPLATES, CausalOps, evaluate_alpha_formula
from tickatlas_bridge.demo_a_share import generate_a_share_dual_csv
from tickatlas_bridge.engine.clock import (
    CONTINUOUS_START_US,
    HALF_US,
    SECOND,
    TRADING_END_US,
    format_session_us,
    parse_a_share_time,
)
from tickatlas_bridge.engine.frame import compute_frame
from tickatlas_bridge.engine.orderbook import build_market_tape
from tickatlas_bridge.engine.rust_backend import is_rust_available
from tickatlas_bridge.server import app


def test_rust_core_is_loaded():
    assert is_rust_available(), "Native Rust L3 core library must be compiled and loaded"


def test_a_share_clock_parses_all_vendor_formats_and_folds_lunch():
    assert parse_a_share_time("09:15:00") == 0
    assert parse_a_share_time("09:25:00.050") == 600 * SECOND + 50_000
    assert parse_a_share_time("09:30:00.000000") == 900 * SECOND
    assert parse_a_share_time("13:00:00.000000") - parse_a_share_time("11:29:59.999999") == 1
    assert parse_a_share_time("20261226093000120") == 900 * SECOND + 120_000
    assert parse_a_share_time("9300012") == 900 * SECOND + 120_000
    assert parse_a_share_time("15:00:00.020") == 15300 * SECOND + 20_000
    assert format_session_us(HALF_US, 0, closing=True) == "11:30:00"
    assert format_session_us(HALF_US, 0, closing=False) == "13:00:00"
    assert parse_a_share_time("12:15:00") is None


def test_rust_szse_dual_table_matches_independent_l2_l3_replay_and_100ms(tmp_path: Path):
    order_csv, trade_csv, _ = generate_a_share_dual_csv(tmp_path, exchange="SZSE", density="compact")
    stream = load_dual_table_csv(str(order_csv), str(trade_csv), exchange="auto")
    assert stream.exchange == "SZSE"
    tape = build_market_tape(stream)

    assert tape.stats["engineBackend"] == "rust-l3-core"
    assert tape.stats["limitUp"] > tape.stats["open"] > tape.stats["limitDown"] > 0
    assert tape.n > 50_000
    assert tape.audit.unmatched_passive_fills == 0
    assert tape.audit.unmatched_cancels == 0
    assert tape.primitives_100ms.n_bars == 153_050

    # Independent reference replay verifying Rust L2 & L3 FIFO checkpoints
    ref_orders: dict[int, list[int]] = {}
    sample_checks = {0, 50, 255, 256, 257, 1024, 4095, 4096, 4097, tape.n // 2, tape.n - 1}
    for i in range(tape.n):
        kd = int(tape.kind[i])
        tk = int(tape.tick[i])
        q = int(tape.qty[i])
        if kd == KIND_ADD and tk > 0:
            ref_orders[int(tape.order_id[i])] = [int(tape.side[i]), tk, q, i]
        elif kd == KIND_CANCEL:
            ent = ref_orders.get(int(tape.order_id[i]))
            if ent is not None:
                ent[2] -= q
                if ent[2] <= 0:
                    del ref_orders[int(tape.order_id[i])]
        elif kd == KIND_FILL:
            for oid in (int(tape.buy_id[i]), int(tape.sell_id[i])):
                if oid > 0 and oid in ref_orders:
                    ref_orders[oid][2] -= q
                    if ref_orders[oid][2] <= 0:
                        del ref_orders[oid]

        if i in sample_checks:
            b_lvl: dict[int, int] = {}
            a_lvl: dict[int, int] = {}
            for _, (sd, p, rem, _) in ref_orders.items():
                if sd == BID:
                    b_lvl[p] = b_lvl.get(p, 0) + rem
                else:
                    a_lvl[p] = a_lvl.get(p, 0) + rem
            exp_bids = [[p, q] for p, q in sorted(b_lvl.items(), key=lambda x: -x[0])[:10]]
            exp_asks = [[p, q] for p, q in sorted(a_lvl.items(), key=lambda x: x[0])[:10]]
            got_l2 = tape.book_l2_at(i, depth=10)
            assert got_l2["bids"] == exp_bids, f"L2 bids mismatch at event {i}"
            assert got_l2["asks"] == exp_asks, f"L2 asks mismatch at event {i}"

            got_l3 = tape.book_l3_at(i, depth=10, max_bricks_per_level=64)
            assert [[r["tick"], r["qty"]] for r in got_l3["bids"]] == exp_bids
            assert [[r["tick"], r["qty"]] for r in got_l3["asks"]] == exp_asks
            if got_l3["bids"]:
                b1_tk = got_l3["bids"][0]["tick"]
                exp_fifo = [oid for _, oid in sorted((ent[3], oid) for oid, ent in ref_orders.items() if ent[0] == BID and ent[1] == b1_tk)]
                got_fifo = [bk["orderId"] for bk in got_l3["bids"][0]["bricks"]]
                assert got_fifo == exp_fifo

    # Verify MM far-depth pull & single-price lossless delta strip & order rank trajectory
    assert float(np.sum(tape.primitives.far_cancel_ask[8875:8890])) > 5_000
    assert float(np.sum(tape.primitives.far_cancel_bid[8875:8890])) > 5_000

    bk = tape.book_l3_at(tape.n // 2)
    sample_oid = bk["bids"][0]["bricks"][0]["orderId"]
    lc = tape.order_lifecycle(sample_oid)
    assert lc is not None and len(lc["trajectory"]) >= 1
    assert "queueAhead" in lc["trajectory"][0] and "rank" in lc["trajectory"][0]

    strip = tape.price_delta_strip(bk["bids"][0]["tick"], 1800 * SECOND, 1900 * SECOND)
    assert strip["tick"] == bk["bids"][0]["tick"] and len(strip["bars"]) >= 1


def test_sse_dual_table_and_mbp_snapshot_and_catalog(tmp_path: Path):
    order_csv, trade_csv, _ = generate_a_share_dual_csv(tmp_path, exchange="SSE", density="compact")
    stream = load_dual_table_csv(str(order_csv), str(trade_csv), exchange="auto")
    tape = build_market_tape(stream)
    assert tape.exchange == "SSE"
    assert tape.audit.missing_aggressor_orders > 500
    assert tape.audit.unmatched_passive_fills == 0

    # Create a synthetic L2 10-level MBP snapshot CSV and verify adapter
    snap_csv = tmp_path / "000001_mbp_snap.csv"
    with snap_csv.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["Time", "SecurityID", "LastPx", "Volume", "bid_px1", "bid_vol1", "bid_px2", "bid_vol2", "ask_px1", "ask_vol1", "ask_px2", "ask_vol2"])
        w.writerow(["09:30:00", "000001.SZ", "10.00", "100", "10.00", "500", "9.99", "800", "10.01", "400", "10.02", "600"])
        w.writerow(["09:30:03", "000001.SZ", "10.01", "350", "10.00", "650", "9.99", "800", "10.01", "200", "10.02", "600"])
        w.writerow(["09:30:06", "000001.SZ", "10.02", "700", "10.01", "300", "10.00", "650", "10.02", "500", "10.03", "900"])
    mbp_tape = build_market_tape(load_mbp_snapshot_csv(str(snap_csv)))
    assert mbp_tape.capabilities.book_type == "L2_MBP_SNAPSHOT"
    assert mbp_tape.capabilities.has_order_lifecycle is False
    assert mbp_tape.stats["totalVol"] == 600

    # Catalog scanner auto-detects SSE pair + MBP snapshot
    cat = scan_local_catalog(str(tmp_path))
    assert len(cat["pairs"]) == 1 and cat["pairs"][0]["exchange"] == "SSE"
    assert any(e["kind"] == "mbp_snapshot" for e in cat["files"])


def test_multigrid_alpha_causality_and_l3_maker_simulator(tmp_path: Path):
    order_csv, trade_csv, _ = generate_a_share_dual_csv(tmp_path, exchange="SZSE", density="compact")
    tape = build_market_tape(load_dual_table_csv(str(order_csv), str(trade_csv), exchange="szse"))

    # Verify all 5 grids (1s, 100ms, 500ms, event_bar, volume_bar) run causally & produce Maker simulation
    tpl = ALPHA_TEMPLATES["ofi_slope"]
    for g in ("1s", "100ms", "500ms", "event_bar", "volume_bar"):
        res = evaluate_alpha_formula(tape, code=tpl["code"], grid=g, threshold=1.6, signal_mode="symmetric", direction=1)
        assert res["causality"]["passed"], f"Grid {g} failed causality: {res['causality']}"
        diag = diagnose_factor(
            tape, res["values"], res["signals"],
            ts_us=res["ts_us"], is_continuous=res["is_continuous"], grid=g, bar_sec_approx=res["bar_sec_approx"],
            focus_horizon=30, latency_ms=20, direction=1,
        )
        assert diag["grid"] == g
        assert diag["maker"]["available"] is True
        assert diag["maker"]["simulatedSignals"] >= 1

    # Lookahead caught on sub-second 500ms grid too!
    leaky = evaluate_alpha_formula(tape, code="alpha = np.roll(cols.mid, -3) - cols.mid", grid="500ms")
    assert leaky["causality"]["passed"] is False

    with pytest.raises(ValueError, match="负滞后"):
        CausalOps.shift(tape.primitives.mid, -1)


def test_fastapi_cache_ab_compare_export_batch_and_live_monitor(tmp_path: Path):
    client = TestClient(app)
    h = client.get("/api/health").json()
    assert h["ok"] is True and h["rustAccelerated"] is True

    # 1. Cache speedup test: second load of same dual CSV hits fingerprinted cache!
    o_csv, t_csv, _ = generate_a_share_dual_csv(tmp_path, exchange="SZSE", density="compact")
    r1 = client.post("/api/sessions/load-paths", json={"orderCsv": str(o_csv), "tradeCsv": str(t_csv), "exchange": "SZSE"})
    assert r1.status_code == 200 and r1.json()["fromCache"] is False
    r2 = client.post("/api/sessions/load-paths", json={"orderCsv": str(o_csv), "tradeCsv": str(t_csv), "exchange": "SZSE"})
    assert r2.status_code == 200 and r2.json()["fromCache"] is True
    sid = r2.json()["sessionId"]

    # 2. Eval two factors (1s + 500ms), run A/B orthogonalized comparison, export Polars module
    fa = client.post(
        f"/api/sessions/{sid}/alpha/eval",
        json={"name": "FactorA", "code": ALPHA_TEMPLATES["ofi_slope"]["code"], "grid": "1s", "threshold": 1.6, "signalMode": "symmetric", "direction": 1},
    ).json()
    fb = client.post(
        f"/api/sessions/{sid}/alpha/eval",
        json={"name": "FactorB", "code": ALPHA_TEMPLATES["absorb"]["code"], "grid": "500ms", "threshold": 2.5, "signalMode": "upper", "direction": -1},
    ).json()
    cmp_r = client.post(f"/api/sessions/{sid}/alpha/compare", json={"factorA": fa["id"], "factorB": fb["id"], "focusHorizon": 30})
    assert cmp_r.status_code == 200
    cdata = cmp_r.json()
    assert "spearmanCorr" in cdata and "comboRankIc" in cdata and "orthRankIc" in cdata["factorB"]

    exp_r = client.get(f"/api/sessions/{sid}/alpha/{fa['id']}/export?fmt=polars")
    assert exp_r.status_code == 200 and "def compute_alpha_polars" in exp_r.json()["code"]

    # 3. Single-price lossless delta strip endpoint
    bk = client.get(f"/api/sessions/{sid}/book?ts_us={2000 * SECOND}&l3=true").json()
    tk = bk["bids"][0]["tick"]
    strip_r = client.get(f"/api/sessions/{sid}/price-strip?tick={tk}&start_us={1800 * SECOND}&end_us={2100 * SECOND}")
    assert strip_r.status_code == 200 and strip_r.json()["tick"] == tk

    # 4. Cross-day Batch Alpha Runner (auto-generates 4-day multi-stock batch + computes ICIR & global cases)
    batch_r = client.post(
        "/api/alpha/batch",
        json={"code": ALPHA_TEMPLATES["ofi_slope"]["code"], "name": "Batch_OFI", "grid": "1s", "threshold": 1.6, "signalMode": "symmetric", "direction": 1},
    )
    assert batch_r.status_code == 200
    bdata = batch_r.json()
    assert bdata["sessionCount"] == 4
    assert bdata["allCausalityPassed"] is True
    assert "icir" in bdata["aggregate"] and len(bdata["sessions"]) == 4

    # 5. v0.6 Same-Engine Rust Live Monitor + External Webhook Ingest + Alert Bus
    live_st = client.get("/api/live/status")
    assert live_st.status_code == 200
    ldata = live_st.json()
    assert ldata["engine"] == "rust-l3-core-same-engine" and len(ldata["stocks"]) == 4

    # Inject a huge spoof cancel via external gateway ingest and confirm live alert fires!
    ing = client.post(
        "/api/live/ingest",
        json={
            "symbol": "999999.SZ",
            "exchange": "SZSE",
            "name": "外推测试股",
            "events": [
                {"tsUs": 1000 * SECOND, "kind": 0, "orderId": 1, "side": 1, "price": 20.00, "qty": 12000},
                {"tsUs": 1001 * SECOND, "kind": 2, "orderId": 1, "side": 1, "price": 20.00, "qty": 12000},
            ],
        },
    )
    assert ing.status_code == 200
    assert any(a["code"] == "SPOOF_CANCEL" for a in ing.json()["alerts"])


def test_backward_compatible_single_mbo_csv():
    sample = Path(__file__).resolve().parents[2] / "examples" / "orders.csv"
    tape = build_market_tape(load_single_mbo_csv(str(sample)))
    assert tape.n == 5 and tape.stats["totalVol"] == 100
    bk = tape.book_l3_at(4)
    assert bk["bids"] == [] and bk["asks"][0]["tick"] == 2533 and bk["asks"][0]["qty"] == 400
