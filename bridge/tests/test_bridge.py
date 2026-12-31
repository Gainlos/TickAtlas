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

    # 4. Cross-session Batch Alpha Runner (pass explicit sessions for offline CI determinism)
    batch_r = client.post(
        "/api/alpha/batch",
        json={
            "sessionIds": [sid, r1.json()["sessionId"]],
            "code": ALPHA_TEMPLATES["ofi_slope"]["code"],
            "name": "Batch_OFI",
            "grid": "1s",
            "threshold": 1.6,
            "signalMode": "symmetric",
            "direction": 1,
        },
    )
    assert batch_r.status_code == 200
    bdata = batch_r.json()
    assert bdata["sessionCount"] == 2
    assert bdata["allCausalityPassed"] is True
    assert "icir" in bdata["aggregate"] and len(bdata["sessions"]) == 2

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


def test_v07_rust_query_maker_v2_regimes_and_sensitivity_2d(tmp_path: Path):
    """Verify v0.7 native Rust L3 book equivalence, mmap cache, A-share Maker v2 fees/chase, regimes & 2D sensitivity."""
    from tickatlas_bridge.engine.cache import compute_fingerprint, load_tape_cache, save_tape_cache
    from tickatlas_bridge.engine.rust_backend import reconstruct_book_l3_rust

    o_p, t_p, _ = generate_a_share_dual_csv(tmp_path / "v07", exchange="SZSE", density="compact")
    tape = build_market_tape(load_dual_table_csv(str(o_p), str(t_p), exchange="SZSE"))

    # 1. Verify Rust L3 reconstruction matches Python reconstruct_l3_state bit-for-bit across random points
    for ev_i in (500, tape.n // 3, tape.n // 2, tape.n - 50):
        r_bids, r_asks = reconstruct_book_l3_rust(tape, ev_i, prev_event_idx=max(0, ev_i - 40), depth=10, max_bricks=16)
        py_active = tape.reconstruct_l3_state(ev_i)
        py_bid_tot: dict[int, int] = {}
        py_ask_tot: dict[int, int] = {}
        for _, (sd, tk, q, _) in py_active.items():
            if q > 0:
                if sd == 1:
                    py_bid_tot[tk] = py_bid_tot.get(tk, 0) + q
                else:
                    py_ask_tot[tk] = py_ask_tot.get(tk, 0) + q
        top_b = sorted(py_bid_tot.items(), key=lambda x: -x[0])[:10]
        top_a = sorted(py_ask_tot.items(), key=lambda x: x[0])[:10]
        assert [(r["tick"], r["qty"]) for r in r_bids] == top_b
        assert [(r["tick"], r["qty"]) for r in r_asks] == top_a

    # 2. Verify zero-copy mmap_npy_v1 cache round-trip works seamlessly with Rust queries + DuckDB view
    fp = compute_fingerprint([str(o_p), str(t_p)], {"v": "0.7"})
    save_tape_cache(tape, tmp_path / "cache", fp)
    loaded = load_tape_cache(tmp_path / "cache", fp)
    assert loaded is not None and loaded.n == tape.n
    assert loaded.book_l3_at(tape.n // 2)["bids"] == tape.book_l3_at(tape.n // 2)["bids"]
    assert loaded.duck is not None and loaded.duck.execute("SELECT COUNT(*) FROM primitives_1s").fetchone()[0] > 15000

    # 3. Verify FastAPI v0.7 endpoints: Maker v2 A-share fees + Chase + Regimes + 2D Sensitivity Heatmap
    client = TestClient(app)
    demo = client.post("/api/sessions/demo", json={"exchange": "SZSE", "density": "compact"}).json()
    sid = demo["sessionId"]

    ev_res = client.post(
        f"/api/sessions/{sid}/alpha/eval",
        json={
            "name": "OFI_v07_Test",
            "code": "alpha = ops.rolling_sum(cols.ofi_1, 10) / (cols.ask1_qty + cols.bid1_qty + 1.0)",
            "grid": "1s",
            "threshold": 1.2,
            "signalMode": "symmetric",
            "direction": 1,
            "focusHorizon": 30,
            "latencyMs": 20,
            "feeBps": 1.5,
            "stampDutyBps": 5.0,
            "maxWaitMs": 8000,
            "cancelLatencyMs": 20,
            "chaseOnTimeout": True,
        },
    )
    assert ev_res.status_code == 200
    body = ev_res.json()
    diag = body["diagnostics"]
    mk = diag["maker"]
    assert mk["available"] is True
    assert mk["engine"] == "rust-maker-v2"
    assert mk["roundTripCostBps"] == 8.0
    assert "makerAfterFeeBps" in mk and "hybridAfterFeeBps" in mk
    assert "filledPassive" in mk and "filledCancelRace" in mk and "filledChase" in mk
    assert len(diag["regimes"]) == 6
    assert {r["key"] for r in diag["regimes"]} == {"open_30m", "am_mid", "pm_mid", "close_27m", "high_vol", "low_vol"}

    # 2D Parameter Sensitivity (5x5 Window x Threshold)
    sens = client.post(
        f"/api/sessions/{sid}/alpha/sensitivity",
        json={
            "code": "alpha = ops.rolling_sum(cols.ofi_1, 10) / (cols.ask1_qty + cols.bid1_qty + 1.0)",
            "grid": "1s",
            "threshold": 1.2,
            "signalMode": "symmetric",
            "direction": 1,
            "focusHorizon": 30,
            "latencyMs": 20,
            "feeBps": 1.5,
            "stampDutyBps": 5.0,
            "chaseOnTimeout": True,
        },
    )
    assert sens.status_code == 200
    sb = sens.json()
    assert len(sb["windows"]) == 5 and len(sb["thresholds"]) == 5
    assert len(sb["cells"]) == 5 and all(len(row) == 5 for row in sb["cells"])
    assert 0.0 <= sb["stabilityScore"] <= 100.0
    assert sb["verdict"] in ("robust", "moderate", "overfit_spike")


def test_lobster_nasdaq_l3_adapter_and_us_calendar(tmp_path: Path):
    """Verify genuine NASDAQ TotalView-ITCH LOBSTER L3 adapter, US 09:30-16:00 calendar, hidden Type 5 fills & exact ob0."""
    from tickatlas_bridge.adapters.lobster import load_lobster_csv
    from tickatlas_bridge.engine.clock import US_DAY_BUFFER_END_S, parse_market_time

    # Verbatim NASDAQ TotalView-ITCH message_10 + orderbook_10 opening rows (AMZN 2012-06-21)
    msg_csv = tmp_path / "AMZN_2012-06-21_34200000_57600000_message_10.csv"
    ob_csv = tmp_path / "AMZN_2012-06-21_34200000_57600000_orderbook_10.csv"
    msg_csv.write_text(
        "\n".join([
            "34200.017459617,5,0,1,2238200,-1",          # Type 5 hidden iceberg fill (aggressor = +1 buy!)
            "34200.18960767,1,11885113,21,2238100,1",    # Type 1 Bid ADD @ $223.81
            "34200.18960767,1,3911376,20,2239600,-1",    # Type 1 Ask ADD @ $223.96
            "34200.190226476,4,11885113,10,2238100,1",   # Type 4 Visible partial FILL on Bid 11885113 (aggressor = -1 sell)
            "34200.191995029,2,11885113,5,2238100,1",    # Type 2 Partial CANCEL on Bid 11885113 (left=6)
            "34200.250000000,3,3911376,20,2239600,-1",   # Type 3 Full DELETE on Ask 3911376
            "34200.391412940,4,14585251,100,2239500,-1", # Type 4 Pre-open Ask1 @ $223.95 fully filled!
            "51053.000000000,1,99800001,100,2239200,-1", # Midday Ask @ 14:10:53 (right after 72% cut for causality test)
            "57599.500000000,1,99900001,100,2239000,-1", # Late-day Ask @ 15:59:59.500
        ]) + "\n",
        encoding="utf-8",
    )
    ob_csv.write_text(
        "2239500,100,2231800,100,2239900,100,2230700,200,2240000,220,2230400,100\n",
        encoding="utf-8",
    )

    assert format_session_us(0, 0, calendar="US_NASDAQ") == "09:30:00"
    assert format_session_us(23400 * SECOND, 0, calendar="US_NASDAQ") == "16:00:00"
    assert parse_market_time("12:15:00", calendar="US_NASDAQ") == (2 * 3600 + 45 * 60) * SECOND

    stream = load_lobster_csv(str(msg_csv), str(ob_csv))
    assert stream.exchange == "NASDAQ"
    assert stream.symbol == "AMZN"
    assert stream.calendar == "US_NASDAQ"

    tape = build_market_tape(stream)
    assert tape.calendar == "US_NASDAQ"
    assert tape.primitives.n_bars == US_DAY_BUFFER_END_S
    assert tape.primitives_100ms.n_bars == US_DAY_BUFFER_END_S * 10
    assert tape.stats["currency"] == "$"
    assert tape.stats["limitUp"] == 0.0 and tape.stats["limitDown"] == 0.0
    assert tape.stats["totalVol"] == 111  # 1 (Type 5) + 10 + 100
    assert tape.audit.unmatched_cancels == 0
    assert tape.audit.unmatched_passive_fills == 0

    # Verify exact FIFO order remainder & opening Ask1 depletion via Rust L3 core
    bk = tape.book_l3_at(tape.n - 1, depth=10, max_bricks_per_level=16)
    assert bk["bids"][0]["tick"] == 22381 and bk["bids"][0]["qty"] == 6
    assert bk["bids"][0]["bricks"][0]["orderId"] == 11885113
    assert bk["asks"][0]["tick"] == 22390 and bk["asks"][0]["qty"] == 100
    # Ask1 @ $223.95 (pre-open 100 shares) was completely filled by event 6!
    assert all(r["tick"] != 22395 for r in bk["asks"])

    # Verify US_NASDAQ frame + FastAPI load-paths auto-detect + US 6-regime diagnostics
    fr = compute_frame(tape, clock="physical", agg="tw_avg", max_cols=120)
    assert fr["calendar"]["id"] == "US_NASDAQ"
    assert fr["calendar"]["currency"] == "$"
    assert fr["calendar"]["lunchFoldUs"] == 0

    client = TestClient(app)
    cat_r = client.get("/api/datasets/lobster")
    assert cat_r.status_code == 200
    assert {d["symbol"] for d in cat_r.json()["datasets"]} >= {"AAPL", "AMZN", "GOOG", "MSFT", "INTC"}

    ld = client.post("/api/sessions/load-paths", json={"orderCsv": str(msg_csv), "tradeCsv": str(ob_csv), "mode": "lobster"})
    assert ld.status_code == 200
    body = ld.json()
    assert body["exchange"] == "NASDAQ" and body["calendar"]["id"] == "US_NASDAQ" and body["calendar"]["currency"] == "$"
    ev = client.post(
        f"/api/sessions/{body['sessionId']}/alpha/eval",
        json={"name": "US_OFI", "code": "alpha = cols.ofi_1", "grid": "1s", "threshold": 1.0, "feeBps": 0.3, "stampDutyBps": 0.0},
    )
    assert ev.status_code == 200
    reg_keys = {r["key"] for r in ev.json()["diagnostics"]["regimes"]}
    assert {"open_60m", "am_mid", "pm_mid", "close_90m"}.issubset(reg_keys)

    # Verify US_NASDAQ causality leak report uses US EST clock (14:10:xx EST, not A-share lunch-folded time)
    leaky_us = evaluate_alpha_formula(tape, code="alpha = np.roll(cols.mid, -5) - cols.mid", grid="1s")
    assert leaky_us["causality"]["passed"] is False
    assert leaky_us["causality"]["firstLeakTime"].startswith("14:10:")

    # Verify catalog auto-pairs LOBSTER message + orderbook CSVs
    cat_lob = scan_local_catalog(str(tmp_path))
    assert any(p["exchange"] == "LOBSTER" for p in cat_lob["pairs"])

    # Verify corrupted mmap cache directory returns None cleanly instead of raising
    from tickatlas_bridge.engine.cache import load_tape_cache, save_tape_cache

    save_tape_cache(tape, tmp_path / "croot", "corrupt_test")
    (tmp_path / "croot" / "sessions" / "corrupt_test" / "arrays" / "ts_us.npy").unlink()
    assert load_tape_cache(tmp_path / "croot", "corrupt_test") is None


def test_binance_btcusdt_raw_slice_and_price_binning(tmp_path: Path) -> None:
    """Verify Tardis Binance L2 + Trades raw-tick UTC slicing, arg_max opening book,
    trade-vs-cancel separation, fixed-point BTC qty_scale, and dynamic WebGL2 price binning."""
    import base64

    from tickatlas_bridge.adapters.binance import load_binance_tardis_slice
    from tickatlas_bridge.engine.clock import SECOND, format_session_us, parse_market_time

    # 2025-01-01T00:00:00Z in microseconds
    day0 = 1_735_689_600 * 1_000_000
    h06 = day0 + 6 * 3600 * 1_000_000
    h10 = day0 + 10 * 3600 * 1_000_000
    h12 = day0 + 12 * 3600 * 1_000_000

    l2_csv = tmp_path / "BTCUSDT_2025-01-01_incremental_book_L2.csv"
    tr_csv = tmp_path / "BTCUSDT_2025-01-01_trades.csv"

    l2_rows = [
        "exchange,symbol,timestamp,local_timestamp,is_snapshot,side,price,amount",
        # 00:00 UTC opening snapshot
        f"binance,BTCUSDT,{day0 + 100},{day0 + 100},true,ask,93576.01,4.10867",
        f"binance,BTCUSDT,{day0 + 100},{day0 + 100},true,ask,93580.00,2.50000",
        f"binance,BTCUSDT,{day0 + 100},{day0 + 100},true,bid,93576.00,3.00000",
        f"binance,BTCUSDT,{day0 + 100},{day0 + 100},true,bid,93570.00,1.20000",
        # 06:00 UTC: update ask 93576.01 -> 5.00000, add bid 93575.50 -> 2.00000
        f"binance,BTCUSDT,{h06},{h06},false,ask,93576.01,5.00000",
        f"binance,BTCUSDT,{h06 + 50},{h06 + 50},false,bid,93575.50,2.00000",
        # 10:00 UTC: delete old bid 93570.00 -> must NOT appear in 12:00 UTC opening book!
        f"binance,BTCUSDT,{h10},{h10},false,bid,93570.00,0.0",
        # --- Inside 12:00–16:00 UTC slice ---
        # 12:00:01.002: Ask 93576.01 drops by 0.50000 right after 0.50000 buy trade at 12:00:01.000 -> NOT a cancel!
        f"binance,BTCUSDT,{h12 + 1_002_000},{h12 + 1_002_000},false,ask,93576.01,4.50000",
        # 12:00:05.000: Un-traded cancel of 1.25000 BTC on Bid 93576.00 (3.00000 -> 1.75000) -> genuine cancel!
        f"binance,BTCUSDT,{h12 + 5_000_000},{h12 + 5_000_000},false,bid,93576.00,1.75000",
        # 13:30:00: Price surges +$1,424 to $95,000.00 -> forces dynamic price_bin_ticks > 1 (raw span 142,500 ticks!)
        f"binance,BTCUSDT,{h12 + 5400 * SECOND},{h12 + 5400 * SECOND},false,ask,93576.01,0.0",
        f"binance,BTCUSDT,{h12 + 5400 * SECOND + 10},{h12 + 5400 * SECOND + 10},false,ask,93580.00,0.0",
        f"binance,BTCUSDT,{h12 + 5400 * SECOND + 20},{h12 + 5400 * SECOND + 20},false,bid,94999.00,2.25000",
        f"binance,BTCUSDT,{h12 + 5400 * SECOND + 30},{h12 + 5400 * SECOND + 30},false,ask,95000.00,3.75000",
    ]
    tr_rows = [
        "exchange,symbol,timestamp,local_timestamp,id,side,price,amount",
        # Buy trade 0.50000 BTC at 12:00:01.000
        f"binance,BTCUSDT,{h12 + 1_000_000},{h12 + 1_000_500},1001,buy,93576.01,0.50000",
        # Sell trade 0.25000 BTC at 13:30:01.000
        f"binance,BTCUSDT,{h12 + 5401 * SECOND},{h12 + 5401 * SECOND + 500},1002,sell,94999.00,0.25000",
    ]
    l2_csv.write_text("\n".join(l2_rows) + "\n", encoding="utf-8")
    tr_csv.write_text("\n".join(tr_rows) + "\n", encoding="utf-8")

    # Verify Crypto calendar clock formatting & parsing
    assert format_session_us(0, 0, calendar="CRYPTO_UTC_12_16_BTC") == "12:00:00"
    assert format_session_us(4 * 3600 * SECOND, 0, calendar="CRYPTO_UTC_12_16_BTC") == "16:00:00"
    assert parse_market_time("13:30:00", calendar="CRYPTO_UTC_12_16_BTC") == 5400 * SECOND

    stream = load_binance_tardis_slice(str(l2_csv), str(tr_csv), start_hour=12, end_hour=16)
    assert stream.exchange == "BINANCE"
    assert stream.symbol == "BTCUSDT"
    assert stream.calendar == "CRYPTO_UTC_12_16_BTC"

    tape = build_market_tape(stream)
    assert tape.calendar == "CRYPTO_UTC_12_16_BTC"
    assert tape.stats["qtyScale"] == 100_000
    assert tape.stats["qtyUnit"] == "BTC"
    # Exact fixed-point volume: 0.50000 + 0.25000 = 0.75000 BTC = 75_000 scaled units
    assert tape.stats["totalVol"] == 75_000
    assert tape.stats["buyVol"] == 50_000
    assert tape.stats["sellVol"] == 25_000

    # Zero crossed ticks anywhere on the tape
    valid_both = (tape.best_bid_tick > 0) & (tape.best_ask_tick > 0)
    assert int(np.count_nonzero(tape.best_bid_tick[valid_both] >= tape.best_ask_tick[valid_both])) == 0

    # Verify opening book at 12:00 UTC reconstructed exact 06:00 updates and omitted 10:00 deleted 93570.00!
    bk0 = tape.book_l3_at(tape.after(500_000) - 1, depth=10, max_bricks_per_level=1)
    assert bk0["asks"][0]["tick"] == 9_357_601 and bk0["asks"][0]["qty"] == 500_000
    assert bk0["bids"][0]["tick"] == 9_357_600 and bk0["bids"][0]["qty"] == 300_000
    assert bk0["bids"][1]["tick"] == 9_357_550 and bk0["bids"][1]["qty"] == 200_000
    assert all(r["tick"] != 9_357_000 for r in bk0["bids"])

    # Verify trade-vs-cancel separation: 0.50000 BTC trade drop was NOT counted as cancel; only 1.25000 BTC was!
    assert int(tape.primitives.cancel_ask_vol[1]) == 0
    assert int(tape.primitives.cancel_bid_vol[5]) == 125_000

    # Verify dynamic price binning keeps WebGL2 texture height <= 800 over $1,424 BTC range
    fr = compute_frame(tape, clock="physical", agg="tw_avg", max_cols=160)
    assert fr["calendar"]["id"] == "CRYPTO_UTC_12_16_BTC"
    assert fr["calendar"]["qtyScale"] == 100_000
    assert fr["heatmap"]["priceBinTicks"] > 1
    assert 1 <= fr["heatmap"]["height"] <= 800
    raw_rg8 = np.frombuffer(base64.b64decode(fr["heatmap"]["data"]), dtype=np.uint8)
    assert raw_rg8.size == fr["heatmap"]["width"] * fr["heatmap"]["height"] * 2
    assert int(raw_rg8.max()) > 0

    # Verify FastAPI catalog, inspect-csv auto-detect, load-paths & 6-regime Crypto diagnostics
    client = TestClient(app)
    cat_b = client.get("/api/datasets/binance")
    assert cat_b.status_code == 200
    assert any(d["symbol"] == "BTCUSDT" for d in cat_b.json()["datasets"])

    insp = client.post("/api/sessions/inspect-csv", json={"path": str(l2_csv)})
    assert insp.status_code == 200
    assert insp.json()["guessedExchange"] == "binance"

    ld = client.post(
        "/api/sessions/load-paths",
        json={"orderCsv": str(l2_csv), "tradeCsv": str(tr_csv), "mode": "binance", "startHour": 12, "endHour": 16},
    )
    assert ld.status_code == 200
    body = ld.json()
    assert body["exchange"] == "BINANCE"
    assert body["calendar"]["id"] == "CRYPTO_UTC_12_16_BTC"
    ev = client.post(
        f"/api/sessions/{body['sessionId']}/alpha/eval",
        json={"name": "BTC_OFI", "code": "alpha = cols.ofi_1", "grid": "1s", "threshold": 1.0, "feeBps": 2.5, "stampDutyBps": 0.0},
    )
    assert ev.status_code == 200
    reg_keys = {r["key"] for r in ev.json()["diagnostics"]["regimes"]}
    assert {"crypto_q1", "crypto_q2", "crypto_q3", "crypto_q4", "high_vol", "low_vol"}.issubset(reg_keys)


def test_cme_databento_mbo_l3_and_ashare_cn_catalog(tmp_path: Path) -> None:
    """Verify CME Globex / Databento MBO L3 state machine (R/A/M/C/F/T), FIFO queue priority,
    native $0.25 tick heatmap binning (zero black gaps), L3 Maker sim, and Chinese A-share Parquet pairing."""
    import base64
    from datetime import datetime
    from zoneinfo import ZoneInfo

    import duckdb

    from tickatlas_bridge.adapters.cme_mbo import load_cme_mbo_slice
    from tickatlas_bridge.engine.clock import SECOND, format_session_us

    ny = ZoneInfo("America/New_York")
    t0800 = int(datetime(2026, 11, 9, 8, 0, 0, tzinfo=ny).timestamp() * 1e9)
    t0930 = int(datetime(2026, 11, 9, 9, 30, 0, tzinfo=ny).timestamp() * 1e9)
    ns_s = 1_000_000_000
    px = lambda d: int(round(d * 1e9))

    # Build real-schema Databento/CME MBO Parquet with outright ESZ6 + spread ESZ6-ESH7
    rows = [
        # Book clear + pre-slice snapshot orders at 08:00 NY
        (t0800, t0800, 1, "R", "N", 9223372036854775807, 0, 1, 0, 128, 0, 1, "ESZ6"),
        (t0800 + 1000, t0800 + 1000, 1, "A", "B", px(6000.00), 80, 1, 1001, 32, 0, 2, "ESZ6"),
        (t0800 + 2000, t0800 + 2000, 1, "A", "B", px(6000.00), 50, 1, 1002, 32, 0, 3, "ESZ6"),
        (t0800 + 3000, t0800 + 3000, 1, "A", "B", px(5999.75), 120, 1, 1003, 32, 0, 4, "ESZ6"),
        (t0800 + 4000, t0800 + 4000, 1, "A", "A", px(6000.25), 90, 1, 2001, 32, 0, 5, "ESZ6"),
        (t0800 + 5000, t0800 + 5000, 1, "A", "A", px(6000.50), 140, 1, 2002, 32, 0, 6, "ESZ6"),
        # Calendar spread row (must be ignored when auto-selecting front outright ESZ6)
        (t0800 + 6000, t0800 + 6000, 2, "A", "B", px(-12.50), 20, 1, 9001, 32, 0, 7, "ESZ6-ESH7"),
        # --- Inside 09:30–10:30 NY slice ---
        # 09:30:01: In-place Modify size down on 1001 (80 -> 60): must KEEP FIFO rank #1 ahead of 1002!
        (t0930 + 1 * ns_s, t0930 + 1 * ns_s, 1, "M", "B", px(6000.00), 60, 1, 1001, 128, 0, 8, "ESZ6"),
        # 09:30:02: Passive fill of 30 contracts on Ask 2001 @ 6000.25 (+ matching 'T' print -> zero double-count!)
        (t0930 + 2 * ns_s, t0930 + 2 * ns_s, 1, "T", "B", px(6000.25), 30, 1, 0, 0, 0, 9, "ESZ6"),
        (t0930 + 2 * ns_s + 50, t0930 + 2 * ns_s + 50, 1, "F", "A", px(6000.25), 30, 1, 2001, 128, 0, 10, "ESZ6"),
        # 09:30:03: Price-move Modify on 1003 (5999.75 -> 6000.00, size 40): moves behind 1001 & 1002!
        (t0930 + 3 * ns_s, t0930 + 3 * ns_s, 1, "M", "B", px(6000.00), 40, 1, 1003, 128, 0, 11, "ESZ6"),
        # 09:30:04: Partial cancel 10 on Ask 2002 (140 -> 130)
        (t0930 + 4 * ns_s, t0930 + 4 * ns_s, 1, "C", "A", px(6000.50), 10, 1, 2002, 128, 0, 12, "ESZ6"),
        # 09:30:05: Aggressive sell hitting Bid 1001 @ 6000.00 for 25 contracts (leaves 35 on 1001)
        (t0930 + 5 * ns_s, t0930 + 5 * ns_s, 1, "T", "A", px(6000.00), 25, 1, 0, 0, 0, 13, "ESZ6"),
        (t0930 + 5 * ns_s + 50, t0930 + 5 * ns_s + 50, 1, "F", "B", px(6000.00), 25, 1, 1001, 128, 0, 14, "ESZ6"),
    ]
    mbo_pq = tmp_path / "es-mbo-2026-11-09.parquet"
    con = duckdb.connect(":memory:")
    con.execute(
        """
        CREATE TABLE m (
            ts_recv UBIGINT, ts_event UBIGINT, instrument_id UINTEGER,
            action VARCHAR, side VARCHAR, price BIGINT, size UINTEGER,
            channel_id UTINYINT, order_id UBIGINT, flags UTINYINT,
            ts_in_delta INTEGER, sequence UINTEGER, symbol VARCHAR
        )
        """
    )
    con.executemany("INSERT INTO m VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)
    con.execute(f"COPY m TO '{mbo_pq.as_posix()}' (FORMAT PARQUET)")
    con.close()

    stream = load_cme_mbo_slice(str(mbo_pq), start_min=9 * 60 + 30, end_min=10 * 60 + 30)
    assert stream.exchange == "CME"
    assert stream.symbol == "ESZ6"
    assert stream.calendar == "CME_EST_0930_1030_T25"
    assert format_session_us(0, 0, calendar=stream.calendar) == "09:30:00"
    assert format_session_us(3600 * SECOND, 0, calendar=stream.calendar) == "10:30:00"

    tape = build_market_tape(stream)
    # Zero double-counting: totalVol = 30 (buy) + 25 (sell) = 55 contracts
    assert tape.stats["totalVol"] == 55
    assert tape.stats["buyVol"] == 30
    assert tape.stats["sellVol"] == 25
    assert tape.stats["cvd"] == 5
    vb = (tape.best_bid_tick > 0) & (tape.best_ask_tick > 0)
    assert int(np.count_nonzero(tape.best_bid_tick[vb] >= tape.best_ask_tick[vb])) == 0

    # Verify exact L3 FIFO queue order at 6000.00: [1001 (rem 35), 1002 (50), 1003 (40)]!
    bk = tape.book_l3_at(tape.n - 1, depth=10, max_bricks_per_level=16)
    bid1 = bk["bids"][0]
    assert bid1["tick"] == 600_000 and bid1["qty"] == 125
    assert [b["orderId"] for b in bid1["bricks"]] == [1001, 1002, 1003]
    assert [b["qty"] for b in bid1["bricks"]] == [35, 50, 40]
    assert bk["asks"][0]["tick"] == 600_025 and bk["asks"][0]["qty"] == 60
    assert bk["asks"][1]["tick"] == 600_050 and bk["asks"][1]["qty"] == 130

    # Verify full single-order lifecycle for 1001
    lc = tape.order_lifecycle(1001)
    assert lc is not None and lc["initQty"] == 80 and lc["canceledQty"] == 20 and lc["filledQty"] == 25 and lc["remainingQty"] == 35

    # Verify native $0.25 tick binning (priceBinTicks == 25 -> zero empty black gaps!)
    fr = compute_frame(tape, clock="physical", agg="tw_avg", max_cols=120)
    assert fr["calendar"]["tickSizeCents"] == 25
    assert fr["heatmap"]["priceBinTicks"] == 25
    raw_rg8 = np.frombuffer(base64.b64decode(fr["heatmap"]["data"]), dtype=np.uint8)
    assert raw_rg8.size == fr["heatmap"]["width"] * fr["heatmap"]["height"] * 2
    assert int(raw_rg8.max()) > 0

    # Verify FastAPI CME catalog, inspect-csv auto-detect, load-paths & 6-regime CME diagnostics
    client = TestClient(app)
    cat_c = client.get("/api/datasets/cme")
    assert cat_c.status_code == 200
    assert {"ES", "GC", "NQ"}.issubset({d["symbol"] for d in cat_c.json()["datasets"]})

    insp = client.post("/api/sessions/inspect-csv", json={"path": str(mbo_pq)})
    assert insp.status_code == 200 and insp.json()["guessedExchange"] == "cme_mbo"

    ld = client.post(
        "/api/sessions/load-paths",
        json={"orderCsv": str(mbo_pq), "mode": "cme_mbo", "startMin": 570, "endMin": 630},
    )
    assert ld.status_code == 200 and ld.json()["exchange"] == "CME"
    ev = client.post(
        f"/api/sessions/{ld.json()['sessionId']}/alpha/eval",
        json={"name": "ES_OFI", "code": "alpha = cols.ofi_1", "grid": "1s", "threshold": 1.0, "feeBps": 0.05, "stampDutyBps": 0.0, "simQty": 5},
    )
    assert ev.status_code == 200
    reg_keys = {r["key"] for r in ev.json()["diagnostics"]["regimes"]}
    assert {"cme_q1", "cme_q2", "cme_q3", "cme_q4", "high_vol", "low_vol"}.issubset(reg_keys)

    # Verify Chinese A-share HuggingFace Parquet directory auto-pairing (逐笔委托.parquet + 逐笔成交.parquet)
    cn_dir = tmp_path / "20260105"
    cn_dir.mkdir()
    con2 = duckdb.connect(":memory:")
    con2.execute("CREATE TABLE o (证券代码 VARCHAR, 时间 VARCHAR, 委托序号 BIGINT, 价格 DOUBLE, 数量 BIGINT, 方向 VARCHAR)")
    con2.execute("INSERT INTO o VALUES ('000001.SZ', '09:30:00.100', 1, 10.50, 1000, 'B')")
    con2.execute(f"COPY o TO '{(cn_dir / '逐笔委托.parquet').as_posix()}' (FORMAT PARQUET)")
    con2.execute("CREATE TABLE t (证券代码 VARCHAR, 时间 VARCHAR, 成交序号 BIGINT, 叫买序号 BIGINT, 叫卖序号 BIGINT, 价格 DOUBLE, 数量 BIGINT, 买卖标志 VARCHAR)")
    con2.execute("INSERT INTO t VALUES ('000001.SZ', '09:30:01.100', 2, 1, 0, 10.50, 500, 'B')")
    con2.execute(f"COPY t TO '{(cn_dir / '逐笔成交.parquet').as_posix()}' (FORMAT PARQUET)")
    con2.close()
    cat_cn = scan_local_catalog(str(tmp_path))
    assert any("逐笔委托" in p["orderCsv"] and "逐笔成交" in p["tradeCsv"] for p in cat_cn["pairs"])
    assert any(f["kind"] == "databento_mbo" for f in cat_cn["files"])


def test_wind_szse_ex_order_id_best_own_and_chinext_price_cage(tmp_path: Path) -> None:
    """Verify Wind/SZSE HF Parquet schema (ex_order_id over all-zero order_id),
    ORD_BEST_OWN ('U') dummy-price snapping, ChiNext 300xxx ±2% price-cage holding queue,
    and full-market multi-symbol auto-selection."""
    import duckdb

    ord_pq = tmp_path / "逐笔委托.parquet"
    trd_pq = tmp_path / "逐笔成交.parquet"
    con = duckdb.connect(":memory:")
    con.execute(
        """
        CREATE TABLE o (
            wind_code VARCHAR, ex_code VARCHAR, date INTEGER, time UINTEGER,
            order_id BIGINT, ex_order_id BIGINT, order_type VARCHAR,
            order_code VARCHAR, price DOUBLE, volume DOUBLE
        )
        """
    )
    con.execute(
        """
        CREATE TABLE t (
            wind_code VARCHAR, ex_code VARCHAR, date INTEGER, time UINTEGER,
            trade_id BIGINT, trade_code VARCHAR, order_code VARCHAR,
            bs_flag VARCHAR, price DOUBLE, volume DOUBLE,
            ask_order_id BIGINT, bid_order_id BIGINT
        )
        """
    )
    # 300059.SZ (ChiNext 20% + ±2% price cage) with Wind all-zero order_id + real ex_order_id
    o_rows = [
        # 09:30:00.100: Normal BBO @ 35.69 / 35.70 (price * 10000)
        ("300059.SZ", "SZ", 20210208, 93000100, 0, 1001, "0", "B", 356900.0, 1000.0),
        ("300059.SZ", "SZ", 20210208, 93000100, 0, 1002, "0", "S", 357000.0, 1000.0),
        # 09:30:01.000: Wind SZSE 'U' (BestOwn) Ask with dummy price=10000 (¥1.00) -> MUST snap to Ask1 (¥35.70)!
        ("300059.SZ", "SZ", 20210208, 93001000, 0, 1003, "U", "S", 10000.0, 500.0),
        # 09:30:02.000: Extreme ChiNext limit buy @ ¥42.44 (> +2% cage ¥36.41) & sell @ ¥28.30 (< -2% cage ¥34.98) -> PARKED!
        ("300059.SZ", "SZ", 20210208, 93002000, 0, 1004, "0", "B", 424400.0, 300.0),
        ("300059.SZ", "SZ", 20210208, 93002100, 0, 1005, "0", "S", 283000.0, 400.0),
        # Another stock with fewer rows to test multi-symbol auto-selection when symbol=None
        ("000001.SZ", "SZ", 20210208, 93000100, 0, 2001, "0", "B", 200000.0, 100.0),
    ]
    t_rows = [
        # 09:30:03.000: Partial fill of 200 on BestOwn Ask 1003 @ ¥35.70
        ("300059.SZ", "SZ", 20210208, 93003000, 5001, "0", "0", "B", 357000.0, 200.0, 1003, 9999),
        # 09:30:05.000: Cancel parked ChiNext cage orders 1004 & 1005 -> MUST cancel cleanly with unmatched_cancels == 0!
        ("300059.SZ", "SZ", 20210208, 93005000, 5002, "C", "0", " ", 0.0, 300.0, 0, 1004),
        ("300059.SZ", "SZ", 20210208, 93005100, 5003, "C", "0", " ", 0.0, 400.0, 1005, 0),
    ]
    con.executemany("INSERT INTO o VALUES (?,?,?,?,?,?,?,?,?,?)", o_rows)
    con.executemany("INSERT INTO t VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", t_rows)
    con.execute(f"COPY o TO '{ord_pq.as_posix()}' (FORMAT PARQUET)")
    con.execute(f"COPY t TO '{trd_pq.as_posix()}' (FORMAT PARQUET)")
    con.close()

    # Auto-selects most active equity (300059.SZ) when symbol=None!
    stream = load_dual_table_csv(str(ord_pq), str(trd_pq), exchange="auto", symbol=None)
    assert stream.symbol == "300059.SZ"
    tape = build_market_tape(stream)

    # Zero crossed ticks across entire continuous trading!
    cont = (tape.phase == 2) & (tape.best_bid_tick > 0) & (tape.best_ask_tick > 0)
    assert int(np.count_nonzero(tape.best_bid_tick[cont] >= tape.best_ask_tick[cont])) == 0
    assert tape.audit.unmatched_cancels == 0
    assert tape.stats["totalVol"] == 200

    # Verify BestOwn order 1003 snapped to ¥35.70 (1000 + 500 - 200 = 1300) and NO ¥1.00 / ¥42.44 / ¥28.30 in L3 DOM!
    bk = tape.book_l3_at(tape.n - 1, depth=10, max_bricks_per_level=16)
    assert len(bk["bids"]) == 1 and bk["bids"][0]["tick"] == 3569 and bk["bids"][0]["qty"] == 1000
    assert len(bk["asks"]) == 1 and bk["asks"][0]["tick"] == 3570 and bk["asks"][0]["qty"] == 1300
    assert sorted(b["orderId"] for b in bk["asks"][0]["bricks"]) == [1002, 1003]

    # Verify bare 6-digit symbol filter also matches 300059.SZ
    stream_bare = load_dual_table_csv(str(ord_pq), str(trd_pq), exchange="auto", symbol="300059")
    assert stream_bare.symbol == "300059.SZ" and stream_bare.n == stream.n


def test_v08_quant_rigor_ofi5_lunch_isolation_cage_checkpoint_and_sandbox(tmp_path: Path) -> None:
    """Regression suite for all P0/P1/P2 quant audit fixes:
    1. Multi-level OFI-5 mathematical accuracy when Bid1 depletes and huge Bid6 enters Top-5
    2. A-share lunch-break isolation (OFI reset, rolling ops reset, return label exclusion, Maker isolation)
    3. Zero lookahead in event_bar / volume_bar (truncated stream invariance + zero inverted BBO)
    4. Price-cage release checkpoint consistency (ChiNext park vs STAR reject)
    5. Maker v2: exact CME sim_qty=5, negative rebate fees, partial fills, sweep exit slippage, Rust==Python
    6. AST sandbox blocks Python reflection escape; SessionStore LRU eviction
    """
    from tickatlas_bridge.adapters.dual_csv import RawMergedStream
    from tickatlas_bridge.adapters.schema import ASK, ORD_LIMIT, DataAuditReport, DataCapabilities
    from tickatlas_bridge.alpha.grids import build_feature_grid
    from tickatlas_bridge.alpha.maker_sim import simulate_maker_fills
    from tickatlas_bridge.alpha.runtime import validate_formula_ast
    from tickatlas_bridge.alpha.store import SessionStore
    from tickatlas_bridge.engine.clock import get_calendar

    # --- 1. Multi-level OFI-5 test: Bid1 depletion exposing giant Bid6 MUST yield negative OFI-5! ---
    # 6 bids @ 100..95 (Bid6 has 100,000 shares), 5 asks @ 101..105.
    # At t=901.5s, Bid1 (@100, 100 sh) is canceled -> Bid6 enters Top-5!
    # Standard level-by-level OFI-5 = -100 -100 -100 -100 -100 = -500 (NOT +99,900!)
    t0 = 900 * SECOND + 200_000  # 09:30:00.200
    t1 = 901 * SECOND + 200_000  # 09:30:01.200
    t_am_end = 8099 * SECOND + 500_000  # 11:29:59.500 (right before lunch)
    t_pm_start = 8100 * SECOND + 200_000  # 13:00:00.200 (right after lunch)
    evs = [
        # (ts, kind, pid, sid, side, tick, qty, ot)
        (t0, KIND_ADD, 1, 0, BID, 1000, 100, ORD_LIMIT),
        (t0, KIND_ADD, 2, 0, BID, 999, 100, ORD_LIMIT),
        (t0, KIND_ADD, 3, 0, BID, 998, 100, ORD_LIMIT),
        (t0, KIND_ADD, 4, 0, BID, 997, 100, ORD_LIMIT),
        (t0, KIND_ADD, 5, 0, BID, 996, 100, ORD_LIMIT),
        (t0, KIND_ADD, 6, 0, BID, 995, 100_000, ORD_LIMIT),  # giant Bid6
        (t0, KIND_ADD, 11, 0, ASK, 1001, 100, ORD_LIMIT),
        (t0, KIND_ADD, 12, 0, ASK, 1002, 100, ORD_LIMIT),
        (t0, KIND_ADD, 13, 0, ASK, 1003, 100, ORD_LIMIT),
        (t0, KIND_ADD, 14, 0, ASK, 1004, 100, ORD_LIMIT),
        (t0, KIND_ADD, 15, 0, ASK, 1005, 100, ORD_LIMIT),
        # Cancel Bid1 -> Bid6 slides into Bid5
        (t1, KIND_CANCEL, 1, 0, BID, 1000, 100, ORD_LIMIT),
        # Big price jump across 90-min lunch break (must NOT produce OFI spike at 13:00:00!)
        (t_am_end, KIND_ADD, 20, 0, BID, 1000, 5000, ORD_LIMIT),
        (t_pm_start, KIND_CANCEL, 20, 0, BID, 1000, 5000, ORD_LIMIT),
        (t_pm_start, KIND_ADD, 21, 0, BID, 1020, 8000, ORD_LIMIT),
        (t_pm_start, KIND_ADD, 22, 0, ASK, 1021, 8000, ORD_LIMIT),
    ]
    st_ofi = RawMergedStream(
        exchange="SZSE",
        symbol="000001.SZ",
        n=len(evs),
        ts_us=np.array([e[0] for e in evs], dtype=np.int64),
        seq=np.arange(1, len(evs) + 1, dtype=np.int64),
        raw_kind=np.array([e[1] for e in evs], dtype=np.uint8),
        primary_id=np.array([e[2] for e in evs], dtype=np.int64),
        secondary_id=np.array([e[3] for e in evs], dtype=np.int64),
        side=np.array([e[4] for e in evs], dtype=np.int8),
        tick=np.array([e[5] for e in evs], dtype=np.int32),
        qty=np.array([e[6] for e in evs], dtype=np.int64),
        ord_type=np.array([e[7] for e in evs], dtype=np.uint8),
        capabilities=DataCapabilities(exchange="SZSE", symbol="000001.SZ"),
        audit=DataAuditReport(),
        calendar="CN_ASHARE",
    )
    tp_ofi = build_market_tape(st_ofi)
    assert tp_ofi.primitives.ofi_1[901] == -100.0
    assert tp_ofi.primitives.ofi_5[901] == -500.0, f"Expected -500, got {tp_ofi.primitives.ofi_5[901]}"
    assert tp_ofi.primitives_100ms.ofi_5[9012] == -500.0
    # Across lunch break (sec=8100 == 13:00:00..13:00:01): OFI baseline MUST reset to 0!
    assert tp_ofi.primitives.ofi_1[8100] == 0.0
    assert tp_ofi.primitives.ofi_5[8100] == 0.0
    # CN A-share unit is shares ("股"), lot_size=100
    assert get_calendar("CN_ASHARE").qty_unit == "股"
    assert get_calendar("CN_ASHARE").lot_size == 100

    # --- 2. Segment-isolated rolling ops + Lunch-break return isolation + End-to-end event/volume_bar causality ---
    o_p, t_p, _ = generate_a_share_dual_csv(tmp_path / "v08", exchange="SZSE", density="compact")
    tape = build_market_tape(load_dual_table_csv(str(o_p), str(t_p), exchange="SZSE"))

    # Rolling sum MUST reset at afternoon open (idx=8100 -> ts=8101s, segment 2) so 11:29:59 is NOT added
    res_seg = evaluate_alpha_formula(tape, code="alpha = ops.rolling_sum(cols.total_vol, 10)", grid="1s", check_causality=True)
    assert res_seg["causality"]["passed"] is True
    assert res_seg["values"][8100] == pytest.approx(tape.primitives.total_vol[8100])

    # Event-bar & volume-bar MUST pass end-to-end raw-stream truncation causality & have ZERO inverted continuous BBO
    for g in ("event_bar", "volume_bar"):
        fg_full = build_feature_grid(tape, grid=g)
        c = fg_full.is_continuous
        b1, a1 = fg_full.cols["bid1_px"][c], fg_full.cols["ask1_px"][c]
        assert int(np.count_nonzero((b1 > 0) & (a1 > 0) & (b1 >= a1))) == 0, f"{g} had inverted BBO!"
        res_g = evaluate_alpha_formula(tape, code="alpha = cols.micro_price - cols.mid + ops.ema(cols.ofi_5, 5)", grid=g, check_causality=True)
        assert res_g["causality"]["passed"] is True

    # Return label lunch isolation: signals in last 5 min of morning (including exact 11:30:00 bar 8099) MUST yield 0!
    sigs_lunch = np.zeros(tape.primitives.n_bars, dtype=np.int8)
    sigs_lunch[8070:8100] = 1  # ts_us in [8071s..8100s] -> exit at +30s crosses HALF_US (8100s)!
    vals_lunch = np.where(sigs_lunch != 0, 5.0, np.nan)
    diag_lunch = diagnose_factor(tape, vals_lunch, sigs_lunch, focus_horizon=30, latency_ms=0, run_maker_sim=True)
    assert diag_lunch["focusSummary"]["signalCount"] == 0
    assert diag_lunch["maker"]["simulatedSignals"] == 0

    # --- 3. Price-cage release checkpoint consistency (ChiNext 300xxx park vs STAR 688xxx reject) ---
    # Event 0,1: BBO 10.00 / 10.01 (1000 / 1001)
    # Event 2: Buy @ 10.50 (1050) -> > +2% cage (1021), parked for 300059.SZ, rejected for 688981.SH!
    # Event 3,4: Cancel old ask 1001, add new ask @ 10.60 (1060) -> BBO shifts up, releasing oid=3 into book!
    cage_evs = [
        (900 * SECOND + 100_000, KIND_ADD, 1, 0, BID, 1000, 100, ORD_LIMIT),
        (900 * SECOND + 100_000, KIND_ADD, 2, 0, ASK, 1001, 100, ORD_LIMIT),
        (900 * SECOND + 200_000, KIND_ADD, 3, 0, BID, 1050, 300, ORD_LIMIT),
        (900 * SECOND + 300_000, KIND_CANCEL, 2, 0, ASK, 1001, 100, ORD_LIMIT),
        (900 * SECOND + 300_000, KIND_ADD, 4, 0, ASK, 1060, 100, ORD_LIMIT),
    ]
    def _mk_cage_tape(sym: str, ex: str):
        st = RawMergedStream(
            exchange=ex, symbol=sym, n=len(cage_evs),
            ts_us=np.array([e[0] for e in cage_evs], dtype=np.int64),
            seq=np.arange(1, len(cage_evs) + 1, dtype=np.int64),
            raw_kind=np.array([e[1] for e in cage_evs], dtype=np.uint8),
            primary_id=np.array([e[2] for e in cage_evs], dtype=np.int64),
            secondary_id=np.array([e[3] for e in cage_evs], dtype=np.int64),
            side=np.array([e[4] for e in cage_evs], dtype=np.int8),
            tick=np.array([e[5] for e in cage_evs], dtype=np.int32),
            qty=np.array([e[6] for e in cage_evs], dtype=np.int64),
            ord_type=np.array([e[7] for e in cage_evs], dtype=np.uint8),
            capabilities=DataCapabilities(exchange=ex, symbol=sym),
            audit=DataAuditReport(),
            calendar="CN_ASHARE",
        )
        return build_market_tape(st)

    tp_chinext = _mk_cage_tape("300059.SZ", "SZSE")
    bk_cn = tp_chinext.book_l3_at(4, depth=10, max_bricks_per_level=16)
    py_cn = tp_chinext.reconstruct_l3_state(4)
    # Released order #3 @ 1050 MUST appear in BOTH Rust L3 DOM and Python L3 state inside the same checkpoint window!
    assert bk_cn["bids"][0]["tick"] == 1050 and bk_cn["bids"][0]["qty"] == 300
    assert 3 in py_cn and py_cn[3][1] == 1050 and py_cn[3][2] == 300

    tp_star = _mk_cage_tape("688981.SH", "SSE")
    bk_st = tp_star.book_l3_at(4, depth=10, max_bricks_per_level=16)
    # STAR market rejects out-of-cage order immediately (must NOT release later!)
    assert all(r["tick"] != 1050 for r in bk_st["bids"])

    # --- 4. Maker v2: exact sim_qty=5 (CME/US), negative maker rebate, partial fill, sweep exit, Rust==Python ---
    # Signal at t=1s (US_NASDAQ): Bid1 @ 100.00 (10 sh ahead, oid=1), Ask1 @ 100.02.
    # Order qty=10 (lot_size=1):
    #   t=2s: Fill 10 on oid=1 (clears queue ahead)
    #   t=3s: Fill 6 on oid=99 @ 100.00 -> partial fill of 6/10 shares!
    #   t=15s (after max_wait=5s): timeout -> partial fill MUST be retained (not dropped as unfilled)!
    #   t=33s (exit): Bid1 @ 100.00 has only 4 sh, Bid2 @ 99.90 has 10 sh -> multi-level sweep exit slip > 0!
    mk_evs = [
        (100_000, KIND_ADD, 1, 0, BID, 10000, 10, ORD_LIMIT),
        (100_000, KIND_ADD, 2, 0, BID, 9990, 20, ORD_LIMIT),
        (100_000, KIND_ADD, 3, 0, ASK, 10002, 10, ORD_LIMIT),
        (2 * SECOND, KIND_FILL, 1, 900, ASK, 10000, 10, ORD_LIMIT),
        (2 * SECOND + 1000, KIND_ADD, 99, 0, BID, 10000, 10, ORD_LIMIT),
        (3 * SECOND, KIND_FILL, 99, 901, ASK, 10000, 6, ORD_LIMIT),  # leaves 4 sh at 10000 -> 6/10 partial fill for us!
        (40 * SECOND, KIND_ADD, 100, 0, ASK, 10002, 1, ORD_LIMIT),
    ]
    st_mk = RawMergedStream(
        exchange="NASDAQ", symbol="AAPL", n=len(mk_evs),
        ts_us=np.array([e[0] for e in mk_evs], dtype=np.int64),
        seq=np.arange(1, len(mk_evs) + 1, dtype=np.int64),
        raw_kind=np.array([e[1] for e in mk_evs], dtype=np.uint8),
        primary_id=np.array([e[2] for e in mk_evs], dtype=np.int64),
        secondary_id=np.array([e[3] for e in mk_evs], dtype=np.int64),
        side=np.array([e[4] for e in mk_evs], dtype=np.int8),
        tick=np.array([e[5] for e in mk_evs], dtype=np.int32),
        qty=np.array([e[6] for e in mk_evs], dtype=np.int64),
        ord_type=np.array([e[7] for e in mk_evs], dtype=np.uint8),
        capabilities=DataCapabilities(exchange="NASDAQ", symbol="AAPL", calendar="US_NASDAQ", currency="$"),
        audit=DataAuditReport(),
        calendar="US_NASDAQ",
    )
    tp_mk = build_market_tape(st_mk)
    mk_sigs = np.zeros(tp_mk.primitives.n_bars, dtype=np.int8)
    mk_sigs[0] = 1  # ts_us = 1s
    r_mk = simulate_maker_fills(
        tp_mk, tp_mk.primitives.ts_us, tp_mk.primitives.is_continuous, mk_sigs,
        horizon_s=30, latency_ms=0, sim_qty=10, max_wait_ms=5000, cancel_latency_ms=20,
        maker_fee_bps=-0.20, taker_fee_bps=0.30, stamp_duty_bps=0.0, force_python=False,
    )
    p_mk = simulate_maker_fills(
        tp_mk, tp_mk.primitives.ts_us, tp_mk.primitives.is_continuous, mk_sigs,
        horizon_s=30, latency_ms=0, sim_qty=10, max_wait_ms=5000, cancel_latency_ms=20,
        maker_fee_bps=-0.20, taker_fee_bps=0.30, stamp_duty_bps=0.0, force_python=True,
    )
    assert r_mk["execConfig"]["simQty"] == 10  # NOT clamped to 100!
    assert r_mk["filledPartial"] == 1 and r_mk["unfilledCount"] == 0
    assert r_mk["avgFillRatioPct"] == 60.0
    assert r_mk["roundTripCostBps"] == 0.1  # -0.20 maker rebate + 0.30 taker exit
    assert r_mk["takerRoundTripCostBps"] == 0.6
    assert r_mk["avgExitSlipBps"] > 0.0  # 6 sh sweeps 4@100.00 + 2@99.90!
    assert r_mk["makerNetBps"] == p_mk["makerNetBps"]
    assert r_mk["makerAfterFeeBps"] == p_mk["makerAfterFeeBps"]
    assert r_mk["avgExitSlipBps"] == p_mk["avgExitSlipBps"]

    # --- 5. AST Sandbox blocks Python reflection escape ---
    with pytest.raises(ValueError, match="安全沙盒禁止"):
        validate_formula_ast("alpha = ().__class__.__base__.__subclasses__()")
    with pytest.raises(ValueError, match="安全沙盒禁止"):
        validate_formula_ast("import os\nalpha = cols.mid")

    # --- 6. SessionStore LRU eviction caps memory ---
    lru_store = SessionStore(cache_dir=tmp_path / "lru", max_sessions=4)
    sids = []
    for _ in range(6):
        s = lru_store.load_dual_csv(str(o_p), str(t_p), exchange="SZSE")
        sids.append(s.session_id)
    assert len(lru_store.sessions) == 4
    assert sids[0] not in lru_store.sessions and sids[-1] in lru_store.sessions
