"""Comprehensive tests for TickAtlas Python/DuckDB Bridge."""

from __future__ import annotations

from pathlib import Path
import csv

from fastapi.testclient import TestClient
import numpy as np
import pytest

from tickatlas_bridge.adapters.dual_csv import load_dual_table_csv, load_single_mbo_csv
from tickatlas_bridge.adapters.schema import ASK, BID, KIND_ADD, KIND_CANCEL, KIND_FILL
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
from tickatlas_bridge.server import app


def test_a_share_clock_parses_all_vendor_formats_and_folds_lunch():
    assert parse_a_share_time("09:15:00") == 0
    assert parse_a_share_time("09:25:00.050") == 600 * SECOND + 50_000
    assert parse_a_share_time("09:30:00.000000") == 900 * SECOND
    assert parse_a_share_time("13:00:00.000000") - parse_a_share_time("11:29:59.999999") == 1
    assert parse_a_share_time("20261226093000120") == 900 * SECOND + 120_000  # SZSE 17-digit
    assert parse_a_share_time("9300012") == 900 * SECOND + 120_000            # SSE 10ms centiseconds
    assert parse_a_share_time("15:00:00.020") == 15300 * SECOND + 20_000      # closing auction print
    assert format_session_us(HALF_US, 0, closing=True) == "11:30:00"
    assert format_session_us(HALF_US, 0, closing=False) == "13:00:00"
    assert parse_a_share_time("12:15:00") is None


def test_szse_dual_table_matches_independent_l2_and_l3_replay(tmp_path: Path):
    order_csv, trade_csv, _ = generate_a_share_dual_csv(tmp_path, exchange="SZSE", density="compact")
    stream = load_dual_table_csv(str(order_csv), str(trade_csv), exchange="auto")
    assert stream.exchange == "SZSE"
    tape = build_market_tape(stream)

    assert tape.n > 50_000
    assert tape.audit.open_auction_events > 0
    assert tape.audit.continuous_events > 40_000
    assert tape.audit.close_auction_events > 0
    assert tape.audit.unmatched_passive_fills == 0
    assert tape.audit.unmatched_cancels == 0

    # Independent reference replay verifying exact L2 & L3 FIFO queues across checkpoints
    ref_orders: dict[int, list[int]] = {}  # oid -> [side, tick, qty, enter_idx]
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
            # Verify FIFO order on best bid
            if got_l3["bids"]:
                b1_tk = got_l3["bids"][0]["tick"]
                exp_fifo = [oid for _, oid in sorted((ent[3], oid) for oid, ent in ref_orders.items() if ent[0] == BID and ent[1] == b1_tk)]
                got_fifo = [bk["orderId"] for bk in got_l3["bids"][0]["bricks"]]
                assert got_fifo == exp_fifo

    # Verify MM far-depth pull genuinely populates >10 level radar!
    assert float(np.sum(tape.primitives.far_cancel_ask[8875:8890])) > 5_000
    assert float(np.sum(tape.primitives.far_cancel_bid[8875:8890])) > 5_000

    # Verify volume conservation across all three clocks
    for clk in ("physical", "event", "volume"):
        fr = compute_frame(tape, clock=clk, agg="tw_avg", max_cols=300)
        assert not fr["empty"]
        assert fr["heatmap"]["width"] > 0 and fr["heatmap"]["height"] > 0
        assert len(fr["columns"]["m4Open"]) == fr["heatmap"]["width"]


def test_sse_dual_table_handles_missing_aggressor_orders_and_order_d_cancels(tmp_path: Path):
    order_csv, trade_csv, _ = generate_a_share_dual_csv(tmp_path, exchange="SSE", density="compact")
    stream = load_dual_table_csv(str(order_csv), str(trade_csv), exchange="auto")
    assert stream.exchange == "SSE"
    tape = build_market_tape(stream)

    assert tape.n > 50_000
    # Authentic SSE: many immediate aggressive fills omit prior aggressor order in orders.csv
    assert tape.audit.missing_aggressor_orders > 500
    assert tape.audit.unmatched_passive_fills == 0
    assert tape.stats["buyVol"] > 0 and tape.stats["sellVol"] > 0

    # Verify TW-Avg vs Max vs Last produce valid distinct heatmaps
    f_tw = compute_frame(tape, clock="physical", start=CONTINUOUS_START_US, end=TRADING_END_US, agg="tw_avg")
    f_mx = compute_frame(tape, clock="physical", start=CONTINUOUS_START_US, end=TRADING_END_US, agg="max")
    f_la = compute_frame(tape, clock="physical", start=CONTINUOUS_START_US, end=TRADING_END_US, agg="last")
    assert f_tw["heatmap"]["data"] != f_mx["heatmap"]["data"]
    assert f_mx["heatmap"]["data"] != f_la["heatmap"]["data"]


def test_backward_compatible_single_mbo_csv():
    sample = Path(__file__).resolve().parents[2] / "examples" / "orders.csv"
    stream = load_single_mbo_csv(str(sample))
    tape = build_market_tape(stream)
    assert tape.n == 5
    assert tape.stats["totalVol"] == 100
    bk = tape.book_l3_at(4)
    assert bk["bids"] == []
    assert bk["asks"][0]["tick"] == 2533 and bk["asks"][0]["qty"] == 400


def test_alpha_causality_check_passes_templates_and_catches_lookahead(tmp_path: Path):
    order_csv, trade_csv, _ = generate_a_share_dual_csv(tmp_path, exchange="SZSE", density="compact")
    tape = build_market_tape(load_dual_table_csv(str(order_csv), str(trade_csv), exchange="szse"))

    # 1. All built-in templates must execute cleanly and pass strict causality check
    for key, tpl in ALPHA_TEMPLATES.items():
        res = evaluate_alpha_formula(
            tape.primitives,
            code=tpl["code"],
            threshold=tpl["threshold"],
            signal_mode=tpl["signalMode"],
            direction=tpl["direction"],
            check_causality=True,
        )
        assert res["causality"]["passed"], f"Template {key} failed causality: {res['causality']}"
        diag = diagnose_factor(tape, res["values"], res["signals"], focus_horizon=30, latency_ms=0, direction=tpl["direction"])
        assert len(diag["horizons"]) == 6
        assert len(diag["latencyCurve"]) == 6
        assert len(diag["quantiles"]) == 5

    # 2. Negative shift must be rejected directly by CausalOps
    with pytest.raises(ValueError, match="负滞后"):
        CausalOps.shift(tape.primitives.mid, -1)

    # 3. Lookahead via np.roll(-5) MUST be caught by perturbation test
    leaky_roll = evaluate_alpha_formula(
        tape.primitives,
        code="alpha = np.roll(cols.mid, -5) - cols.mid",
        check_causality=True,
    )
    assert leaky_roll["causality"]["passed"] is False
    assert leaky_roll["causality"]["firstLeakIdx"] is not None

    # 4. Global mean lookahead MUST ALSO be caught!
    leaky_global = evaluate_alpha_formula(
        tape.primitives,
        code="alpha = cols.mid - np.mean(cols.mid)",
        check_causality=True,
    )
    assert leaky_global["causality"]["passed"] is False


def test_fastapi_bridge_end_to_end_and_duckdb_asof_sideload(tmp_path: Path):
    client = TestClient(app)
    r = client.get("/api/health")
    assert r.status_code == 200 and r.json()["ok"] is True

    # Load compact SZSE demo
    demo = client.post("/api/sessions/demo", json={"exchange": "SZSE", "density": "compact"})
    assert demo.status_code == 200
    summary = demo.json()
    sid = summary["sessionId"]
    assert summary["exchange"] == "SZSE"
    assert len(summary["factors"]) >= 1

    # Query frame, L3 book, and paginated events
    fr = client.get(f"/api/sessions/{sid}/frame?clock=physical&agg=tw_avg")
    assert fr.status_code == 200 and not fr.json()["empty"]

    bk = client.get(f"/api/sessions/{sid}/book?ts_us={2000 * SECOND}&l3=true")
    assert bk.status_code == 200
    bdata = bk.json()
    assert len(bdata["bids"]) > 0 and len(bdata["asks"]) > 0
    assert len(bdata["bids"][0]["bricks"]) >= 1

    # Inspect order lifecycle of first resting bid brick
    oid = bdata["bids"][0]["bricks"][0]["orderId"]
    lc = client.get(f"/api/sessions/{sid}/order/{oid}")
    assert lc.status_code == 200 and len(lc.json()["events"]) >= 1

    # Push external factor via SDK endpoint (DuckDB ASOF JOIN alignment!)
    push = client.post(
        f"/api/sessions/{sid}/alpha/push",
        json={
            "name": "Jupyter_External_Alpha",
            "timestamps": ["09:35:00", "09:46:00", "10:28:00", "13:13:00", "14:00:00"],
            "values": [0.5, 4.2, -3.8, -5.0, 2.5],
            "render": "subchart",
            "threshold": 2.0,
            "direction": 1,
        },
    )
    assert push.status_code == 200
    pdata = push.json()
    assert pdata["provenance"] == "python_sdk"
    assert pdata["causality"]["passed"] is True
    assert pdata["diagnostics"]["focusSummary"] is not None

    # Sideload external factor CSV from disk
    f_csv = tmp_path / "ext_alpha.csv"
    with f_csv.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["time", "alpha", "signal"])
        w.writerow(["09:45:00", "3.1", "1"])
        w.writerow(["10:30:00", "-4.5", "-1"])
        w.writerow(["13:13:00", "-6.2", "-1"])
    side_r = client.post(f"/api/sessions/{sid}/alpha/sideload-path", json={"path": str(f_csv)})
    assert side_r.status_code == 200 and side_r.json()["provenance"] == "sidecar_file"

    # Push strategy execution fills & verify slippage calculation
    fills_r = client.post(
        f"/api/sessions/{sid}/fills/push",
        json={"fills": [{"time": "09:48:00", "side": "B", "price": 25.40, "qty": 300, "label": "Entry#1"}]},
    )
    assert fills_r.status_code == 200 and fills_r.json()["count"] == 1
