"""QR Jupyter / Python Quickstart for TickAtlas v2 Bridge.

Run while the local bridge is up (`npm run dev` or `cd bridge && uv run tickatlas-bridge`):
    cd bridge && uv run python ../examples/jupyter_quickstart.py
"""

from __future__ import annotations

import tickatlas_bridge as ta


def main() -> None:
    client = ta.connect("http://127.0.0.1:8765")
    print("Bridge health:", client.health())

    sessions = client.list_sessions()
    if sessions:
        handle = client.attach(sessions[0]["sessionId"])
        print("Attached to active session:", handle.session_id, sessions[0]["label"])
    else:
        handle = client.load_demo("SZSE")
        print("Loaded SZSE demo session:", handle.session_id)

    # 1. Evaluate a custom causal Python/NumPy formula right on the bridge
    res = handle.eval_formula(
        name="OFI + 远端撤离复合因子",
        code="""
ofi_z = ops.zscore(ops.ema(cols.ofi_1, 10), 120)
far_pull = ops.log1p(np.sqrt(ops.rolling_sum(cols.far_cancel_ask, 10) * ops.rolling_sum(cols.far_cancel_bid, 10)) / 300.0)
alpha = ofi_z - 0.6 * far_pull
""",
        render="subchart",
        threshold=1.5,
        signal_mode="symmetric",
        direction=1,
    )
    print("Causality check:", res["causality"]["message"])
    print("30s Focus Summary:", res["diagnostics"]["focusSummary"])

    # 2. Push simulated strategy execution fills for live slippage attribution on chart
    fills = handle.push_fills([
        {"time": "09:48:15", "side": "S", "price": 25.37, "qty": 500, "label": "Iceberg Fade"},
        {"time": "13:13:02", "side": "S", "price": 25.32, "qty": 800, "label": "MM Pull Short"},
    ])
    print("Pushed fills:", fills["count"])


if __name__ == "__main__":
    main()
