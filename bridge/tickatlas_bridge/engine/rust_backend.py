"""Zero-copy ctypes bridge to native Rust L3 order book core (libtickatlas_core)."""

from __future__ import annotations

import ctypes
from pathlib import Path
import sys
from typing import Any

import numpy as np

from .clock import DAY_BUFFER_END_S

N_100MS_BARS = DAY_BUFFER_END_S * 10

ALERT_ICEBERG = 1 << 0
ALERT_SPOOF = 1 << 1
ALERT_FAR_PULL = 1 << 2
ALERT_SEAL_PULL = 1 << 3


class BatchInputs(ctypes.Structure):
    _fields_ = [
        ("n", ctypes.c_size_t),
        ("big_qty", ctypes.c_int64),
        ("limit_up_tick", ctypes.c_int32),
        ("limit_down_tick", ctypes.c_int32),
        ("r_ts", ctypes.POINTER(ctypes.c_int64)),
        ("r_seq", ctypes.POINTER(ctypes.c_int64)),
        ("r_kind", ctypes.POINTER(ctypes.c_uint8)),
        ("r_pid", ctypes.POINTER(ctypes.c_int64)),
        ("r_sid", ctypes.POINTER(ctypes.c_int64)),
        ("r_side", ctypes.POINTER(ctypes.c_int8)),
        ("r_tick", ctypes.POINTER(ctypes.c_int32)),
        ("r_qty", ctypes.POINTER(ctypes.c_int64)),
        ("r_ot", ctypes.POINTER(ctypes.c_uint8)),
    ]


class BatchEventOutputs(ctypes.Structure):
    _fields_ = [
        ("kind", ctypes.POINTER(ctypes.c_uint8)),
        ("side", ctypes.POINTER(ctypes.c_int8)),
        ("aggressor", ctypes.POINTER(ctypes.c_int8)),
        ("tick", ctypes.POINTER(ctypes.c_int32)),
        ("qty", ctypes.POINTER(ctypes.c_int64)),
        ("buy_id", ctypes.POINTER(ctypes.c_int64)),
        ("sell_id", ctypes.POINTER(ctypes.c_int64)),
        ("order_id", ctypes.POINTER(ctypes.c_int64)),
        ("order_left", ctypes.POINTER(ctypes.c_int64)),
        ("level_qty", ctypes.POINTER(ctypes.c_int64)),
        ("opp_tick", ctypes.POINTER(ctypes.c_int32)),
        ("opp_level_qty", ctypes.POINTER(ctypes.c_int64)),
        ("phase", ctypes.POINTER(ctypes.c_uint8)),
        ("is_far_cancel", ctypes.POINTER(ctypes.c_uint8)),
        ("traded_cum", ctypes.POINTER(ctypes.c_int64)),
        ("cvd_cum", ctypes.POINTER(ctypes.c_int64)),
        ("vwap_pv_cum", ctypes.POINTER(ctypes.c_double)),
        ("mid_tick", ctypes.POINTER(ctypes.c_double)),
        ("best_bid_tick", ctypes.POINTER(ctypes.c_int32)),
        ("best_ask_tick", ctypes.POINTER(ctypes.c_int32)),
        ("twap_area", ctypes.POINTER(ctypes.c_double)),
        ("twap_covered", ctypes.POINTER(ctypes.c_double)),
    ]


class Prim1sOutputs(ctypes.Structure):
    _fields_ = [
        ("has_trade", ctypes.POINTER(ctypes.c_uint8)),
        ("m4_open", ctypes.POINTER(ctypes.c_double)),
        ("m4_high", ctypes.POINTER(ctypes.c_double)),
        ("m4_low", ctypes.POINTER(ctypes.c_double)),
        ("m4_close", ctypes.POINTER(ctypes.c_double)),
        ("mid", ctypes.POINTER(ctypes.c_double)),
        ("micro_price", ctypes.POINTER(ctypes.c_double)),
        ("spread", ctypes.POINTER(ctypes.c_double)),
        ("vwap", ctypes.POINTER(ctypes.c_double)),
        ("twap", ctypes.POINTER(ctypes.c_double)),
        ("bid1_px", ctypes.POINTER(ctypes.c_double)),
        ("ask1_px", ctypes.POINTER(ctypes.c_double)),
        ("bid1_qty", ctypes.POINTER(ctypes.c_double)),
        ("ask1_qty", ctypes.POINTER(ctypes.c_double)),
        ("bid5_qty", ctypes.POINTER(ctypes.c_double)),
        ("ask5_qty", ctypes.POINTER(ctypes.c_double)),
        ("bid10_qty", ctypes.POINTER(ctypes.c_double)),
        ("ask10_qty", ctypes.POINTER(ctypes.c_double)),
        ("buy_vol", ctypes.POINTER(ctypes.c_double)),
        ("sell_vol", ctypes.POINTER(ctypes.c_double)),
        ("auction_vol", ctypes.POINTER(ctypes.c_double)),
        ("total_vol", ctypes.POINTER(ctypes.c_double)),
        ("cvd", ctypes.POINTER(ctypes.c_double)),
        ("add_bid_vol", ctypes.POINTER(ctypes.c_double)),
        ("add_ask_vol", ctypes.POINTER(ctypes.c_double)),
        ("cancel_bid_vol", ctypes.POINTER(ctypes.c_double)),
        ("cancel_ask_vol", ctypes.POINTER(ctypes.c_double)),
        ("cancel_vol", ctypes.POINTER(ctypes.c_double)),
        ("ofi_1", ctypes.POINTER(ctypes.c_double)),
        ("ofi_5", ctypes.POINTER(ctypes.c_double)),
        ("depth_imb_1", ctypes.POINTER(ctypes.c_double)),
        ("depth_imb_5", ctypes.POINTER(ctypes.c_double)),
        ("depth_imb_10", ctypes.POINTER(ctypes.c_double)),
        ("absorb_ratio", ctypes.POINTER(ctypes.c_double)),
        ("far_cancel_ask", ctypes.POINTER(ctypes.c_double)),
        ("far_cancel_bid", ctypes.POINTER(ctypes.c_double)),
        ("seal_cancel_bid", ctypes.POINTER(ctypes.c_double)),
        ("seal_cancel_ask", ctypes.POINTER(ctypes.c_double)),
        ("event_count", ctypes.POINTER(ctypes.c_int32)),
        ("event_end_idx", ctypes.POINTER(ctypes.c_int32)),
    ]


class Prim100msOutputs(ctypes.Structure):
    _fields_ = [
        ("mid", ctypes.POINTER(ctypes.c_double)),
        ("micro_price", ctypes.POINTER(ctypes.c_double)),
        ("spread", ctypes.POINTER(ctypes.c_double)),
        ("bid1_px", ctypes.POINTER(ctypes.c_double)),
        ("ask1_px", ctypes.POINTER(ctypes.c_double)),
        ("bid1_qty", ctypes.POINTER(ctypes.c_double)),
        ("ask1_qty", ctypes.POINTER(ctypes.c_double)),
        ("bid5_qty", ctypes.POINTER(ctypes.c_double)),
        ("ask5_qty", ctypes.POINTER(ctypes.c_double)),
        ("buy_vol", ctypes.POINTER(ctypes.c_double)),
        ("sell_vol", ctypes.POINTER(ctypes.c_double)),
        ("total_vol", ctypes.POINTER(ctypes.c_double)),
        ("cvd", ctypes.POINTER(ctypes.c_double)),
        ("cancel_bid_vol", ctypes.POINTER(ctypes.c_double)),
        ("cancel_ask_vol", ctypes.POINTER(ctypes.c_double)),
        ("cancel_vol", ctypes.POINTER(ctypes.c_double)),
        ("ofi_1", ctypes.POINTER(ctypes.c_double)),
        ("depth_imb_5", ctypes.POINTER(ctypes.c_double)),
        ("far_cancel_ask", ctypes.POINTER(ctypes.c_double)),
        ("far_cancel_bid", ctypes.POINTER(ctypes.c_double)),
        ("seal_cancel_bid", ctypes.POINTER(ctypes.c_double)),
        ("seal_cancel_ask", ctypes.POINTER(ctypes.c_double)),
        ("event_end_idx", ctypes.POINTER(ctypes.c_int32)),
    ]


class BatchMetaOut(ctypes.Structure):
    _fields_ = [
        ("open_auction_events", ctypes.c_int64),
        ("continuous_events", ctypes.c_int64),
        ("close_auction_events", ctypes.c_int64),
        ("inferred_aggressor_fills", ctypes.c_int64),
        ("missing_aggressor_orders", ctypes.c_int64),
        ("unmatched_passive_fills", ctypes.c_int64),
        ("unmatched_cancels", ctypes.c_int64),
        ("over_reduced_events", ctypes.c_int64),
        ("open_tick", ctypes.c_int32),
        ("close_tick", ctypes.c_int32),
        ("high_tick", ctypes.c_int32),
        ("low_tick", ctypes.c_int32),
        ("total_vol", ctypes.c_int64),
        ("buy_vol", ctypes.c_int64),
        ("sell_vol", ctypes.c_int64),
        ("cvd", ctypes.c_int64),
        ("fills", ctypes.c_int64),
        ("max_peak_qty", ctypes.c_int64),
        ("l2_offsets_len", ctypes.c_size_t),
        ("l2_data_len", ctypes.c_size_t),
        ("l3_offsets_len", ctypes.c_size_t),
        ("l3_data_len", ctypes.c_size_t),
        ("pyr_offsets_len", ctypes.c_size_t),
        ("pyr_data_len", ctypes.c_size_t),
        ("big_adds_len", ctypes.c_size_t),
        ("big_cancels_len", ctypes.c_size_t),
        ("big_fills_len", ctypes.c_size_t),
        ("far_cancels_len", ctypes.c_size_t),
    ]


class LiveSnapshotOut(ctypes.Structure):
    _fields_ = [
        ("ts_us", ctypes.c_int64),
        ("open_tick", ctypes.c_int32),
        ("close_tick", ctypes.c_int32),
        ("best_bid_tick", ctypes.c_int32),
        ("best_ask_tick", ctypes.c_int32),
        ("spread_ticks", ctypes.c_int32),
        ("total_vol", ctypes.c_int64),
        ("cvd", ctypes.c_int64),
        ("events", ctypes.c_int32),
        ("far_ask_5s", ctypes.c_int64),
        ("far_bid_5s", ctypes.c_int64),
        ("bid_ticks", ctypes.c_int32 * 5),
        ("bid_qtys", ctypes.c_int64 * 5),
        ("bid_orders", ctypes.c_uint32 * 5),
        ("ask_ticks", ctypes.c_int32 * 5),
        ("ask_qtys", ctypes.c_int64 * 5),
        ("ask_orders", ctypes.c_uint32 * 5),
    ]


def _find_library() -> Path | None:
    ext = ".dylib" if sys.platform == "darwin" else (".dll" if sys.platform == "win32" else ".so")
    prefix = "" if sys.platform == "win32" else "lib"
    base = Path(__file__).resolve().parents[2] / "rust_core" / "target" / "release"
    cand = base / f"{prefix}tickatlas_core{ext}"
    return cand if cand.exists() else None


_LIB: ctypes.CDLL | None = None
_TRIED = False


def get_rust_lib() -> ctypes.CDLL | None:
    global _LIB, _TRIED
    if _TRIED:
        return _LIB
    _TRIED = True
    path = _find_library()
    if not path:
        return None
    lib = ctypes.CDLL(str(path))
    lib.ta_replay_batch.argtypes = [
        ctypes.POINTER(BatchInputs),
        ctypes.POINTER(BatchEventOutputs),
        ctypes.POINTER(Prim1sOutputs),
        ctypes.POINTER(Prim100msOutputs),
    ]
    lib.ta_replay_batch.restype = ctypes.c_void_p
    lib.ta_batch_meta.argtypes = [ctypes.c_void_p, ctypes.POINTER(BatchMetaOut)]
    lib.ta_batch_meta.restype = None
    lib.ta_batch_copy_arrays.argtypes = [
        ctypes.c_void_p,
        ctypes.POINTER(ctypes.c_int32),
        ctypes.POINTER(ctypes.c_int64),
        ctypes.POINTER(ctypes.c_int32),
        ctypes.POINTER(ctypes.c_int64),
        ctypes.POINTER(ctypes.c_int8),
        ctypes.POINTER(ctypes.c_int32),
        ctypes.POINTER(ctypes.c_int64),
        ctypes.POINTER(ctypes.c_int32),
        ctypes.POINTER(ctypes.c_int32),
        ctypes.POINTER(ctypes.c_int8),
        ctypes.POINTER(ctypes.c_int32),
        ctypes.POINTER(ctypes.c_double),
        ctypes.POINTER(ctypes.c_int32),
        ctypes.POINTER(ctypes.c_int64),
        ctypes.POINTER(ctypes.c_int64),
        ctypes.POINTER(ctypes.c_int64),
        ctypes.POINTER(ctypes.c_int64),
        ctypes.POINTER(ctypes.c_int64),
        ctypes.POINTER(ctypes.c_int64),
        ctypes.POINTER(ctypes.c_int32),
        ctypes.POINTER(ctypes.c_int32),
        ctypes.POINTER(ctypes.c_int32),
        ctypes.POINTER(ctypes.c_int32),
    ]
    lib.ta_batch_copy_arrays.restype = None
    lib.ta_batch_free.argtypes = [ctypes.c_void_p]
    lib.ta_batch_free.restype = None

    lib.ta_live_new.argtypes = [ctypes.c_int32, ctypes.c_int32]
    lib.ta_live_new.restype = ctypes.c_void_p
    lib.ta_live_free.argtypes = [ctypes.c_void_p]
    lib.ta_live_free.restype = None
    lib.ta_live_apply.argtypes = [
        ctypes.c_void_p,
        ctypes.c_int64,
        ctypes.c_uint8,
        ctypes.c_int64,
        ctypes.c_int64,
        ctypes.c_int8,
        ctypes.c_int32,
        ctypes.c_int64,
        ctypes.c_uint8,
    ]
    lib.ta_live_apply.restype = ctypes.c_uint32
    lib.ta_live_snapshot.argtypes = [ctypes.c_void_p, ctypes.POINTER(LiveSnapshotOut)]
    lib.ta_live_snapshot.restype = None

    _LIB = lib
    return _LIB


def is_rust_available() -> bool:
    return get_rust_lib() is not None


def _ptr(arr: np.ndarray, ctype: Any) -> Any:
    return arr.ctypes.data_as(ctypes.POINTER(ctype))


def replay_batch_rust(
    ts_us: np.ndarray,
    seq: np.ndarray,
    raw_kind: np.ndarray,
    primary_id: np.ndarray,
    secondary_id: np.ndarray,
    side: np.ndarray,
    tick: np.ndarray,
    qty: np.ndarray,
    ord_type: np.ndarray,
    big_qty: int,
    limit_up_tick: int = 0,
    limit_down_tick: int = 0,
) -> dict[str, Any]:
    """Run native Rust single-pass L2/L3 replay directly into contiguous NumPy arrays."""
    lib = get_rust_lib()
    if lib is None:
        raise RuntimeError("Rust core library not compiled")

    n = len(ts_us)
    ns = DAY_BUFFER_END_S
    n100 = N_100MS_BARS

    # Ensure C-contiguous typed inputs
    r_ts = np.ascontiguousarray(ts_us, dtype=np.int64)
    r_seq = np.ascontiguousarray(seq, dtype=np.int64)
    r_kind = np.ascontiguousarray(raw_kind, dtype=np.uint8)
    r_pid = np.ascontiguousarray(primary_id, dtype=np.int64)
    r_sid = np.ascontiguousarray(secondary_id, dtype=np.int64)
    r_side = np.ascontiguousarray(side, dtype=np.int8)
    r_tick = np.ascontiguousarray(tick, dtype=np.int32)
    r_qty = np.ascontiguousarray(qty, dtype=np.int64)
    r_ot = np.ascontiguousarray(ord_type, dtype=np.uint8)

    inp = BatchInputs(
        n=n,
        big_qty=big_qty,
        limit_up_tick=limit_up_tick,
        limit_down_tick=limit_down_tick,
        r_ts=_ptr(r_ts, ctypes.c_int64),
        r_seq=_ptr(r_seq, ctypes.c_int64),
        r_kind=_ptr(r_kind, ctypes.c_uint8),
        r_pid=_ptr(r_pid, ctypes.c_int64),
        r_sid=_ptr(r_sid, ctypes.c_int64),
        r_side=_ptr(r_side, ctypes.c_int8),
        r_tick=_ptr(r_tick, ctypes.c_int32),
        r_qty=_ptr(r_qty, ctypes.c_int64),
        r_ot=_ptr(r_ot, ctypes.c_uint8),
    )

    ev_bufs = {
        "kind": np.empty(n, dtype=np.uint8),
        "side": np.empty(n, dtype=np.int8),
        "aggressor": np.empty(n, dtype=np.int8),
        "tick": np.empty(n, dtype=np.int32),
        "qty": np.empty(n, dtype=np.int64),
        "buy_id": np.empty(n, dtype=np.int64),
        "sell_id": np.empty(n, dtype=np.int64),
        "order_id": np.empty(n, dtype=np.int64),
        "order_left": np.empty(n, dtype=np.int64),
        "level_qty": np.full(n, -1, dtype=np.int64),
        "opp_tick": np.zeros(n, dtype=np.int32),
        "opp_level_qty": np.full(n, -1, dtype=np.int64),
        "phase": np.empty(n, dtype=np.uint8),
        "is_far_cancel": np.zeros(n, dtype=np.uint8),
        "traded_cum": np.zeros(n + 1, dtype=np.int64),
        "cvd_cum": np.zeros(n + 1, dtype=np.int64),
        "vwap_pv_cum": np.zeros(n + 1, dtype=np.float64),
        "mid_tick": np.zeros(n, dtype=np.float64),
        "best_bid_tick": np.zeros(n, dtype=np.int32),
        "best_ask_tick": np.zeros(n, dtype=np.int32),
        "twap_area": np.zeros(n, dtype=np.float64),
        "twap_covered": np.zeros(n, dtype=np.float64),
    }
    ev_out = BatchEventOutputs(
        kind=_ptr(ev_bufs["kind"], ctypes.c_uint8),
        side=_ptr(ev_bufs["side"], ctypes.c_int8),
        aggressor=_ptr(ev_bufs["aggressor"], ctypes.c_int8),
        tick=_ptr(ev_bufs["tick"], ctypes.c_int32),
        qty=_ptr(ev_bufs["qty"], ctypes.c_int64),
        buy_id=_ptr(ev_bufs["buy_id"], ctypes.c_int64),
        sell_id=_ptr(ev_bufs["sell_id"], ctypes.c_int64),
        order_id=_ptr(ev_bufs["order_id"], ctypes.c_int64),
        order_left=_ptr(ev_bufs["order_left"], ctypes.c_int64),
        level_qty=_ptr(ev_bufs["level_qty"], ctypes.c_int64),
        opp_tick=_ptr(ev_bufs["opp_tick"], ctypes.c_int32),
        opp_level_qty=_ptr(ev_bufs["opp_level_qty"], ctypes.c_int64),
        phase=_ptr(ev_bufs["phase"], ctypes.c_uint8),
        is_far_cancel=_ptr(ev_bufs["is_far_cancel"], ctypes.c_uint8),
        traded_cum=_ptr(ev_bufs["traded_cum"], ctypes.c_int64),
        cvd_cum=_ptr(ev_bufs["cvd_cum"], ctypes.c_int64),
        vwap_pv_cum=_ptr(ev_bufs["vwap_pv_cum"], ctypes.c_double),
        mid_tick=_ptr(ev_bufs["mid_tick"], ctypes.c_double),
        best_bid_tick=_ptr(ev_bufs["best_bid_tick"], ctypes.c_int32),
        best_ask_tick=_ptr(ev_bufs["best_ask_tick"], ctypes.c_int32),
        twap_area=_ptr(ev_bufs["twap_area"], ctypes.c_double),
        twap_covered=_ptr(ev_bufs["twap_covered"], ctypes.c_double),
    )

    p1_keys_f64 = [
        "m4_open", "m4_high", "m4_low", "m4_close", "mid", "micro_price", "spread", "vwap", "twap",
        "bid1_px", "ask1_px", "bid1_qty", "ask1_qty", "bid5_qty", "ask5_qty", "bid10_qty", "ask10_qty",
        "buy_vol", "sell_vol", "auction_vol", "total_vol", "cvd",
        "add_bid_vol", "add_ask_vol", "cancel_bid_vol", "cancel_ask_vol", "cancel_vol",
        "ofi_1", "ofi_5", "depth_imb_1", "depth_imb_5", "depth_imb_10",
        "absorb_ratio", "far_cancel_ask", "far_cancel_bid", "seal_cancel_bid", "seal_cancel_ask",
    ]
    p1_bufs: dict[str, np.ndarray] = {"has_trade": np.zeros(ns, dtype=np.uint8)}
    for k in p1_keys_f64:
        p1_bufs[k] = np.zeros(ns, dtype=np.float64)
    p1_bufs["event_count"] = np.zeros(ns, dtype=np.int32)
    p1_bufs["event_end_idx"] = np.zeros(ns, dtype=np.int32)
    p1_out = Prim1sOutputs(
        has_trade=_ptr(p1_bufs["has_trade"], ctypes.c_uint8),
        **{k: _ptr(p1_bufs[k], ctypes.c_double) for k in p1_keys_f64},
        event_count=_ptr(p1_bufs["event_count"], ctypes.c_int32),
        event_end_idx=_ptr(p1_bufs["event_end_idx"], ctypes.c_int32),
    )

    p100_keys_f64 = [
        "mid", "micro_price", "spread", "bid1_px", "ask1_px", "bid1_qty", "ask1_qty", "bid5_qty", "ask5_qty",
        "buy_vol", "sell_vol", "total_vol", "cvd", "cancel_bid_vol", "cancel_ask_vol", "cancel_vol",
        "ofi_1", "depth_imb_5", "far_cancel_ask", "far_cancel_bid", "seal_cancel_bid", "seal_cancel_ask",
    ]
    p100_bufs: dict[str, np.ndarray] = {k: np.zeros(n100, dtype=np.float64) for k in p100_keys_f64}
    p100_bufs["event_end_idx"] = np.zeros(n100, dtype=np.int32)
    p100_out = Prim100msOutputs(
        **{k: _ptr(p100_bufs[k], ctypes.c_double) for k in p100_keys_f64},
        event_end_idx=_ptr(p100_bufs["event_end_idx"], ctypes.c_int32),
    )

    handle = lib.ta_replay_batch(ctypes.byref(inp), ctypes.byref(ev_out), ctypes.byref(p1_out), ctypes.byref(p100_out))
    try:
        meta = BatchMetaOut()
        lib.ta_batch_meta(handle, ctypes.byref(meta))

        dyn = {
            "l2_offsets": np.empty(meta.l2_offsets_len, dtype=np.int32),
            "l2_data": np.empty(max(1, meta.l2_data_len), dtype=np.int64),
            "l3_offsets": np.empty(meta.l3_offsets_len, dtype=np.int32),
            "l3_oids": np.empty(max(1, meta.l3_data_len), dtype=np.int64),
            "l3_sides": np.empty(max(1, meta.l3_data_len), dtype=np.int8),
            "l3_ticks": np.empty(max(1, meta.l3_data_len), dtype=np.int32),
            "l3_qtys": np.empty(max(1, meta.l3_data_len), dtype=np.int64),
            "l3_seqs": np.empty(max(1, meta.l3_data_len), dtype=np.int32),
            "pyr_offsets": np.empty(meta.pyr_offsets_len, dtype=np.int32),
            "pyr_side": np.empty(max(1, meta.pyr_data_len), dtype=np.int8),
            "pyr_tick": np.empty(max(1, meta.pyr_data_len), dtype=np.int32),
            "pyr_area": np.empty(max(1, meta.pyr_data_len), dtype=np.float64),
            "pyr_dur": np.empty(max(1, meta.pyr_data_len), dtype=np.int32),
            "pyr_peak_q": np.empty(max(1, meta.pyr_data_len), dtype=np.int64),
            "pyr_peak_t": np.empty(max(1, meta.pyr_data_len), dtype=np.int64),
            "pyr_last_q": np.empty(max(1, meta.pyr_data_len), dtype=np.int64),
            "pyr_add_q": np.empty(max(1, meta.pyr_data_len), dtype=np.int64),
            "pyr_fill_q": np.empty(max(1, meta.pyr_data_len), dtype=np.int64),
            "pyr_cancel_q": np.empty(max(1, meta.pyr_data_len), dtype=np.int64),
            "big_adds": np.empty(max(1, meta.big_adds_len), dtype=np.int32),
            "big_cancels": np.empty(max(1, meta.big_cancels_len), dtype=np.int32),
            "big_fills": np.empty(max(1, meta.big_fills_len), dtype=np.int32),
            "far_cancels": np.empty(max(1, meta.far_cancels_len), dtype=np.int32),
        }
        lib.ta_batch_copy_arrays(
            handle,
            _ptr(dyn["l2_offsets"], ctypes.c_int32),
            _ptr(dyn["l2_data"], ctypes.c_int64),
            _ptr(dyn["l3_offsets"], ctypes.c_int32),
            _ptr(dyn["l3_oids"], ctypes.c_int64),
            _ptr(dyn["l3_sides"], ctypes.c_int8),
            _ptr(dyn["l3_ticks"], ctypes.c_int32),
            _ptr(dyn["l3_qtys"], ctypes.c_int64),
            _ptr(dyn["l3_seqs"], ctypes.c_int32),
            _ptr(dyn["pyr_offsets"], ctypes.c_int32),
            _ptr(dyn["pyr_side"], ctypes.c_int8),
            _ptr(dyn["pyr_tick"], ctypes.c_int32),
            _ptr(dyn["pyr_area"], ctypes.c_double),
            _ptr(dyn["pyr_dur"], ctypes.c_int32),
            _ptr(dyn["pyr_peak_q"], ctypes.c_int64),
            _ptr(dyn["pyr_peak_t"], ctypes.c_int64),
            _ptr(dyn["pyr_last_q"], ctypes.c_int64),
            _ptr(dyn["pyr_add_q"], ctypes.c_int64),
            _ptr(dyn["pyr_fill_q"], ctypes.c_int64),
            _ptr(dyn["pyr_cancel_q"], ctypes.c_int64),
            _ptr(dyn["big_adds"], ctypes.c_int32),
            _ptr(dyn["big_cancels"], ctypes.c_int32),
            _ptr(dyn["big_fills"], ctypes.c_int32),
            _ptr(dyn["far_cancels"], ctypes.c_int32),
        )
        # Trim 0-len sentinel slices
        dyn["l2_data"] = dyn["l2_data"][: meta.l2_data_len]
        for k in ("l3_oids", "l3_sides", "l3_ticks", "l3_qtys", "l3_seqs"):
            dyn[k] = dyn[k][: meta.l3_data_len]
        for k in (
            "pyr_side", "pyr_tick", "pyr_area", "pyr_dur", "pyr_peak_q",
            "pyr_peak_t", "pyr_last_q", "pyr_add_q", "pyr_fill_q", "pyr_cancel_q",
        ):
            dyn[k] = dyn[k][: meta.pyr_data_len]
        dyn["big_adds"] = dyn["big_adds"][: meta.big_adds_len]
        dyn["big_cancels"] = dyn["big_cancels"][: meta.big_cancels_len]
        dyn["big_fills"] = dyn["big_fills"][: meta.big_fills_len]
        dyn["far_cancels"] = dyn["far_cancels"][: meta.far_cancels_len]
    finally:
        lib.ta_batch_free(handle)

    return {
        "events": ev_bufs,
        "prim1s": p1_bufs,
        "prim100ms": p100_bufs,
        "dyn": dyn,
        "meta": meta,
    }


class RustLiveOrderBook:
    """Same-engine real-time Rust L3OrderBook handle for v0.6 live monitor & alert bus."""

    def __init__(self, limit_up_tick: int = 0, limit_down_tick: int = 0):
        lib = get_rust_lib()
        if lib is None:
            raise RuntimeError("Rust core library not compiled")
        self._lib = lib
        self._ptr = lib.ta_live_new(limit_up_tick, limit_down_tick)

    def apply(
        self,
        ts_us: int,
        raw_kind: int,
        pid: int,
        sid: int,
        side: int,
        tick: int,
        qty: int,
        ord_type: int = 0,
    ) -> int:
        return int(self._lib.ta_live_apply(self._ptr, ts_us, raw_kind, pid, sid, side, tick, qty, ord_type))

    def snapshot(self) -> dict[str, Any]:
        out = LiveSnapshotOut()
        self._lib.ta_live_snapshot(self._ptr, ctypes.byref(out))
        return {
            "tsUs": int(out.ts_us),
            "open": out.open_tick / 100.0,
            "close": out.close_tick / 100.0,
            "bestBid": out.best_bid_tick / 100.0,
            "bestAsk": out.best_ask_tick / 100.0,
            "spread": out.spread_ticks / 100.0,
            "totalVol": int(out.total_vol),
            "cvd": int(out.cvd),
            "events": int(out.events),
            "farAsk5s": int(out.far_ask_5s),
            "farBid5s": int(out.far_bid_5s),
            "bids": [
                {"price": out.bid_ticks[i] / 100.0, "qty": int(out.bid_qtys[i]), "orders": int(out.bid_orders[i])}
                for i in range(5)
                if out.bid_ticks[i] > 0
            ],
            "asks": [
                {"price": out.ask_ticks[i] / 100.0, "qty": int(out.ask_qtys[i]), "orders": int(out.ask_orders[i])}
                for i in range(5)
                if out.ask_ticks[i] > 0
            ],
        }

    def close(self) -> None:
        if getattr(self, "_ptr", None):
            self._lib.ta_live_free(self._ptr)
            self._ptr = None

    def __del__(self) -> None:
        self.close()
