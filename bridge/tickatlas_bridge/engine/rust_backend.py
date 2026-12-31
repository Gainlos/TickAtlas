"""Zero-copy ctypes bridge to native Rust L3 order book core (libtickatlas_core)."""

from __future__ import annotations

import base64
import ctypes
from pathlib import Path
import sys
import threading
from typing import Any

import numpy as np

from .clock import DAY_BUFFER_END_S, SECOND, format_session_us, get_calendar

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
        ("limit_pct_bps", ctypes.c_int32),
        ("price_cage_bps", ctypes.c_int32),
        ("cage_mode", ctypes.c_uint8),
        ("cage_min_ticks", ctypes.c_int32),
        ("price_scale", ctypes.c_int32),
        ("day_buffer_end_s", ctypes.c_size_t),
        ("continuous_start_us", ctypes.c_int64),
        ("close_auction_start_us", ctypes.c_int64),
        ("lunch_fold_us", ctypes.c_int64),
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
        ("best_bid_qty", ctypes.POINTER(ctypes.c_int64)),
        ("best_ask_qty", ctypes.POINTER(ctypes.c_int64)),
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
        ("weighted_mid", ctypes.POINTER(ctypes.c_double)),
        ("spread", ctypes.POINTER(ctypes.c_double)),
        ("vwap", ctypes.POINTER(ctypes.c_double)),
        ("bar_vwap", ctypes.POINTER(ctypes.c_double)),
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
        ("big_buy_vol", ctypes.POINTER(ctypes.c_double)),
        ("big_sell_vol", ctypes.POINTER(ctypes.c_double)),
        ("cvd", ctypes.POINTER(ctypes.c_double)),
        ("add_bid_vol", ctypes.POINTER(ctypes.c_double)),
        ("add_ask_vol", ctypes.POINTER(ctypes.c_double)),
        ("cancel_bid_vol", ctypes.POINTER(ctypes.c_double)),
        ("cancel_ask_vol", ctypes.POINTER(ctypes.c_double)),
        ("cancel_vol", ctypes.POINTER(ctypes.c_double)),
        ("cancel_to_add_ratio", ctypes.POINTER(ctypes.c_double)),
        ("ofi_1", ctypes.POINTER(ctypes.c_double)),
        ("ofi_5", ctypes.POINTER(ctypes.c_double)),
        ("depth_imb_1", ctypes.POINTER(ctypes.c_double)),
        ("depth_imb_5", ctypes.POINTER(ctypes.c_double)),
        ("depth_imb_10", ctypes.POINTER(ctypes.c_double)),
        ("book_slope", ctypes.POINTER(ctypes.c_double)),
        ("absorb_ratio", ctypes.POINTER(ctypes.c_double)),
        ("realized_vol", ctypes.POINTER(ctypes.c_double)),
        ("trade_count", ctypes.POINTER(ctypes.c_double)),
        ("buy_trade_count", ctypes.POINTER(ctypes.c_double)),
        ("sell_trade_count", ctypes.POINTER(ctypes.c_double)),
        ("add_count", ctypes.POINTER(ctypes.c_double)),
        ("cancel_count", ctypes.POINTER(ctypes.c_double)),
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
        ("weighted_mid", ctypes.POINTER(ctypes.c_double)),
        ("spread", ctypes.POINTER(ctypes.c_double)),
        ("vwap", ctypes.POINTER(ctypes.c_double)),
        ("bar_vwap", ctypes.POINTER(ctypes.c_double)),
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
        ("total_vol", ctypes.POINTER(ctypes.c_double)),
        ("big_buy_vol", ctypes.POINTER(ctypes.c_double)),
        ("big_sell_vol", ctypes.POINTER(ctypes.c_double)),
        ("cvd", ctypes.POINTER(ctypes.c_double)),
        ("add_bid_vol", ctypes.POINTER(ctypes.c_double)),
        ("add_ask_vol", ctypes.POINTER(ctypes.c_double)),
        ("cancel_bid_vol", ctypes.POINTER(ctypes.c_double)),
        ("cancel_ask_vol", ctypes.POINTER(ctypes.c_double)),
        ("cancel_vol", ctypes.POINTER(ctypes.c_double)),
        ("cancel_to_add_ratio", ctypes.POINTER(ctypes.c_double)),
        ("ofi_1", ctypes.POINTER(ctypes.c_double)),
        ("ofi_5", ctypes.POINTER(ctypes.c_double)),
        ("depth_imb_1", ctypes.POINTER(ctypes.c_double)),
        ("depth_imb_5", ctypes.POINTER(ctypes.c_double)),
        ("depth_imb_10", ctypes.POINTER(ctypes.c_double)),
        ("book_slope", ctypes.POINTER(ctypes.c_double)),
        ("absorb_ratio", ctypes.POINTER(ctypes.c_double)),
        ("realized_vol", ctypes.POINTER(ctypes.c_double)),
        ("trade_count", ctypes.POINTER(ctypes.c_double)),
        ("buy_trade_count", ctypes.POINTER(ctypes.c_double)),
        ("sell_trade_count", ctypes.POINTER(ctypes.c_double)),
        ("add_count", ctypes.POINTER(ctypes.c_double)),
        ("cancel_count", ctypes.POINTER(ctypes.c_double)),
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
        ("cage_rel_len", ctypes.c_size_t),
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


class TapeQueryView(ctypes.Structure):
    _fields_ = [
        ("n", ctypes.c_size_t),
        ("price_scale", ctypes.c_int32),
        ("ts_us", ctypes.POINTER(ctypes.c_int64)),
        ("kind", ctypes.POINTER(ctypes.c_uint8)),
        ("side", ctypes.POINTER(ctypes.c_int8)),
        ("tick", ctypes.POINTER(ctypes.c_int32)),
        ("qty", ctypes.POINTER(ctypes.c_int64)),
        ("order_id", ctypes.POINTER(ctypes.c_int64)),
        ("buy_id", ctypes.POINTER(ctypes.c_int64)),
        ("sell_id", ctypes.POINTER(ctypes.c_int64)),
        ("best_bid_tick", ctypes.POINTER(ctypes.c_int32)),
        ("best_ask_tick", ctypes.POINTER(ctypes.c_int32)),
        ("mid_tick", ctypes.POINTER(ctypes.c_double)),
        ("l3_offsets_len", ctypes.c_size_t),
        ("l3_offsets", ctypes.POINTER(ctypes.c_int32)),
        ("l3_oids", ctypes.POINTER(ctypes.c_int64)),
        ("l3_sides", ctypes.POINTER(ctypes.c_int8)),
        ("l3_ticks", ctypes.POINTER(ctypes.c_int32)),
        ("l3_qtys", ctypes.POINTER(ctypes.c_int64)),
        ("l3_seqs", ctypes.POINTER(ctypes.c_int32)),
        ("cage_rel_len", ctypes.c_size_t),
        ("cage_rel_ev_idx", ctypes.POINTER(ctypes.c_int32)),
        ("cage_rel_oid", ctypes.POINTER(ctypes.c_int64)),
        ("cage_rel_side", ctypes.POINTER(ctypes.c_int8)),
        ("cage_rel_tick", ctypes.POINTER(ctypes.c_int32)),
        ("cage_rel_qty", ctypes.POINTER(ctypes.c_int64)),
        ("cage_rel_enter_seq", ctypes.POINTER(ctypes.c_int32)),
    ]


class BookLevelOut(ctypes.Structure):
    _fields_ = [
        ("side", ctypes.c_int8),
        ("level", ctypes.c_uint32),
        ("tick", ctypes.c_int32),
        ("qty", ctypes.c_int64),
        ("prev_qty", ctypes.c_int64),
        ("delta", ctypes.c_int64),
        ("order_count", ctypes.c_uint32),
        ("brick_offset", ctypes.c_uint32),
        ("brick_count", ctypes.c_uint32),
    ]


class BookBrickOut(ctypes.Structure):
    _fields_ = [
        ("order_id", ctypes.c_int64),
        ("qty", ctypes.c_int64),
        ("rank", ctypes.c_uint32),
        ("enter_seq", ctypes.c_int32),
        ("order_count", ctypes.c_uint32),
        ("is_big", ctypes.c_uint8),
        ("is_aggregated", ctypes.c_uint8),
    ]


class PyramidQueryView(ctypes.Structure):
    _fields_ = [
        ("n_seconds", ctypes.c_size_t),
        ("data_len", ctypes.c_size_t),
        ("sec_offsets", ctypes.POINTER(ctypes.c_int32)),
        ("side", ctypes.POINTER(ctypes.c_int8)),
        ("tick", ctypes.POINTER(ctypes.c_int32)),
        ("tw_area", ctypes.POINTER(ctypes.c_double)),
        ("peak_qty", ctypes.POINTER(ctypes.c_int64)),
        ("last_qty", ctypes.POINTER(ctypes.c_int64)),
        ("add_qty", ctypes.POINTER(ctypes.c_int64)),
        ("fill_qty", ctypes.POINTER(ctypes.c_int64)),
        ("cancel_qty", ctypes.POINTER(ctypes.c_int64)),
    ]


class Rg8MetaOut(ctypes.Structure):
    _fields_ = [
        ("low_tick", ctypes.c_int32),
        ("high_tick", ctypes.c_int32),
        ("price_bin_ticks", ctypes.c_int32),
        ("width", ctypes.c_uint32),
        ("height", ctypes.c_uint32),
        ("byte_len", ctypes.c_size_t),
    ]


class MakerSimConfig(ctypes.Structure):
    _fields_ = [
        ("horizon_s", ctypes.c_int32),
        ("latency_ms", ctypes.c_int32),
        ("sim_qty", ctypes.c_int64),
        ("max_wait_ms", ctypes.c_int64),
        ("cancel_latency_ms", ctypes.c_int64),
        ("chase_on_timeout", ctypes.c_uint8),
        ("exit_mode", ctypes.c_uint8),
        ("allow_anon_queue_decay", ctypes.c_uint8),
        ("exit_max_wait_ms", ctypes.c_int64),
        ("maker_fee_bps", ctypes.c_double),
        ("taker_fee_bps", ctypes.c_double),
        ("stamp_duty_bps", ctypes.c_double),
        ("lunch_fold_us", ctypes.c_int64),
    ]


class MakerSimOut(ctypes.Structure):
    _fields_ = [
        ("simulated_signals", ctypes.c_uint32),
        ("executed_signals", ctypes.c_uint32),
        ("filled_passive", ctypes.c_uint32),
        ("filled_cancel_race", ctypes.c_uint32),
        ("filled_partial_only", ctypes.c_uint32),
        ("filled_partial_chase", ctypes.c_uint32),
        ("filled_chase_only", ctypes.c_uint32),
        ("unfilled", ctypes.c_uint32),
        ("maker_exit_passive_count", ctypes.c_uint32),
        ("avg_wait_ms", ctypes.c_double),
        ("avg_queue_ahead", ctypes.c_double),
        ("avg_fill_ratio", ctypes.c_double),
        ("total_filled_weight", ctypes.c_double),
        ("total_hybrid_weight", ctypes.c_double),
        ("maker_mid_bps", ctypes.c_double),
        ("maker_gross_bps", ctypes.c_double),
        ("maker_after_fee_bps", ctypes.c_double),
        ("expected_maker_after_fee_bps", ctypes.c_double),
        ("hybrid_after_fee_bps", ctypes.c_double),
        ("adverse_sel_1s_bps", ctypes.c_double),
        ("adverse_sel_5s_bps", ctypes.c_double),
        ("round_trip_cost_bps", ctypes.c_double),
        ("taker_rt_cost_bps", ctypes.c_double),
        ("avg_exit_slip_bps", ctypes.c_double),
    ]


class EventBarView(ctypes.Structure):
    _fields_ = [
        ("n", ctypes.c_size_t),
        ("price_scale", ctypes.c_int32),
        ("big_fill_qty", ctypes.c_int64),
        ("limit_up_tick", ctypes.c_int32),
        ("limit_down_tick", ctypes.c_int32),
        ("kind", ctypes.POINTER(ctypes.c_uint8)),
        ("side", ctypes.POINTER(ctypes.c_int8)),
        ("aggressor", ctypes.POINTER(ctypes.c_int8)),
        ("tick", ctypes.POINTER(ctypes.c_int32)),
        ("qty", ctypes.POINTER(ctypes.c_int64)),
        ("level_qty", ctypes.POINTER(ctypes.c_int64)),
        ("opp_tick", ctypes.POINTER(ctypes.c_int32)),
        ("opp_level_qty", ctypes.POINTER(ctypes.c_int64)),
        ("is_far_cancel", ctypes.POINTER(ctypes.c_uint8)),
        ("mid_tick", ctypes.POINTER(ctypes.c_double)),
        ("cage_rel_len", ctypes.c_size_t),
        ("cage_rel_ev_idx", ctypes.POINTER(ctypes.c_int32)),
        ("cage_rel_side", ctypes.POINTER(ctypes.c_int8)),
        ("cage_rel_tick", ctypes.POINTER(ctypes.c_int32)),
        ("cage_rel_qty", ctypes.POINTER(ctypes.c_int64)),
    ]


class EventBarOutputs(ctypes.Structure):
    _fields_ = [
        ("bid1_px", ctypes.POINTER(ctypes.c_double)),
        ("ask1_px", ctypes.POINTER(ctypes.c_double)),
        ("bid1_qty", ctypes.POINTER(ctypes.c_double)),
        ("ask1_qty", ctypes.POINTER(ctypes.c_double)),
        ("bid5_qty", ctypes.POINTER(ctypes.c_double)),
        ("ask5_qty", ctypes.POINTER(ctypes.c_double)),
        ("bid10_qty", ctypes.POINTER(ctypes.c_double)),
        ("ask10_qty", ctypes.POINTER(ctypes.c_double)),
        ("mid", ctypes.POINTER(ctypes.c_double)),
        ("micro_price", ctypes.POINTER(ctypes.c_double)),
        ("weighted_mid", ctypes.POINTER(ctypes.c_double)),
        ("spread", ctypes.POINTER(ctypes.c_double)),
        ("bar_vwap", ctypes.POINTER(ctypes.c_double)),
        ("m4_high", ctypes.POINTER(ctypes.c_double)),
        ("m4_low", ctypes.POINTER(ctypes.c_double)),
        ("ofi_1", ctypes.POINTER(ctypes.c_double)),
        ("ofi_5", ctypes.POINTER(ctypes.c_double)),
        ("depth_imb_1", ctypes.POINTER(ctypes.c_double)),
        ("depth_imb_5", ctypes.POINTER(ctypes.c_double)),
        ("depth_imb_10", ctypes.POINTER(ctypes.c_double)),
        ("book_slope", ctypes.POINTER(ctypes.c_double)),
        ("buy_vol", ctypes.POINTER(ctypes.c_double)),
        ("sell_vol", ctypes.POINTER(ctypes.c_double)),
        ("big_buy_vol", ctypes.POINTER(ctypes.c_double)),
        ("big_sell_vol", ctypes.POINTER(ctypes.c_double)),
        ("add_bid_vol", ctypes.POINTER(ctypes.c_double)),
        ("add_ask_vol", ctypes.POINTER(ctypes.c_double)),
        ("cancel_bid_vol", ctypes.POINTER(ctypes.c_double)),
        ("cancel_ask_vol", ctypes.POINTER(ctypes.c_double)),
        ("cancel_to_add_ratio", ctypes.POINTER(ctypes.c_double)),
        ("absorb_ratio", ctypes.POINTER(ctypes.c_double)),
        ("far_cancel_ask", ctypes.POINTER(ctypes.c_double)),
        ("far_cancel_bid", ctypes.POINTER(ctypes.c_double)),
        ("seal_cancel_bid", ctypes.POINTER(ctypes.c_double)),
        ("seal_cancel_ask", ctypes.POINTER(ctypes.c_double)),
        ("realized_vol", ctypes.POINTER(ctypes.c_double)),
        ("trade_count", ctypes.POINTER(ctypes.c_double)),
        ("buy_trade_count", ctypes.POINTER(ctypes.c_double)),
        ("sell_trade_count", ctypes.POINTER(ctypes.c_double)),
        ("add_count", ctypes.POINTER(ctypes.c_double)),
        ("cancel_count", ctypes.POINTER(ctypes.c_double)),
    ]


def _find_library() -> Path | None:
    ext = ".dylib" if sys.platform == "darwin" else (".dll" if sys.platform == "win32" else ".so")
    prefix = "" if sys.platform == "win32" else "lib"
    base = Path(__file__).resolve().parents[2] / "rust_core" / "target" / "release"
    cand = base / f"{prefix}tickatlas_core{ext}"
    return cand if cand.exists() else None


_LIB: ctypes.CDLL | None = None
_TRIED = False
_LIB_LOCK = threading.Lock()


def _bind_rust_lib(path: Path) -> ctypes.CDLL:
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
        ctypes.POINTER(ctypes.c_int32),
        ctypes.POINTER(ctypes.c_int64),
        ctypes.POINTER(ctypes.c_int8),
        ctypes.POINTER(ctypes.c_int32),
        ctypes.POINTER(ctypes.c_int64),
        ctypes.POINTER(ctypes.c_int32),
    ]
    lib.ta_batch_copy_arrays.restype = None
    lib.ta_batch_free.argtypes = [ctypes.c_void_p]
    lib.ta_batch_free.restype = None

    lib.ta_live_new.argtypes = [ctypes.c_int32, ctypes.c_int32]
    lib.ta_live_new.restype = ctypes.c_void_p
    lib.ta_live_new_ex.argtypes = [
        ctypes.c_int32,
        ctypes.c_int32,
        ctypes.c_int32,
        ctypes.c_int32,
        ctypes.c_int32,
        ctypes.c_uint8,
        ctypes.c_int32,
    ]
    lib.ta_live_new_ex.restype = ctypes.c_void_p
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

    # v0.7 Native Query & Maker v2 FFI
    lib.ta_reconstruct_book_l3.argtypes = [
        ctypes.POINTER(TapeQueryView),
        ctypes.c_int32,
        ctypes.c_int32,
        ctypes.c_uint32,
        ctypes.c_uint32,
        ctypes.POINTER(BookLevelOut),
        ctypes.POINTER(BookBrickOut),
        ctypes.POINTER(ctypes.c_uint32),
        ctypes.POINTER(ctypes.c_uint32),
    ]
    lib.ta_reconstruct_book_l3.restype = None

    lib.ta_pyramid_frame_rg8.argtypes = [
        ctypes.POINTER(PyramidQueryView),
        ctypes.c_size_t,
        ctypes.POINTER(ctypes.c_int32),
        ctypes.POINTER(ctypes.c_int32),
        ctypes.POINTER(ctypes.c_int32),
        ctypes.POINTER(ctypes.c_int32),
        ctypes.c_uint8,
        ctypes.c_double,
        ctypes.c_int32,
        ctypes.POINTER(ctypes.c_int64),
        ctypes.POINTER(ctypes.c_int64),
        ctypes.POINTER(ctypes.c_int64),
    ]
    lib.ta_pyramid_frame_rg8.restype = ctypes.c_void_p
    lib.ta_rg8_meta.argtypes = [ctypes.c_void_p, ctypes.POINTER(Rg8MetaOut)]
    lib.ta_rg8_meta.restype = None
    lib.ta_rg8_copy.argtypes = [ctypes.c_void_p, ctypes.POINTER(ctypes.c_uint8)]
    lib.ta_rg8_copy.restype = None
    lib.ta_rg8_free.argtypes = [ctypes.c_void_p]
    lib.ta_rg8_free.restype = None

    lib.ta_simulate_maker_v2.argtypes = [
        ctypes.POINTER(TapeQueryView),
        ctypes.c_size_t,
        ctypes.POINTER(ctypes.c_int64),
        ctypes.POINTER(ctypes.c_int8),
        ctypes.POINTER(MakerSimConfig),
        ctypes.POINTER(MakerSimOut),
    ]
    lib.ta_simulate_maker_v2.restype = None

    lib.ta_normalize_lobster.argtypes = [
        ctypes.c_size_t,
        ctypes.POINTER(ctypes.c_int8),
        ctypes.POINTER(ctypes.c_int32),
        ctypes.POINTER(ctypes.c_int64),
        ctypes.c_size_t,
        ctypes.POINTER(ctypes.c_int64),
        ctypes.POINTER(ctypes.c_int32),
        ctypes.POINTER(ctypes.c_int64),
        ctypes.POINTER(ctypes.c_int64),
        ctypes.POINTER(ctypes.c_int32),
        ctypes.POINTER(ctypes.c_int8),
        ctypes.c_size_t,
    ]
    lib.ta_normalize_lobster.restype = ctypes.c_void_p
    lib.ta_lobster_norm_meta.argtypes = [
        ctypes.c_void_p,
        ctypes.POINTER(ctypes.c_size_t),
        ctypes.POINTER(ctypes.c_size_t),
        ctypes.POINTER(ctypes.c_size_t),
    ]
    lib.ta_lobster_norm_meta.restype = None
    lib.ta_lobster_norm_copy.argtypes = [
        ctypes.c_void_p,
        ctypes.POINTER(ctypes.c_int64),
        ctypes.POINTER(ctypes.c_uint8),
        ctypes.POINTER(ctypes.c_int64),
        ctypes.POINTER(ctypes.c_int64),
        ctypes.POINTER(ctypes.c_int8),
        ctypes.POINTER(ctypes.c_int32),
        ctypes.POINTER(ctypes.c_int64),
        ctypes.POINTER(ctypes.c_uint8),
    ]
    lib.ta_lobster_norm_copy.restype = None
    lib.ta_lobster_norm_free.argtypes = [ctypes.c_void_p]
    lib.ta_lobster_norm_free.restype = None

    lib.ta_normalize_binance_l2.argtypes = [
        ctypes.c_size_t,
        ctypes.POINTER(ctypes.c_int8),
        ctypes.POINTER(ctypes.c_int32),
        ctypes.POINTER(ctypes.c_int64),
        ctypes.c_size_t,
        ctypes.POINTER(ctypes.c_int64),
        ctypes.POINTER(ctypes.c_uint8),
        ctypes.POINTER(ctypes.c_int8),
        ctypes.POINTER(ctypes.c_int32),
        ctypes.POINTER(ctypes.c_int64),
        ctypes.c_size_t,
    ]
    lib.ta_normalize_binance_l2.restype = ctypes.c_void_p

    lib.ta_normalize_cme_mbo.argtypes = [
        ctypes.c_size_t,
        ctypes.POINTER(ctypes.c_int64),
        ctypes.POINTER(ctypes.c_uint8),
        ctypes.POINTER(ctypes.c_int8),
        ctypes.POINTER(ctypes.c_int32),
        ctypes.POINTER(ctypes.c_int64),
        ctypes.POINTER(ctypes.c_int64),
        ctypes.c_int64,
        ctypes.c_int64,
        ctypes.c_int64,
        ctypes.c_int32,
        ctypes.c_int32,
        ctypes.c_uint8,
    ]
    lib.ta_normalize_cme_mbo.restype = ctypes.c_void_p

    lib.ta_build_event_bars.argtypes = [
        ctypes.POINTER(EventBarView),
        ctypes.c_size_t,
        ctypes.POINTER(ctypes.c_int64),
        ctypes.POINTER(ctypes.c_int8),
        ctypes.POINTER(EventBarOutputs),
    ]
    lib.ta_build_event_bars.restype = None
    return lib


def get_rust_lib() -> ctypes.CDLL | None:
    global _LIB, _TRIED
    if _TRIED:
        return _LIB
    with _LIB_LOCK:
        if _TRIED:
            return _LIB
        path = _find_library()
        if path:
            _LIB = _bind_rust_lib(path)
        _TRIED = True
        return _LIB


def is_rust_available() -> bool:
    return get_rust_lib() is not None


def _ptr(arr: np.ndarray, ctype: Any) -> Any:
    return arr.ctypes.data_as(ctypes.POINTER(ctype))


def normalize_lobster_rust(
    ob_sides: np.ndarray,
    ob_ticks: np.ndarray,
    ob_qtys: np.ndarray,
    m_ts: np.ndarray,
    m_type: np.ndarray,
    m_oid: np.ndarray,
    m_sz: np.ndarray,
    m_tick: np.ndarray,
    m_dir: np.ndarray,
    max_keep_levels: int = 14,
) -> dict[str, Any]:
    """Normalize raw LOBSTER NASDAQ ITCH messages with exact ob0 opening attribution & strict no-cross sweep."""
    lib = get_rust_lib()
    if lib is None:
        raise RuntimeError("Rust core library not compiled")

    c_obs = np.ascontiguousarray(ob_sides, dtype=np.int8)
    c_obt = np.ascontiguousarray(ob_ticks, dtype=np.int32)
    c_obq = np.ascontiguousarray(ob_qtys, dtype=np.int64)
    c_ts = np.ascontiguousarray(m_ts, dtype=np.int64)
    c_et = np.ascontiguousarray(m_type, dtype=np.int32)
    c_oid = np.ascontiguousarray(m_oid, dtype=np.int64)
    c_sz = np.ascontiguousarray(m_sz, dtype=np.int64)
    c_tk = np.ascontiguousarray(m_tick, dtype=np.int32)
    c_dr = np.ascontiguousarray(m_dir, dtype=np.int8)

    handle = lib.ta_normalize_lobster(
        len(c_obs),
        _ptr(c_obs, ctypes.c_int8),
        _ptr(c_obt, ctypes.c_int32),
        _ptr(c_obq, ctypes.c_int64),
        len(c_ts),
        _ptr(c_ts, ctypes.c_int64),
        _ptr(c_et, ctypes.c_int32),
        _ptr(c_oid, ctypes.c_int64),
        _ptr(c_sz, ctypes.c_int64),
        _ptr(c_tk, ctypes.c_int32),
        _ptr(c_dr, ctypes.c_int8),
        max(0, int(max_keep_levels)),
    )
    try:
        out_len = ctypes.c_size_t(0)
        out_seed = ctypes.c_size_t(0)
        out_pruned = ctypes.c_size_t(0)
        lib.ta_lobster_norm_meta(handle, ctypes.byref(out_len), ctypes.byref(out_seed), ctypes.byref(out_pruned))
        n = int(out_len.value)
        ts_us = np.empty(n, dtype=np.int64)
        raw_kind = np.empty(n, dtype=np.uint8)
        primary_id = np.empty(n, dtype=np.int64)
        secondary_id = np.empty(n, dtype=np.int64)
        side = np.empty(n, dtype=np.int8)
        tick = np.empty(n, dtype=np.int32)
        qty = np.empty(n, dtype=np.int64)
        ord_type = np.empty(n, dtype=np.uint8)
        if n > 0:
            lib.ta_lobster_norm_copy(
                handle,
                _ptr(ts_us, ctypes.c_int64),
                _ptr(raw_kind, ctypes.c_uint8),
                _ptr(primary_id, ctypes.c_int64),
                _ptr(secondary_id, ctypes.c_int64),
                _ptr(side, ctypes.c_int8),
                _ptr(tick, ctypes.c_int32),
                _ptr(qty, ctypes.c_int64),
                _ptr(ord_type, ctypes.c_uint8),
            )
        return {
            "ts_us": ts_us,
            "raw_kind": raw_kind,
            "primary_id": primary_id,
            "secondary_id": secondary_id,
            "side": side,
            "tick": tick,
            "qty": qty,
            "ord_type": ord_type,
            "n_seed": int(out_seed.value),
            "n_pruned": int(out_pruned.value),
        }
    finally:
        lib.ta_lobster_norm_free(handle)


def normalize_binance_l2_rust(
    ob_sides: np.ndarray,
    ob_ticks: np.ndarray,
    ob_qtys: np.ndarray,
    ev_ts: np.ndarray,
    ev_kind: np.ndarray,
    ev_side: np.ndarray,
    ev_tick: np.ndarray,
    ev_qty: np.ndarray,
    max_keep_levels: int = 40,
) -> dict[str, Any]:
    """Normalize Binance Tardis incremental L2 + raw trades into canonical ADD/CANCEL/FILL stream."""
    lib = get_rust_lib()
    if lib is None:
        raise RuntimeError("Rust core library not compiled")

    c_obs = np.ascontiguousarray(ob_sides, dtype=np.int8)
    c_obt = np.ascontiguousarray(ob_ticks, dtype=np.int32)
    c_obq = np.ascontiguousarray(ob_qtys, dtype=np.int64)
    c_ts = np.ascontiguousarray(ev_ts, dtype=np.int64)
    c_kd = np.ascontiguousarray(ev_kind, dtype=np.uint8)
    c_sd = np.ascontiguousarray(ev_side, dtype=np.int8)
    c_tk = np.ascontiguousarray(ev_tick, dtype=np.int32)
    c_qy = np.ascontiguousarray(ev_qty, dtype=np.int64)

    handle = lib.ta_normalize_binance_l2(
        len(c_obs),
        _ptr(c_obs, ctypes.c_int8),
        _ptr(c_obt, ctypes.c_int32),
        _ptr(c_obq, ctypes.c_int64),
        len(c_ts),
        _ptr(c_ts, ctypes.c_int64),
        _ptr(c_kd, ctypes.c_uint8),
        _ptr(c_sd, ctypes.c_int8),
        _ptr(c_tk, ctypes.c_int32),
        _ptr(c_qy, ctypes.c_int64),
        max(12, int(max_keep_levels)),
    )
    try:
        out_len = ctypes.c_size_t(0)
        out_seed = ctypes.c_size_t(0)
        out_pruned = ctypes.c_size_t(0)
        lib.ta_lobster_norm_meta(handle, ctypes.byref(out_len), ctypes.byref(out_seed), ctypes.byref(out_pruned))
        n = int(out_len.value)
        ts_us = np.empty(n, dtype=np.int64)
        raw_kind = np.empty(n, dtype=np.uint8)
        primary_id = np.empty(n, dtype=np.int64)
        secondary_id = np.empty(n, dtype=np.int64)
        side = np.empty(n, dtype=np.int8)
        tick = np.empty(n, dtype=np.int32)
        qty = np.empty(n, dtype=np.int64)
        ord_type = np.empty(n, dtype=np.uint8)
        if n > 0:
            lib.ta_lobster_norm_copy(
                handle,
                _ptr(ts_us, ctypes.c_int64),
                _ptr(raw_kind, ctypes.c_uint8),
                _ptr(primary_id, ctypes.c_int64),
                _ptr(secondary_id, ctypes.c_int64),
                _ptr(side, ctypes.c_int8),
                _ptr(tick, ctypes.c_int32),
                _ptr(qty, ctypes.c_int64),
                _ptr(ord_type, ctypes.c_uint8),
            )
        return {
            "ts_us": ts_us,
            "raw_kind": raw_kind,
            "primary_id": primary_id,
            "secondary_id": secondary_id,
            "side": side,
            "tick": tick,
            "qty": qty,
            "ord_type": ord_type,
            "n_seed": int(out_seed.value),
            "n_pruned": int(out_pruned.value),
        }
    finally:
        lib.ta_lobster_norm_free(handle)


def normalize_cme_mbo_rust(
    ev_ts_ns: np.ndarray,
    ev_action: np.ndarray,
    ev_side: np.ndarray,
    ev_tick: np.ndarray,
    ev_qty: np.ndarray,
    ev_oid: np.ndarray,
    slice_start_ns: int,
    slice_end_ns: int,
    max_rel_us: int,
    band_radius_ticks: int = 0,
    emit_t_as_fill: bool = False,
) -> dict[str, Any]:
    """Replay CME Globex / Databento MBO (A/M/C/F/T/R) into strictly causal L3 slice with FIFO seed."""
    lib = get_rust_lib()
    if lib is None:
        raise RuntimeError("Rust core library not compiled")

    c_ts = np.ascontiguousarray(ev_ts_ns, dtype=np.int64)
    c_act = np.ascontiguousarray(ev_action, dtype=np.uint8)
    c_sd = np.ascontiguousarray(ev_side, dtype=np.int8)
    c_tk = np.ascontiguousarray(ev_tick, dtype=np.int32)
    c_qy = np.ascontiguousarray(ev_qty, dtype=np.int64)
    c_oid = np.ascontiguousarray(ev_oid, dtype=np.int64)

    handle = lib.ta_normalize_cme_mbo(
        len(c_ts),
        _ptr(c_ts, ctypes.c_int64),
        _ptr(c_act, ctypes.c_uint8),
        _ptr(c_sd, ctypes.c_int8),
        _ptr(c_tk, ctypes.c_int32),
        _ptr(c_qy, ctypes.c_int64),
        _ptr(c_oid, ctypes.c_int64),
        int(slice_start_ns),
        int(slice_end_ns),
        int(max_rel_us),
        int(band_radius_ticks),
        0,
        1 if emit_t_as_fill else 0,
    )
    try:
        out_len = ctypes.c_size_t(0)
        out_seed = ctypes.c_size_t(0)
        out_pruned = ctypes.c_size_t(0)
        lib.ta_lobster_norm_meta(handle, ctypes.byref(out_len), ctypes.byref(out_seed), ctypes.byref(out_pruned))
        n = int(out_len.value)
        ts_us = np.empty(n, dtype=np.int64)
        raw_kind = np.empty(n, dtype=np.uint8)
        primary_id = np.empty(n, dtype=np.int64)
        secondary_id = np.empty(n, dtype=np.int64)
        side = np.empty(n, dtype=np.int8)
        tick = np.empty(n, dtype=np.int32)
        qty = np.empty(n, dtype=np.int64)
        ord_type = np.empty(n, dtype=np.uint8)
        if n > 0:
            lib.ta_lobster_norm_copy(
                handle,
                _ptr(ts_us, ctypes.c_int64),
                _ptr(raw_kind, ctypes.c_uint8),
                _ptr(primary_id, ctypes.c_int64),
                _ptr(secondary_id, ctypes.c_int64),
                _ptr(side, ctypes.c_int8),
                _ptr(tick, ctypes.c_int32),
                _ptr(qty, ctypes.c_int64),
                _ptr(ord_type, ctypes.c_uint8),
            )
        return {
            "ts_us": ts_us,
            "raw_kind": raw_kind,
            "primary_id": primary_id,
            "secondary_id": secondary_id,
            "side": side,
            "tick": tick,
            "qty": qty,
            "ord_type": ord_type,
            "n_seed": int(out_seed.value),
            "n_pruned": int(out_pruned.value),
        }
    finally:
        lib.ta_lobster_norm_free(handle)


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
    limit_pct_bps: int = 1000,
    price_cage_bps: int = 0,
    cage_mode: int = 0,
    cage_min_ticks: int = 0,
    calendar: str = "CN_ASHARE",
) -> dict[str, Any]:
    """Run native Rust single-pass L2/L3 replay directly into contiguous NumPy arrays."""
    lib = get_rust_lib()
    if lib is None:
        raise RuntimeError("Rust core library not compiled")

    cal = get_calendar(calendar)
    n = len(ts_us)
    ns = cal.day_buffer_end_s
    n100 = ns * 10
    px_scale = max(1, int(cal.price_scale))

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
        limit_up_tick=limit_up_tick if cal.has_price_limits else -1,
        limit_down_tick=limit_down_tick if cal.has_price_limits else -1,
        limit_pct_bps=int(limit_pct_bps) if cal.has_price_limits else 0,
        price_cage_bps=int(price_cage_bps) if cal.has_price_limits else 0,
        cage_mode=int(cage_mode) if cal.has_price_limits else 0,
        cage_min_ticks=int(cage_min_ticks) if cal.has_price_limits else 0,
        price_scale=px_scale,
        day_buffer_end_s=ns,
        continuous_start_us=cal.continuous_start_s * SECOND,
        close_auction_start_us=cal.close_auction_start_s * SECOND,
        lunch_fold_us=cal.lunch_fold_s * SECOND,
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
        "best_bid_qty": np.zeros(n, dtype=np.int64),
        "best_ask_qty": np.zeros(n, dtype=np.int64),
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
        best_bid_qty=_ptr(ev_bufs["best_bid_qty"], ctypes.c_int64),
        best_ask_qty=_ptr(ev_bufs["best_ask_qty"], ctypes.c_int64),
        twap_area=_ptr(ev_bufs["twap_area"], ctypes.c_double),
        twap_covered=_ptr(ev_bufs["twap_covered"], ctypes.c_double),
    )

    p1_keys_f64 = [
        "m4_open", "m4_high", "m4_low", "m4_close", "mid", "micro_price", "weighted_mid", "spread",
        "vwap", "bar_vwap", "twap",
        "bid1_px", "ask1_px", "bid1_qty", "ask1_qty", "bid5_qty", "ask5_qty", "bid10_qty", "ask10_qty",
        "buy_vol", "sell_vol", "auction_vol", "total_vol", "big_buy_vol", "big_sell_vol", "cvd",
        "add_bid_vol", "add_ask_vol", "cancel_bid_vol", "cancel_ask_vol", "cancel_vol", "cancel_to_add_ratio",
        "ofi_1", "ofi_5", "depth_imb_1", "depth_imb_5", "depth_imb_10", "book_slope",
        "absorb_ratio", "realized_vol", "trade_count", "buy_trade_count", "sell_trade_count",
        "add_count", "cancel_count",
        "far_cancel_ask", "far_cancel_bid", "seal_cancel_bid", "seal_cancel_ask",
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
        "mid", "micro_price", "weighted_mid", "spread", "vwap", "bar_vwap", "twap",
        "bid1_px", "ask1_px", "bid1_qty", "ask1_qty", "bid5_qty", "ask5_qty", "bid10_qty", "ask10_qty",
        "buy_vol", "sell_vol", "total_vol", "big_buy_vol", "big_sell_vol", "cvd",
        "add_bid_vol", "add_ask_vol", "cancel_bid_vol", "cancel_ask_vol", "cancel_vol", "cancel_to_add_ratio",
        "ofi_1", "ofi_5", "depth_imb_1", "depth_imb_5", "depth_imb_10", "book_slope",
        "absorb_ratio", "realized_vol", "trade_count", "buy_trade_count", "sell_trade_count",
        "add_count", "cancel_count",
        "far_cancel_ask", "far_cancel_bid", "seal_cancel_bid", "seal_cancel_ask",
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
            "cage_rel_ev_idx": np.empty(max(1, meta.cage_rel_len), dtype=np.int32),
            "cage_rel_oid": np.empty(max(1, meta.cage_rel_len), dtype=np.int64),
            "cage_rel_side": np.empty(max(1, meta.cage_rel_len), dtype=np.int8),
            "cage_rel_tick": np.empty(max(1, meta.cage_rel_len), dtype=np.int32),
            "cage_rel_qty": np.empty(max(1, meta.cage_rel_len), dtype=np.int64),
            "cage_rel_enter_seq": np.empty(max(1, meta.cage_rel_len), dtype=np.int32),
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
            _ptr(dyn["cage_rel_ev_idx"], ctypes.c_int32),
            _ptr(dyn["cage_rel_oid"], ctypes.c_int64),
            _ptr(dyn["cage_rel_side"], ctypes.c_int8),
            _ptr(dyn["cage_rel_tick"], ctypes.c_int32),
            _ptr(dyn["cage_rel_qty"], ctypes.c_int64),
            _ptr(dyn["cage_rel_enter_seq"], ctypes.c_int32),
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
        for k in ("cage_rel_ev_idx", "cage_rel_oid", "cage_rel_side", "cage_rel_tick", "cage_rel_qty", "cage_rel_enter_seq"):
            dyn[k] = dyn[k][: meta.cage_rel_len]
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
    """Thread-safe same-engine real-time Rust L3OrderBook handle for live monitor & alert bus."""

    def __init__(
        self,
        limit_up_tick: int = 0,
        limit_down_tick: int = 0,
        limit_pct_bps: int = 1000,
        price_scale: int = 100,
        price_cage_bps: int = 0,
        cage_mode: int = 0,
        cage_min_ticks: int = 0,
    ):
        lib = get_rust_lib()
        if lib is None:
            raise RuntimeError("Rust core library not compiled")
        self._lib = lib
        self._lock = threading.RLock()
        self.price_scale = max(1, int(price_scale))
        self._ptr = lib.ta_live_new_ex(
            int(limit_up_tick),
            int(limit_down_tick),
            int(limit_pct_bps),
            self.price_scale,
            int(price_cage_bps),
            int(cage_mode),
            int(cage_min_ticks),
        )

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
        with self._lock:
            if not self._ptr:
                return 0
            return int(self._lib.ta_live_apply(self._ptr, ts_us, raw_kind, pid, sid, side, tick, qty, ord_type))

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            out = LiveSnapshotOut()
            if self._ptr:
                self._lib.ta_live_snapshot(self._ptr, ctypes.byref(out))
        ps = float(self.price_scale)
        return {
            "tsUs": int(out.ts_us),
            "open": out.open_tick / ps,
            "close": out.close_tick / ps,
            "bestBid": out.best_bid_tick / ps,
            "bestAsk": out.best_ask_tick / ps,
            "spread": out.spread_ticks / ps,
            "totalVol": int(out.total_vol),
            "cvd": int(out.cvd),
            "events": int(out.events),
            "farAsk5s": int(out.far_ask_5s),
            "farBid5s": int(out.far_bid_5s),
            "bids": [
                {"price": out.bid_ticks[i] / ps, "qty": int(out.bid_qtys[i]), "orders": int(out.bid_orders[i])}
                for i in range(5)
                if out.bid_ticks[i] > 0
            ],
            "asks": [
                {"price": out.ask_ticks[i] / ps, "qty": int(out.ask_qtys[i]), "orders": int(out.ask_orders[i])}
                for i in range(5)
                if out.ask_ticks[i] > 0
            ],
        }

    def close(self) -> None:
        lock = getattr(self, "_lock", None)
        if lock is not None:
            with lock:
                if getattr(self, "_ptr", None):
                    self._lib.ta_live_free(self._ptr)
                    self._ptr = None
        elif getattr(self, "_ptr", None):
            self._lib.ta_live_free(self._ptr)
            self._ptr = None

    def __del__(self) -> None:
        self.close()


def _make_tape_query_view(tape: Any) -> tuple[TapeQueryView, list[np.ndarray]]:
    """Build zero-copy ctypes TapeQueryView over a MarketTape (keeps references alive)."""
    keep: list[np.ndarray] = []

    def _c(arr: np.ndarray, dtype: Any) -> np.ndarray:
        a = arr if (arr.dtype == dtype and arr.flags["C_CONTIGUOUS"]) else np.ascontiguousarray(arr, dtype=dtype)
        keep.append(a)
        return a

    ts = _c(tape.ts_us, np.int64)
    kd = _c(tape.kind, np.uint8)
    sd = _c(tape.side, np.int8)
    tk = _c(tape.tick, np.int32)
    qy = _c(tape.qty, np.int64)
    oid = _c(tape.order_id, np.int64)
    bid = _c(tape.buy_id, np.int64)
    sid = _c(tape.sell_id, np.int64)
    b1 = _c(tape.best_bid_tick, np.int32)
    a1 = _c(tape.best_ask_tick, np.int32)
    md = _c(tape.mid_tick, np.float64)

    l3_off, l3_oids, l3_sides, l3_ticks, l3_qtys, l3_seqs = tape.ensure_l3_csr()
    lo = _c(l3_off, np.int32)
    lo_id = _c(l3_oids, np.int64) if len(l3_oids) else np.zeros(1, dtype=np.int64)
    lo_sd = _c(l3_sides, np.int8) if len(l3_sides) else np.zeros(1, dtype=np.int8)
    lo_tk = _c(l3_ticks, np.int32) if len(l3_ticks) else np.zeros(1, dtype=np.int32)
    lo_qt = _c(l3_qtys, np.int64) if len(l3_qtys) else np.zeros(1, dtype=np.int64)
    lo_sq = _c(l3_seqs, np.int32) if len(l3_seqs) else np.zeros(1, dtype=np.int32)
    keep.extend([lo_id, lo_sd, lo_tk, lo_qt, lo_sq])

    cr_tuple = getattr(tape, "cage_releases", None)
    if cr_tuple is not None and len(cr_tuple[0]) > 0:
        cr_ev = _c(cr_tuple[0], np.int32)
        cr_oid = _c(cr_tuple[1], np.int64)
        cr_sd = _c(cr_tuple[2], np.int8)
        cr_tk = _c(cr_tuple[3], np.int32)
        cr_qy = _c(cr_tuple[4], np.int64)
        cr_sq = _c(cr_tuple[5], np.int32)
        cr_len = len(cr_ev)
    else:
        cr_ev = np.zeros(1, dtype=np.int32)
        cr_oid = np.zeros(1, dtype=np.int64)
        cr_sd = np.zeros(1, dtype=np.int8)
        cr_tk = np.zeros(1, dtype=np.int32)
        cr_qy = np.zeros(1, dtype=np.int64)
        cr_sq = np.zeros(1, dtype=np.int32)
        cr_len = 0
        keep.extend([cr_ev, cr_oid, cr_sd, cr_tk, cr_qy, cr_sq])

    cal = get_calendar(getattr(tape, "calendar", "CN_ASHARE"))
    view = TapeQueryView(
        n=tape.n,
        price_scale=max(1, int(cal.price_scale)),
        ts_us=_ptr(ts, ctypes.c_int64),
        kind=_ptr(kd, ctypes.c_uint8),
        side=_ptr(sd, ctypes.c_int8),
        tick=_ptr(tk, ctypes.c_int32),
        qty=_ptr(qy, ctypes.c_int64),
        order_id=_ptr(oid, ctypes.c_int64),
        buy_id=_ptr(bid, ctypes.c_int64),
        sell_id=_ptr(sid, ctypes.c_int64),
        best_bid_tick=_ptr(b1, ctypes.c_int32),
        best_ask_tick=_ptr(a1, ctypes.c_int32),
        mid_tick=_ptr(md, ctypes.c_double),
        l3_offsets_len=len(lo),
        l3_offsets=_ptr(lo, ctypes.c_int32),
        l3_oids=_ptr(lo_id, ctypes.c_int64),
        l3_sides=_ptr(lo_sd, ctypes.c_int8),
        l3_ticks=_ptr(lo_tk, ctypes.c_int32),
        l3_qtys=_ptr(lo_qt, ctypes.c_int64),
        l3_seqs=_ptr(lo_sq, ctypes.c_int32),
        cage_rel_len=cr_len,
        cage_rel_ev_idx=_ptr(cr_ev, ctypes.c_int32),
        cage_rel_oid=_ptr(cr_oid, ctypes.c_int64),
        cage_rel_side=_ptr(cr_sd, ctypes.c_int8),
        cage_rel_tick=_ptr(cr_tk, ctypes.c_int32),
        cage_rel_qty=_ptr(cr_qy, ctypes.c_int64),
        cage_rel_enter_seq=_ptr(cr_sq, ctypes.c_int32),
    )
    return view, keep


def reconstruct_book_l3_rust(
    tape: Any,
    event_idx: int,
    prev_event_idx: int | None = None,
    depth: int = 10,
    max_bricks: int = 16,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Sub-millisecond native Rust L3 FIFO top-K book + bricks + ghost delta query."""
    lib = get_rust_lib()
    if lib is None:
        raise RuntimeError("Rust core library not compiled")
    view, _keep = _make_tape_query_view(tape)
    lvl_arr = (BookLevelOut * (depth * 2))()
    brk_arr = (BookBrickOut * (depth * 2 * max_bricks))()
    n_lvls = ctypes.c_uint32(0)
    n_brks = ctypes.c_uint32(0)
    prev_i = -1 if (prev_event_idx is None or prev_event_idx < 0) else int(prev_event_idx)

    lib.ta_reconstruct_book_l3(
        ctypes.byref(view),
        int(event_idx),
        prev_i,
        int(depth),
        int(max_bricks),
        lvl_arr,
        brk_arr,
        ctypes.byref(n_lvls),
        ctypes.byref(n_brks),
    )

    bids: list[dict[str, Any]] = []
    asks: list[dict[str, Any]] = []
    ts_us = tape.ts_us
    n_tot = tape.n
    ps = float(max(1, int(get_calendar(tape.calendar).price_scale)))

    for i in range(int(n_lvls.value)):
        lv = lvl_arr[i]
        b_off = int(lv.brick_offset)
        b_cnt = int(lv.brick_count)
        bricks: list[dict[str, Any]] = []
        for k in range(b_off, b_off + b_cnt):
            bk = brk_arr[k]
            eseq = min(max(0, int(bk.enter_seq)), max(0, n_tot - 1))
            t_str = format_session_us(int(ts_us[eseq]), 3, calendar=tape.calendar) if n_tot > 0 else "09:30:00.000"
            item: dict[str, Any] = {
                "orderId": int(bk.order_id),
                "qty": int(bk.qty),
                "rank": int(bk.rank),
                "enterTime": t_str,
                "isBig": bool(bk.is_big),
                "isAggregated": bool(bk.is_aggregated),
            }
            if bk.is_aggregated:
                item["orderCount"] = int(bk.order_count)
            bricks.append(item)
        row = {
            "level": int(lv.level),
            "tick": int(lv.tick),
            "price": int(lv.tick) / ps,
            "qty": int(lv.qty),
            "prevQty": int(lv.prev_qty),
            "delta": int(lv.delta),
            "orderCount": int(lv.order_count),
            "bricks": bricks,
        }
        if int(lv.side) == 1:
            bids.append(row)
        else:
            asks.append(row)
    return bids, asks


def pyramid_frame_rg8_rust(
    pyr: Any,
    col_s0: np.ndarray,
    col_s1: np.ndarray,
    col_b1_tick: np.ndarray,
    col_a1_tick: np.ndarray,
    agg: str,
    log_cap: float,
    min_bin_ticks: int = 1,
) -> tuple[str, int, int, int, int, int, np.ndarray, np.ndarray, np.ndarray]:
    """Native Rust 1s pyramid merger + tight bounds + WebGL2 RG8 texture encoder."""
    lib = get_rust_lib()
    if lib is None:
        raise RuntimeError("Rust core library not compiled")

    n_cols = len(col_s0)
    s0 = np.ascontiguousarray(col_s0, dtype=np.int32)
    s1 = np.ascontiguousarray(col_s1, dtype=np.int32)
    b1 = np.ascontiguousarray(col_b1_tick, dtype=np.int32)
    a1 = np.ascontiguousarray(col_a1_tick, dtype=np.int32)
    out_add = np.empty(n_cols, dtype=np.int64)
    out_fill = np.empty(n_cols, dtype=np.int64)
    out_can = np.empty(n_cols, dtype=np.int64)

    sec_off = np.ascontiguousarray(pyr.sec_offsets, dtype=np.int32)
    dlen = len(pyr.side)
    p_side = np.ascontiguousarray(pyr.side, dtype=np.int8) if dlen else np.zeros(1, dtype=np.int8)
    p_tick = np.ascontiguousarray(pyr.tick, dtype=np.int32) if dlen else np.zeros(1, dtype=np.int32)
    p_area = np.ascontiguousarray(pyr.tw_area, dtype=np.float64) if dlen else np.zeros(1, dtype=np.float64)
    p_pk = np.ascontiguousarray(pyr.peak_qty, dtype=np.int64) if dlen else np.zeros(1, dtype=np.int64)
    p_last = np.ascontiguousarray(pyr.last_qty, dtype=np.int64) if dlen else np.zeros(1, dtype=np.int64)
    p_add = np.ascontiguousarray(pyr.add_qty, dtype=np.int64) if dlen else np.zeros(1, dtype=np.int64)
    p_fill = np.ascontiguousarray(pyr.fill_qty, dtype=np.int64) if dlen else np.zeros(1, dtype=np.int64)
    p_can = np.ascontiguousarray(pyr.cancel_qty, dtype=np.int64) if dlen else np.zeros(1, dtype=np.int64)

    pview = PyramidQueryView(
        n_seconds=pyr.n_seconds,
        data_len=dlen,
        sec_offsets=_ptr(sec_off, ctypes.c_int32),
        side=_ptr(p_side, ctypes.c_int8),
        tick=_ptr(p_tick, ctypes.c_int32),
        tw_area=_ptr(p_area, ctypes.c_double),
        peak_qty=_ptr(p_pk, ctypes.c_int64),
        last_qty=_ptr(p_last, ctypes.c_int64),
        add_qty=_ptr(p_add, ctypes.c_int64),
        fill_qty=_ptr(p_fill, ctypes.c_int64),
        cancel_qty=_ptr(p_can, ctypes.c_int64),
    )
    agg_code = 0 if agg == "tw_avg" else (1 if agg == "max" else 2)
    handle = lib.ta_pyramid_frame_rg8(
        ctypes.byref(pview),
        n_cols,
        _ptr(s0, ctypes.c_int32),
        _ptr(s1, ctypes.c_int32),
        _ptr(b1, ctypes.c_int32),
        _ptr(a1, ctypes.c_int32),
        agg_code,
        float(log_cap),
        max(1, int(min_bin_ticks)),
        _ptr(out_add, ctypes.c_int64),
        _ptr(out_fill, ctypes.c_int64),
        _ptr(out_can, ctypes.c_int64),
    )
    try:
        meta = Rg8MetaOut()
        lib.ta_rg8_meta(handle, ctypes.byref(meta))
        buf = np.empty(max(1, meta.byte_len), dtype=np.uint8)
        if meta.byte_len > 0:
            lib.ta_rg8_copy(handle, _ptr(buf, ctypes.c_uint8))
        raw_bytes = buf[: meta.byte_len].tobytes()
        b64 = base64.b64encode(raw_bytes).decode("ascii")
        return (
            b64,
            int(meta.width),
            int(meta.height),
            int(meta.low_tick),
            int(meta.high_tick),
            int(meta.price_bin_ticks),
            out_add,
            out_fill,
            out_can,
        )
    finally:
        lib.ta_rg8_free(handle)


def simulate_maker_v2_rust(
    tape: Any,
    sig_ts: np.ndarray,
    sig_dir: np.ndarray,
    horizon_s: int = 30,
    latency_ms: int = 0,
    sim_qty: int = 100,
    max_wait_ms: int = 10_000,
    cancel_latency_ms: int = 20,
    chase_on_timeout: bool = False,
    exit_mode: str = "taker_sweep",
    exit_max_wait_ms: int = 5_000,
    allow_anon_queue_decay: bool = False,
    fee_bps: float = 1.5,
    stamp_duty_bps: float = 5.0,
    maker_fee_bps: float | None = None,
    taker_fee_bps: float | None = None,
    lunch_fold_us: int = 0,
) -> dict[str, Any]:
    """Native Rust L3 FIFO Maker v2 simulator (v0.9): supports price_scale, Maker-to-Maker exit & Type 5 isolation."""
    lib = get_rust_lib()
    if lib is None:
        raise RuntimeError("Rust core library not compiled")
    view, _keep = _make_tape_query_view(tape)
    ts_c = np.ascontiguousarray(sig_ts, dtype=np.int64)
    dir_c = np.ascontiguousarray(sig_dir, dtype=np.int8)
    m_fee = float(fee_bps if maker_fee_bps is None else maker_fee_bps)
    t_fee = float(fee_bps if taker_fee_bps is None else taker_fee_bps)
    em_code = 1 if exit_mode == "maker_passive" else 0
    cfg = MakerSimConfig(
        horizon_s=int(horizon_s),
        latency_ms=int(latency_ms),
        sim_qty=max(1, int(sim_qty)),
        max_wait_ms=int(max_wait_ms),
        cancel_latency_ms=int(cancel_latency_ms),
        chase_on_timeout=1 if chase_on_timeout else 0,
        exit_mode=em_code,
        allow_anon_queue_decay=1 if allow_anon_queue_decay else 0,
        exit_max_wait_ms=int(exit_max_wait_ms),
        maker_fee_bps=m_fee,
        taker_fee_bps=t_fee,
        stamp_duty_bps=float(stamp_duty_bps),
        lunch_fold_us=max(0, int(lunch_fold_us)),
    )
    out = MakerSimOut()
    lib.ta_simulate_maker_v2(
        ctypes.byref(view),
        len(ts_c),
        _ptr(ts_c, ctypes.c_int64),
        _ptr(dir_c, ctypes.c_int8),
        ctypes.byref(cfg),
        ctypes.byref(out),
    )
    sim_n = int(out.simulated_signals)
    filled_passive = int(out.filled_passive)
    filled_race = int(out.filled_cancel_race)
    filled_partial_only = int(out.filled_partial_only)
    filled_partial_chase = int(out.filled_partial_chase)
    filled_chase_only = int(out.filled_chase_only)
    filled_partial = filled_partial_only + filled_partial_chase
    filled_chase = filled_chase_only + filled_partial_chase
    filled_maker = filled_passive + filled_race + filled_partial
    exec_n = int(out.executed_signals)
    return {
        "available": True,
        "engine": "rust-maker-v2",
        "exitModel": "maker_passive_exit" if em_code == 1 else "taker_sweep_exit",
        "simulatedSignals": sim_n,
        "executedSignals": exec_n,
        "filledCount": filled_maker,
        "filledPassive": filled_passive,
        "filledCancelRace": filled_race,
        "filledPartial": filled_partial,
        "filledPartialOnly": filled_partial_only,
        "filledPartialChase": filled_partial_chase,
        "filledChase": filled_chase,
        "filledChaseOnly": filled_chase_only,
        "unfilledCount": int(out.unfilled),
        "makerExitPassiveCount": int(out.maker_exit_passive_count),
        "fillRatePct": round((filled_maker / max(1, sim_n)) * 100.0, 1),
        "avgFillRatioPct": round(float(out.avg_fill_ratio) * 100.0, 1),
        "totalFilledWeight": round(float(out.total_filled_weight), 4),
        "totalHybridWeight": round(float(out.total_hybrid_weight), 4),
        "totalExecRatePct": round((exec_n / max(1, sim_n)) * 100.0, 1),
        "avgWaitMs": round(float(out.avg_wait_ms), 1),
        "avgQueueAhead": int(round(float(out.avg_queue_ahead))),
        "makerMidBps": round(float(out.maker_mid_bps), 2),
        "makerNetBps": round(float(out.maker_gross_bps), 2),
        "makerAfterFeeBps": round(float(out.maker_after_fee_bps), 2),
        "expectedMakerAfterFeeBps": round(float(out.expected_maker_after_fee_bps), 2),
        "hybridAfterFeeBps": round(float(out.hybrid_after_fee_bps), 2),
        "roundTripCostBps": round(float(out.round_trip_cost_bps), 2),
        "takerRoundTripCostBps": round(float(out.taker_rt_cost_bps), 2),
        "avgExitSlipBps": round(float(out.avg_exit_slip_bps), 2),
        "adverseSel1sBps": round(float(out.adverse_sel_1s_bps), 2),
        "adverseSel5sBps": round(float(out.adverse_sel_5s_bps), 2),
        "execConfig": {
            "feeBps": t_fee,
            "makerFeeBps": m_fee,
            "takerFeeBps": t_fee,
            "stampDutyBps": stamp_duty_bps,
            "maxWaitMs": max_wait_ms,
            "cancelLatencyMs": cancel_latency_ms,
            "chaseOnTimeout": chase_on_timeout,
            "exitMode": "maker_passive" if em_code == 1 else "taker_sweep",
            "exitMaxWaitMs": exit_max_wait_ms,
            "simQty": max(1, int(sim_qty)),
        },
    }


def build_event_bars_rust(
    tape: Any,
    stops: np.ndarray,
    segment_ids: np.ndarray,
    n_events: int,
    big_fill_qty: int = 2_000,
) -> dict[str, np.ndarray]:
    """Single-pass native Rust exact bar-end depth, OFI-1/5 & microstructure feature builder for event/volume bars."""
    lib = get_rust_lib()
    if lib is None:
        raise RuntimeError("Rust core library not compiled")

    cal = get_calendar(tape.calendar)
    px_scale = max(1, int(cal.price_scale))
    n = max(0, min(tape.n, int(n_events)))
    m = len(stops)

    def _c(arr: np.ndarray, dtype: Any) -> np.ndarray:
        sub = arr[:n]
        return sub if (sub.dtype == dtype and sub.flags["C_CONTIGUOUS"]) else np.ascontiguousarray(sub, dtype=dtype)

    kd = _c(tape.kind, np.uint8)
    sd = _c(tape.side, np.int8)
    ag = _c(tape.aggressor, np.int8)
    tk = _c(tape.tick, np.int32)
    qy = _c(tape.qty, np.int64)
    lq = _c(tape.level_qty, np.int64)
    ot = _c(tape.opp_tick, np.int32)
    oq = _c(tape.opp_level_qty, np.int64)
    fc = _c(tape.is_far_cancel, np.uint8)
    md = _c(tape.mid_tick, np.float64)

    cr_tuple = getattr(tape, "cage_releases", None)
    if cr_tuple is not None and len(cr_tuple[0]) > 0:
        cr_ev = np.ascontiguousarray(cr_tuple[0], dtype=np.int32)
        cr_sd = np.ascontiguousarray(cr_tuple[2], dtype=np.int8)
        cr_tk = np.ascontiguousarray(cr_tuple[3], dtype=np.int32)
        cr_qy = np.ascontiguousarray(cr_tuple[4], dtype=np.int64)
        cr_len = len(cr_ev)
    else:
        cr_ev = np.zeros(1, dtype=np.int32)
        cr_sd = np.zeros(1, dtype=np.int8)
        cr_tk = np.zeros(1, dtype=np.int32)
        cr_qy = np.zeros(1, dtype=np.int64)
        cr_len = 0

    view = EventBarView(
        n=n,
        price_scale=px_scale,
        big_fill_qty=max(1, int(big_fill_qty)),
        limit_up_tick=int(tape.limit_up_tick),
        limit_down_tick=int(tape.limit_down_tick),
        kind=_ptr(kd, ctypes.c_uint8),
        side=_ptr(sd, ctypes.c_int8),
        aggressor=_ptr(ag, ctypes.c_int8),
        tick=_ptr(tk, ctypes.c_int32),
        qty=_ptr(qy, ctypes.c_int64),
        level_qty=_ptr(lq, ctypes.c_int64),
        opp_tick=_ptr(ot, ctypes.c_int32),
        opp_level_qty=_ptr(oq, ctypes.c_int64),
        is_far_cancel=_ptr(fc, ctypes.c_uint8),
        mid_tick=_ptr(md, ctypes.c_double),
        cage_rel_len=cr_len,
        cage_rel_ev_idx=_ptr(cr_ev, ctypes.c_int32),
        cage_rel_side=_ptr(cr_sd, ctypes.c_int8),
        cage_rel_tick=_ptr(cr_tk, ctypes.c_int32),
        cage_rel_qty=_ptr(cr_qy, ctypes.c_int64),
    )

    out_keys = [
        "bid1_px", "ask1_px", "bid1_qty", "ask1_qty", "bid5_qty", "ask5_qty", "bid10_qty", "ask10_qty",
        "mid", "micro_price", "weighted_mid", "spread", "bar_vwap", "m4_high", "m4_low",
        "ofi_1", "ofi_5", "depth_imb_1", "depth_imb_5", "depth_imb_10", "book_slope",
        "buy_vol", "sell_vol", "big_buy_vol", "big_sell_vol",
        "add_bid_vol", "add_ask_vol", "cancel_bid_vol", "cancel_ask_vol",
        "cancel_to_add_ratio", "absorb_ratio",
        "far_cancel_ask", "far_cancel_bid", "seal_cancel_bid", "seal_cancel_ask",
        "realized_vol", "trade_count", "buy_trade_count", "sell_trade_count", "add_count", "cancel_count",
    ]
    bufs = {k: np.zeros(m, dtype=np.float64) for k in out_keys}
    out_struct = EventBarOutputs(**{k: _ptr(bufs[k], ctypes.c_double) for k in out_keys})

    c_stops = np.ascontiguousarray(stops, dtype=np.int64)
    c_segs = np.ascontiguousarray(segment_ids, dtype=np.int8)
    lib.ta_build_event_bars(
        ctypes.byref(view),
        m,
        _ptr(c_stops, ctypes.c_int64),
        _ptr(c_segs, ctypes.c_int8),
        ctypes.byref(out_struct),
    )
    return bufs
