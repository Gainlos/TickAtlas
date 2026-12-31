"""Strictly causal multi-grid Python/NumPy Alpha runtime with:
  - Segment-isolated rolling operators (never bleed across auction or A-share lunch breaks)
  - AST static security validator (blocks Python sandbox escape chains like __class__/__subclasses__)
  - End-to-end lookahead causality verification (truncates raw event stream for event/volume bars)
  - Standalone self-contained Polars & NumPy code export
"""

from __future__ import annotations

import ast
from collections import deque
import math
import sys
import time
from typing import Any

import numpy as np

from ..engine.clock import format_session_us
from ..engine.orderbook import MarketTape
from .grids import FeatureGrid, build_feature_grid, compute_segment_ids


class ReadOnlyCols:
    """Read-only attribute + dict view over feature columns on the active grid."""

    def __init__(self, mapping: dict[str, np.ndarray]):
        self._data: dict[str, np.ndarray] = {}
        for k, arr in mapping.items():
            view = arr.view()
            view.setflags(write=False)
            self._data[k] = view
        self.length = len(next(iter(self._data.values()))) if self._data else 0

    def __getattr__(self, name: str) -> np.ndarray:
        if name in self._data:
            return self._data[name]
        raise AttributeError(f"未知基础特征列 '{name}'。可用列: {', '.join(sorted(self._data.keys()))}")

    def __getitem__(self, key: str) -> np.ndarray:
        return self._data[key]

    def keys(self) -> list[str]:
        return sorted(self._data.keys())


def _segment_slices(n: int, seg_ids: np.ndarray | None) -> list[slice]:
    if n == 0:
        return []
    if seg_ids is None or len(seg_ids) != n:
        return [slice(0, n)]
    changes = np.nonzero(seg_ids[1:] != seg_ids[:-1])[0] + 1
    if len(changes) == 0:
        return [slice(0, n)]
    bounds = [0, *[int(c) for c in changes], n]
    return [slice(bounds[i], bounds[i + 1]) for i in range(len(bounds) - 1)]


class CausalOps:
    """Strictly causal vectorized NumPy operators (output[i] depends ONLY on input[seg_start..i])."""

    @staticmethod
    def _arr(x: Any) -> np.ndarray:
        return np.asarray(x, dtype=np.float64)

    @classmethod
    def _apply_segmented(cls, x: Any, seg_ids: np.ndarray | None, fn: Any) -> np.ndarray:
        a = cls._arr(x)
        n = len(a)
        if n == 0:
            return a.copy()
        slices = _segment_slices(n, seg_ids)
        if len(slices) == 1:
            return fn(a)
        out = np.empty(n, dtype=np.float64)
        for sl in slices:
            out[sl] = fn(a[sl])
        return out

    @classmethod
    def shift(cls, x: Any, lag: int = 1, _seg_ids: np.ndarray | None = None) -> np.ndarray:
        lag = int(lag)
        if lag < 0:
            raise ValueError(f"ops.shift 不允许负滞后 lag={lag}（严格禁止未来函数）")

        def _one(a: np.ndarray) -> np.ndarray:
            if lag == 0:
                return a.copy()
            out = np.zeros_like(a)
            if lag < len(a):
                out[lag:] = a[:-lag]
            return out

        return cls._apply_segmented(x, _seg_ids, _one)

    @classmethod
    def diff(cls, x: Any, lag: int = 1, _seg_ids: np.ndarray | None = None) -> np.ndarray:
        lag = max(1, int(lag))

        def _one(a: np.ndarray) -> np.ndarray:
            out = np.zeros_like(a)
            if lag < len(a):
                out[lag:] = a[lag:] - a[:-lag]
            return out

        return cls._apply_segmented(x, _seg_ids, _one)

    @classmethod
    def rolling_sum(cls, x: Any, win: int, _seg_ids: np.ndarray | None = None) -> np.ndarray:
        w = max(1, int(win))

        def _one(a: np.ndarray) -> np.ndarray:
            clean = np.nan_to_num(a, nan=0.0)
            cs = np.cumsum(clean, dtype=np.float64)
            out = cs.copy()
            if w < len(clean):
                out[w:] = cs[w:] - cs[:-w]
            return out

        return cls._apply_segmented(x, _seg_ids, _one)

    @classmethod
    def rolling_mean(cls, x: Any, win: int, _seg_ids: np.ndarray | None = None) -> np.ndarray:
        w = max(1, int(win))

        def _one(a: np.ndarray) -> np.ndarray:
            clean = np.nan_to_num(a, nan=0.0)
            cs = np.cumsum(clean, dtype=np.float64)
            s = cs.copy()
            if w < len(clean):
                s[w:] = cs[w:] - cs[:-w]
            denom = np.minimum(np.arange(1, len(s) + 1, dtype=np.float64), float(w))
            return s / denom

        return cls._apply_segmented(x, _seg_ids, _one)

    @classmethod
    def rolling_std(cls, x: Any, win: int, _seg_ids: np.ndarray | None = None) -> np.ndarray:
        w = max(2, int(win))

        def _one(a: np.ndarray) -> np.ndarray:
            clean = np.nan_to_num(a, nan=0.0)
            m1 = cls.rolling_mean(clean, w)
            m2 = cls.rolling_mean(clean * clean, w)
            return np.sqrt(np.maximum(0.0, m2 - m1 * m1))

        return cls._apply_segmented(x, _seg_ids, _one)

    @classmethod
    def zscore(cls, x: Any, win: int = 60, eps: float = 1e-8, _seg_ids: np.ndarray | None = None) -> np.ndarray:
        w = max(2, int(win))

        def _one(a: np.ndarray) -> np.ndarray:
            clean = np.nan_to_num(a, nan=0.0)
            mu = cls.rolling_mean(clean, w)
            sd = cls.rolling_std(clean, w)
            return (clean - mu) / (sd + eps)

        return cls._apply_segmented(x, _seg_ids, _one)

    @classmethod
    def rolling_max(cls, x: Any, win: int, _seg_ids: np.ndarray | None = None) -> np.ndarray:
        w = max(1, int(win))

        def _one(a: np.ndarray) -> np.ndarray:
            clean = np.nan_to_num(a, nan=-np.inf)
            n = len(clean)
            if w == 1 or n == 0:
                return clean.copy()
            dq: deque[int] = deque()
            out = np.empty(n, dtype=np.float64)
            for i in range(n):
                val = clean[i]
                while dq and dq[0] <= i - w:
                    dq.popleft()
                while dq and clean[dq[-1]] <= val:
                    dq.pop()
                dq.append(i)
                out[i] = clean[dq[0]]
            return out

        return cls._apply_segmented(x, _seg_ids, _one)

    @classmethod
    def rolling_min(cls, x: Any, win: int, _seg_ids: np.ndarray | None = None) -> np.ndarray:
        return -cls.rolling_max(-cls._arr(x), win, _seg_ids=_seg_ids)

    @classmethod
    def ema(cls, x: Any, span: int = 10, _seg_ids: np.ndarray | None = None) -> np.ndarray:
        sp = max(1, int(span))

        def _one(a: np.ndarray) -> np.ndarray:
            clean = np.nan_to_num(a, nan=0.0)
            n = len(clean)
            if n == 0:
                return clean.copy()
            alpha = 2.0 / (sp + 1.0)
            one_m = 1.0 - alpha
            out = np.empty(n, dtype=np.float64)
            cur = float(clean[0])
            out[0] = cur
            for i in range(1, n):
                cur = alpha * float(clean[i]) + one_m * cur
                out[i] = cur
            return out

        return cls._apply_segmented(x, _seg_ids, _one)

    @classmethod
    def clip(cls, x: Any, lo: float, hi: float) -> np.ndarray:
        return np.clip(cls._arr(x), lo, hi)

    @classmethod
    def where(cls, cond: Any, a: Any, b: Any) -> np.ndarray:
        return np.where(cond, a, b).astype(np.float64)

    @classmethod
    def log1p(cls, x: Any) -> np.ndarray:
        a = cls._arr(x)
        return np.sign(a) * np.log1p(np.abs(a))

    @classmethod
    def abs(cls, x: Any) -> np.ndarray:
        return np.abs(cls._arr(x))

    @classmethod
    def sign(cls, x: Any) -> np.ndarray:
        return np.sign(cls._arr(x))


class _BoundCausalOps:
    """Segment-aware proxy over CausalOps so user formulas automatically reset across auction/lunch boundaries."""

    def __init__(self, segment_ids: np.ndarray | None):
        self._seg = segment_ids

    def shift(self, x: Any, lag: int = 1) -> np.ndarray:
        return CausalOps.shift(x, lag, _seg_ids=self._seg)

    def diff(self, x: Any, lag: int = 1) -> np.ndarray:
        return CausalOps.diff(x, lag, _seg_ids=self._seg)

    def rolling_sum(self, x: Any, win: int) -> np.ndarray:
        return CausalOps.rolling_sum(x, win, _seg_ids=self._seg)

    def rolling_mean(self, x: Any, win: int) -> np.ndarray:
        return CausalOps.rolling_mean(x, win, _seg_ids=self._seg)

    def rolling_std(self, x: Any, win: int) -> np.ndarray:
        return CausalOps.rolling_std(x, win, _seg_ids=self._seg)

    def zscore(self, x: Any, win: int = 60, eps: float = 1e-8) -> np.ndarray:
        return CausalOps.zscore(x, win, eps, _seg_ids=self._seg)

    def rolling_max(self, x: Any, win: int) -> np.ndarray:
        return CausalOps.rolling_max(x, win, _seg_ids=self._seg)

    def rolling_min(self, x: Any, win: int) -> np.ndarray:
        return CausalOps.rolling_min(x, win, _seg_ids=self._seg)

    def ema(self, x: Any, span: int = 10) -> np.ndarray:
        return CausalOps.ema(x, span, _seg_ids=self._seg)

    def clip(self, x: Any, lo: float, hi: float) -> np.ndarray:
        return CausalOps.clip(x, lo, hi)

    def where(self, cond: Any, a: Any, b: Any) -> np.ndarray:
        return CausalOps.where(cond, a, b)

    def log1p(self, x: Any) -> np.ndarray:
        return CausalOps.log1p(x)

    def abs(self, x: Any) -> np.ndarray:
        return CausalOps.abs(x)

    def sign(self, x: Any) -> np.ndarray:
        return CausalOps.sign(x)


ALPHA_TEMPLATES: dict[str, dict[str, Any]] = {
    "absorb": {
        "id": "hidden_absorb_ratio",
        "name": "隐藏流动性吸收比 (Iceberg Absorption)",
        "grid": "1s",
        "render": "marker",
        "threshold": 3.5,
        "signalMode": "upper",
        "direction": -1,
        "description": "无量纲跨市场冰山压盘指标：捕捉卖一可见挂单薄、15 桶主动买单相对均量持续撞击且价格滞涨（<=2bp）的吸收区。",
        "code": """# 隐藏流动性吸收比 (跨市场无量纲): 15桶主动买量 / (峰值卖一挂单 + 动态基线)
cum_buy = ops.rolling_sum(cols.buy_vol, 15)
max_ask1 = ops.rolling_max(cols.ask1_qty, 15)
avg_vol_60 = ops.rolling_mean(cols.total_vol, 60)
d_mid_bps = ops.diff(cols.mid, 15) / (cols.mid + 1e-9) * 10000.0
ratio = cum_buy / (max_ask1 + avg_vol_60 * 0.25 + 1e-6)
alpha = ops.where((d_mid_bps <= 2.0) & (cum_buy > avg_vol_60 * 0.5), ratio, 0.0)
""",
    },
    "ofi_slope": {
        "id": "ofi_momentum_slope",
        "name": "Level-1 OFI 动量斜率 (OFI Slope)",
        "grid": "1s",
        "render": "subchart",
        "threshold": 1.6,
        "signalMode": "symmetric",
        "direction": 1,
        "description": "对 Cont-Kukanov-Stoikov 一档订单流不平衡做 EMA 平滑与滚动 Z-Score，捕捉短期定向冲击动量。",
        "code": """# 一档 OFI 叠加五档深度不平衡的因果标准化动量
ofi_smooth = ops.ema(cols.ofi_1, 8)
imb_slope = ops.diff(ops.ema(cols.depth_imb_5, 10), 5)
alpha = ops.zscore(ofi_smooth, 120) * 0.7 + ops.zscore(imb_slope, 120) * 0.3
""",
    },
    "spoof_shock": {
        "id": "spoof_cancel_shock",
        "name": "晃骗撤单冲击比 (Spoof Cancel Shock)",
        "grid": "1s",
        "render": "marker",
        "threshold": 8.0,
        "signalMode": "upper",
        "direction": -1,
        "description": "检测 5 桶内买盘大额撤单量远超过去 30 桶市场平均成交量与盘口基线，捕捉虚假买单墙瞬间蒸发后的击穿风险。",
        "code": """# 买盘撤单脉冲 / (过去 30 桶平均成交量 + 动态一档基线)
can_bid_5 = ops.rolling_sum(cols.cancel_bid_vol, 5)
avg_vol_30 = ops.rolling_mean(cols.total_vol, 30)
base_depth = ops.rolling_mean(cols.bid1_qty + cols.ask1_qty, 60)
alpha = can_bid_5 / (avg_vol_30 + base_depth * 0.1 + 1e-6)
""",
    },
    "far_pull": {
        "id": "far_depth_pull_alert",
        "name": "远端流动性同步撤离预警 (>10档)",
        "grid": "1s",
        "render": "subchart",
        "threshold": 2.0,
        "signalMode": "upper",
        "direction": -1,
        "description": "监控 >卖10 与 <买10 经过去报价平移过滤后的双侧同步净撤单脉冲，相对十档深度自适应归一化。",
        "code": """# 取双侧远端净撤单的几何平均，按十档存量基线归一化（跨 A股/美股/期货/加密通用）
ask_pull = ops.rolling_sum(cols.far_cancel_ask, 10)
bid_pull = ops.rolling_sum(cols.far_cancel_bid, 10)
sync_pull = np.sqrt(ask_pull * bid_pull)
base_10 = ops.rolling_mean(cols.bid10_qty + cols.ask10_qty, 60)
alpha = ops.log1p(sync_pull / (base_10 * 0.1 + 1e-6))
""",
    },
    "seal_pull": {
        "id": "limit_seal_cancel_accel",
        "name": "涨跌停封单撤单加速度 (A股打板风控)",
        "grid": "500ms",
        "render": "subchart",
        "threshold": 2.0,
        "signalMode": "symmetric",
        "direction": -1,
        "description": "在 500ms 亚秒网格监控涨停买封单与跌停卖封单的撤单加速度，抢跑预警炸板或翘板。",
        "code": """# 涨停封单撤单加速度 (正值预警炸板) - 跌停封单撤单加速度 (负值预警翘板)
bid_seal_rate = ops.rolling_sum(cols.seal_cancel_bid, 6)
ask_seal_rate = ops.rolling_sum(cols.seal_cancel_ask, 6)
ref_qty = ops.rolling_mean(cols.bid1_qty + cols.ask1_qty, 60) * 0.05 + 1e-6
alpha = ops.diff(ops.log1p(bid_seal_rate / ref_qty), 3) - ops.diff(ops.log1p(ask_seal_rate / ref_qty), 3)
""",
    },
}


class _SafeNumpyProxy:
    _ALLOWED = {
        "abs", "sqrt", "log", "log1p", "exp", "sign", "clip", "where", "maximum", "minimum",
        "zeros", "ones", "zeros_like", "ones_like", "full", "full_like", "nan_to_num",
        "isfinite", "isnan", "float64", "float32", "int8", "int32", "int64", "array", "asarray",
        "cumsum", "cumprod", "tanh", "sin", "cos", "power", "square", "mean", "std", "sum", "roll",
    }

    def __getattr__(self, name: str) -> Any:
        if name in self._ALLOWED:
            return getattr(np, name)
        raise AttributeError(f"安全沙盒不支持 np.{name}")


_SAFE_BUILTINS = {
    "abs": abs, "min": min, "max": max, "len": len, "range": range,
    "float": float, "int": int, "bool": bool, "sum": sum, "round": round,
    "enumerate": enumerate, "zip": zip, "math": math,
}

_FORBIDDEN_AST_NODES = (
    ast.Import,
    ast.ImportFrom,
    ast.Global,
    ast.Nonlocal,
    ast.Delete,
    ast.ClassDef,
    ast.AsyncFunctionDef,
    ast.Await,
    ast.Yield,
    ast.YieldFrom,
    ast.With,
    ast.AsyncWith,
    ast.Try,
    ast.Raise,
    ast.While,
)

_MAX_SANDBOX_STEPS = 250_000
_MAX_SANDBOX_SECONDS = 5.0

_FORBIDDEN_NAMES = {
    "__builtins__", "__import__", "__loader__", "__spec__", "__name__", "__file__",
    "eval", "exec", "compile", "open", "getattr", "setattr", "delattr",
    "globals", "locals", "vars", "type", "object", "breakpoint", "input",
}


def validate_formula_ast(code: str) -> ast.Module:
    """Static AST sandbox check blocking reflection/dunder escapes and forbidden statements."""
    tree = ast.parse(code, filename="<alpha_formula>", mode="exec")
    for node in ast.walk(tree):
        if isinstance(node, _FORBIDDEN_AST_NODES):
            raise ValueError(f"安全沙盒禁止语句类型: {type(node).__name__}")
        if isinstance(node, ast.Attribute) and node.attr.startswith("_"):
            raise ValueError(f"安全沙盒禁止访问内部/双下划线属性 '.{node.attr}'")
        if isinstance(node, ast.Name) and (node.id.startswith("__") or node.id in _FORBIDDEN_NAMES):
            raise ValueError(f"安全沙盒禁止标识符 '{node.id}'")
    return tree


def _execute_code(
    code: str,
    cols_dict: dict[str, np.ndarray],
    segment_ids: np.ndarray | None = None,
) -> tuple[np.ndarray, np.ndarray | None]:
    tree = validate_formula_ast(code)
    cols = ReadOnlyCols(cols_dict)
    local_env: dict[str, Any] = {}
    global_env: dict[str, Any] = {
        "__builtins__": _SAFE_BUILTINS,
        "cols": cols,
        "ops": _BoundCausalOps(segment_ids),
        "np": _SafeNumpyProxy(),
    }
    compiled = compile(tree, "<alpha_formula>", "exec")
    steps = 0
    deadline = time.perf_counter() + _MAX_SANDBOX_SECONDS

    def _trace_guard(frame: Any, event: str, arg: Any) -> Any:
        nonlocal steps
        if frame.f_code.co_filename == "<alpha_formula>":
            steps += 1
            if steps > _MAX_SANDBOX_STEPS or (steps & 255 == 0 and time.perf_counter() > deadline):
                raise TimeoutError("公式执行超出安全步数/超时上限，请使用向量化 ops/np 算子避免大循环")
            return _trace_guard
        return None

    prev_trace = sys.gettrace()
    try:
        sys.settrace(_trace_guard)
        exec(compiled, global_env, local_env)
    except TimeoutError as exc:
        raise ValueError(str(exc)) from exc
    finally:
        sys.settrace(prev_trace)

    raw_val = local_env.get("alpha", local_env.get("out", local_env.get("result")))
    if raw_val is None:
        raise ValueError("公式必须将结果赋值给变量 `alpha`（或 `out` / `result`）")
    arr = np.asarray(raw_val, dtype=np.float64)
    if arr.ndim != 1 or len(arr) != cols.length:
        raise ValueError(f"`alpha` 必须是一维数组且长度等于 {cols.length}（实际 shape={arr.shape}）")

    sig_raw = local_env.get("signal", local_env.get("signals"))
    sig_arr = None
    if sig_raw is not None:
        s = np.asarray(sig_raw, dtype=np.int8)
        if s.ndim != 1 or len(s) != cols.length:
            raise ValueError(f"`signal` 必须是一维数组且长度等于 {cols.length}")
        sig_arr = np.clip(s, -1, 1).astype(np.int8)
    return arr, sig_arr


def evaluate_alpha_formula(
    tape_or_grid: MarketTape | FeatureGrid | Any,
    code: str,
    grid: str = "1s",
    threshold: float = 2.0,
    signal_mode: str = "upper",
    direction: int = 1,
    check_causality: bool = True,
) -> dict[str, Any]:
    """Compile & run QR Python/NumPy formula on any grid (1s / 100ms / 500ms / event_bar / volume_bar)."""
    tape_ref: MarketTape | None = None
    if isinstance(tape_or_grid, FeatureGrid):
        fg = tape_or_grid
    elif hasattr(tape_or_grid, "primitives") and hasattr(tape_or_grid, "primitives_100ms"):
        tape_ref = tape_or_grid
        fg = build_feature_grid(tape_or_grid, grid=grid)
    else:
        fg = FeatureGrid(
            grid="1s",
            n_bars=tape_or_grid.n_bars,
            ts_us=tape_or_grid.ts_us,
            is_continuous=tape_or_grid.is_continuous,
            segment_ids=compute_segment_ids(tape_or_grid.ts_us, "CN_ASHARE"),
            cols=tape_or_grid.as_dict(),
            bar_sec_approx=1.0,
        )

    n = fg.n_bars
    t0 = time.perf_counter()
    values, explicit_sig = _execute_code(code, fg.cols, segment_ids=fg.segment_ids)
    elapsed_ms = (time.perf_counter() - t0) * 1000.0

    dir_sign = 1 if direction >= 0 else -1
    if explicit_sig is not None:
        signals = explicit_sig
    else:
        signals = np.zeros(n, dtype=np.int8)
        finite = np.isfinite(values)
        th = abs(float(threshold))
        if signal_mode == "symmetric":
            signals[finite & (values >= th)] = dir_sign
            signals[finite & (values <= -th)] = -dir_sign
        else:
            signals[finite & (values >= float(threshold))] = dir_sign

    causality = {
        "checked": False,
        "passed": True,
        "firstLeakIdx": None,
        "firstLeakTime": None,
        "maxDiff": 0.0,
        "message": "未执行检查",
    }
    if check_causality and n >= 100:
        cut = int(n * 0.72)
        try:
            # For event_bar / volume_bar with raw tape access, rebuild grid from truncated event stream!
            if tape_ref is not None and fg.grid in ("event_bar", "volume_bar") and fg.end_event_idxs is not None:
                cut_ev = int(fg.end_event_idxs[cut - 1])
                fg_trunc = build_feature_grid(tape_ref, grid=fg.grid, max_event_idx=cut_ev)
                check_len = min(cut, fg_trunc.n_bars)
                if check_len < cut or not np.array_equal(fg_trunc.ts_us[:check_len], fg.ts_us[:check_len]):
                    causality = {
                        "checked": True,
                        "passed": False,
                        "firstLeakIdx": 0,
                        "firstLeakTime": format_session_us(int(fg.ts_us[0]), 3, calendar=fg.calendar),
                        "maxDiff": -1.0,
                        "message": f"网格切分存在未来信息依赖！截断事件流后 {fg.grid} 历史 bar 边界发生变化。",
                    }
                    check_len = 0
                else:
                    prefix_vals, _ = _execute_code(code, fg_trunc.cols, segment_ids=fg_trunc.segment_ids)
                    prefix_vals = prefix_vals[:check_len]
            else:
                trunc_cols = {k: v[:cut] for k, v in fg.cols.items()}
                prefix_vals, _ = _execute_code(code, trunc_cols, segment_ids=fg.segment_ids[:cut])
                check_len = cut

            if check_len > 0:
                v_full = values[:check_len]
                both_nan = np.isnan(v_full) & np.isnan(prefix_vals)
                diff = np.where(both_nan, 0.0, np.abs(v_full - prefix_vals))
                nan_mismatch = np.isnan(v_full) ^ np.isnan(prefix_vals)
                bad = nan_mismatch | (diff > 1e-6)
                if np.any(bad):
                    first_bad = int(np.argmax(bad))
                    max_diff = float(np.nanmax(np.where(nan_mismatch, np.inf, diff)))
                    causality = {
                        "checked": True,
                        "passed": False,
                        "firstLeakIdx": first_bad,
                        "firstLeakTime": format_session_us(int(fg.ts_us[first_bad]), 3 if fg.grid != "1s" else 0, calendar=fg.calendar),
                        "maxDiff": max_diff if math.isfinite(max_diff) else -1.0,
                        "message": f"检测到未来函数泄露！[{fg.grid}] 截断尾部 28% 数据后，从 {format_session_us(int(fg.ts_us[first_bad]), 3, calendar=fg.calendar)} 起历史因子值发生变化。",
                    }
                else:
                    causality = {
                        "checked": True,
                        "passed": True,
                        "firstLeakIdx": None,
                        "firstLeakTime": None,
                        "maxDiff": float(np.nanmax(diff)) if len(diff) else 0.0,
                        "message": f"端到端因果自检通过（{fg.grid} 网格 · {n:,} 根bar · 段隔离 + 截断尾部 28% 重算零偏移）",
                    }
        except Exception as exc:
            causality = {
                "checked": True,
                "passed": False,
                "firstLeakIdx": None,
                "firstLeakTime": None,
                "maxDiff": -1.0,
                "message": f"因果自检重算失败: {exc}",
            }

    return {
        "grid": fg.grid,
        "ts_us": fg.ts_us,
        "is_continuous": fg.is_continuous,
        "segment_ids": fg.segment_ids,
        "bar_sec_approx": fg.bar_sec_approx,
        "values": values,
        "signals": signals,
        "compileMs": round(elapsed_ms, 2),
        "triggerCount": int(np.count_nonzero(signals[fg.is_continuous])),
        "causality": causality,
    }


_STANDALONE_OPS_SRC = '''class _StandaloneCausalOps:
    """Self-contained segment-aware causal NumPy operators (zero external TickAtlas dependency)."""

    def __init__(self, segment_ids=None):
        self._seg = segment_ids

    def _slices(self, n):
        if self._seg is None or len(self._seg) != n:
            return [slice(0, n)]
        ch = np.nonzero(self._seg[1:] != self._seg[:-1])[0] + 1
        if len(ch) == 0:
            return [slice(0, n)]
        b = [0, *[int(c) for c in ch], n]
        return [slice(b[i], b[i + 1]) for i in range(len(b) - 1)]

    def _seg_apply(self, x, fn):
        a = np.asarray(x, dtype=np.float64)
        sl = self._slices(len(a))
        if len(sl) == 1:
            return fn(a)
        out = np.empty(len(a), dtype=np.float64)
        for s in sl:
            out[s] = fn(a[s])
        return out

    def shift(self, x, lag=1):
        lag = int(lag)
        if lag < 0:
            raise ValueError("Negative lag forbidden")
        def _f(a):
            if lag == 0: return a.copy()
            o = np.zeros_like(a)
            if lag < len(a): o[lag:] = a[:-lag]
            return o
        return self._seg_apply(x, _f)

    def diff(self, x, lag=1):
        lag = max(1, int(lag))
        def _f(a):
            o = np.zeros_like(a)
            if lag < len(a): o[lag:] = a[lag:] - a[:-lag]
            return o
        return self._seg_apply(x, _f)

    def rolling_sum(self, x, win):
        w = max(1, int(win))
        def _f(a):
            c = np.nan_to_num(a, nan=0.0)
            cs = np.cumsum(c, dtype=np.float64)
            o = cs.copy()
            if w < len(c): o[w:] = cs[w:] - cs[:-w]
            return o
        return self._seg_apply(x, _f)

    def rolling_mean(self, x, win):
        w = max(1, int(win))
        def _f(a):
            c = np.nan_to_num(a, nan=0.0)
            cs = np.cumsum(c, dtype=np.float64)
            s = cs.copy()
            if w < len(c): s[w:] = cs[w:] - cs[:-w]
            return s / np.minimum(np.arange(1, len(s) + 1, dtype=np.float64), float(w))
        return self._seg_apply(x, _f)

    def rolling_std(self, x, win):
        w = max(2, int(win))
        def _f(a):
            c = np.nan_to_num(a, nan=0.0)
            m1 = _StandaloneCausalOps().rolling_mean(c, w)
            m2 = _StandaloneCausalOps().rolling_mean(c * c, w)
            return np.sqrt(np.maximum(0.0, m2 - m1 * m1))
        return self._seg_apply(x, _f)

    def zscore(self, x, win=60, eps=1e-8):
        w = max(2, int(win))
        def _f(a):
            c = np.nan_to_num(a, nan=0.0)
            ops0 = _StandaloneCausalOps()
            return (c - ops0.rolling_mean(c, w)) / (ops0.rolling_std(c, w) + eps)
        return self._seg_apply(x, _f)

    def rolling_max(self, x, win):
        from collections import deque
        w = max(1, int(win))
        def _f(a):
            c = np.nan_to_num(a, nan=-np.inf)
            dq, o = deque(), np.empty(len(c), dtype=np.float64)
            for i, v in enumerate(c):
                while dq and dq[0] <= i - w: dq.popleft()
                while dq and c[dq[-1]] <= v: dq.pop()
                dq.append(i); o[i] = c[dq[0]]
            return o
        return self._seg_apply(x, _f)

    def rolling_min(self, x, win):
        return -self.rolling_max(-np.asarray(x, dtype=np.float64), win)

    def ema(self, x, span=10):
        sp = max(1, int(span))
        def _f(a):
            c = np.nan_to_num(a, nan=0.0)
            if len(c) == 0: return c.copy()
            al, o = 2.0 / (sp + 1.0), np.empty(len(c), dtype=np.float64)
            cur = float(c[0]); o[0] = cur
            for i in range(1, len(c)):
                cur = al * float(c[i]) + (1.0 - al) * cur; o[i] = cur
            return o
        return self._seg_apply(x, _f)

    def clip(self, x, lo, hi): return np.clip(np.asarray(x, dtype=np.float64), lo, hi)
    def where(self, cond, a, b): return np.where(cond, a, b).astype(np.float64)
    def log1p(self, x): a = np.asarray(x, dtype=np.float64); return np.sign(a) * np.log1p(np.abs(a))
    def abs(self, x): return np.abs(np.asarray(x, dtype=np.float64))
    def sign(self, x): return np.sign(np.asarray(x, dtype=np.float64))


class _ColsView:
    def __init__(self, d): self._d = d
    def __getattr__(self, k): return self._d[k]
    def __getitem__(self, k): return self._d[k]
'''


def export_factor_module(
    name: str,
    code: str,
    grid: str,
    threshold: float,
    signal_mode: str,
    direction: int,
    fmt: str = "polars",
) -> str:
    """Export a validated sandbox Alpha formula as a self-contained Python/Polars backtest module."""
    indented = "\n".join(f"    {line}" for line in code.strip().splitlines())
    if fmt == "polars":
        return f'''"""Auto-exported from TickAtlas v0.9 Alpha Lab (Self-Contained Polars Module)
Factor: {name}
Grid:   {grid} | Threshold: {threshold} | SignalMode: {signal_mode} | Direction: {direction}
"""

from __future__ import annotations

import numpy as np
import polars as pl


{_STANDALONE_OPS_SRC}

def compute_alpha_polars(df: pl.DataFrame, segment_col: str | None = None) -> pl.DataFrame:
    """Vectorized strictly causal, segment-isolated factor computation on a Polars DataFrame."""
    cols = _ColsView({{c: df[c].to_numpy().astype(np.float64) for c in df.columns if df[c].dtype.is_numeric()}})
    seg = df[segment_col].to_numpy() if (segment_col and segment_col in df.columns) else None
    ops = _StandaloneCausalOps(seg)
{indented}
    val = np.asarray(alpha, dtype=np.float64)
    sig = np.zeros(len(val), dtype=np.int8)
    finite = np.isfinite(val)
    if "{signal_mode}" == "symmetric":
        sig[finite & (val >= {abs(threshold)})] = {1 if direction >= 0 else -1}
        sig[finite & (val <= -{abs(threshold)})] = {-1 if direction >= 0 else 1}
    else:
        sig[finite & (val >= {threshold})] = {1 if direction >= 0 else -1}
    return df.with_columns([
        pl.Series("alpha", val),
        pl.Series("signal", sig),
    ])
'''
    return f'''"""Auto-exported from TickAtlas v0.9 Alpha Lab (Self-Contained NumPy Module)
Factor: {name}
Grid:   {grid} | Threshold: {threshold} | SignalMode: {signal_mode} | Direction: {direction}
"""

from __future__ import annotations

import numpy as np


{_STANDALONE_OPS_SRC}

def compute_alpha_numpy(cols_dict: dict[str, np.ndarray], segment_ids: np.ndarray | None = None) -> tuple[np.ndarray, np.ndarray]:
    cols = _ColsView(cols_dict)
    ops = _StandaloneCausalOps(segment_ids)
{indented}
    val = np.asarray(alpha, dtype=np.float64)
    sig = np.zeros(len(val), dtype=np.int8)
    finite = np.isfinite(val)
    if "{signal_mode}" == "symmetric":
        sig[finite & (val >= {abs(threshold)})] = {1 if direction >= 0 else -1}
        sig[finite & (val <= -{abs(threshold)})] = {-1 if direction >= 0 else 1}
    else:
        sig[finite & (val >= {threshold})] = {1 if direction >= 0 else -1}
    return val, sig
'''
