"""Strictly causal multi-grid Python/NumPy Alpha runtime with lookahead detection & code export."""

from __future__ import annotations

import math
import time
from typing import Any

import numpy as np

from ..engine.clock import format_session_us
from ..engine.orderbook import MarketTape
from .grids import FeatureGrid, build_feature_grid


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


class CausalOps:
    """Strictly causal vectorized NumPy operators (output[i] depends ONLY on input[0..i])."""

    @staticmethod
    def _arr(x: Any) -> np.ndarray:
        return np.asarray(x, dtype=np.float64)

    @classmethod
    def shift(cls, x: Any, lag: int = 1) -> np.ndarray:
        lag = int(lag)
        if lag < 0:
            raise ValueError(f"ops.shift 不允许负滞后 lag={lag}（严格禁止未来函数）")
        a = cls._arr(x)
        if lag == 0:
            return a.copy()
        out = np.zeros_like(a)
        if lag < len(a):
            out[lag:] = a[:-lag]
        return out

    @classmethod
    def diff(cls, x: Any, lag: int = 1) -> np.ndarray:
        lag = max(1, int(lag))
        a = cls._arr(x)
        out = np.zeros_like(a)
        if lag < len(a):
            out[lag:] = a[lag:] - a[:-lag]
        return out

    @classmethod
    def rolling_sum(cls, x: Any, win: int) -> np.ndarray:
        w = max(1, int(win))
        a = np.nan_to_num(cls._arr(x), nan=0.0)
        cs = np.cumsum(a, dtype=np.float64)
        out = cs.copy()
        if w < len(a):
            out[w:] = cs[w:] - cs[:-w]
        return out

    @classmethod
    def rolling_mean(cls, x: Any, win: int) -> np.ndarray:
        w = max(1, int(win))
        s = cls.rolling_sum(x, w)
        denom = np.minimum(np.arange(1, len(s) + 1, dtype=np.float64), float(w))
        return s / denom

    @classmethod
    def rolling_std(cls, x: Any, win: int) -> np.ndarray:
        w = max(2, int(win))
        a = np.nan_to_num(cls._arr(x), nan=0.0)
        m1 = cls.rolling_mean(a, w)
        m2 = cls.rolling_mean(a * a, w)
        return np.sqrt(np.maximum(0.0, m2 - m1 * m1))

    @classmethod
    def zscore(cls, x: Any, win: int = 60, eps: float = 1e-8) -> np.ndarray:
        a = np.nan_to_num(cls._arr(x), nan=0.0)
        mu = cls.rolling_mean(a, win)
        sd = cls.rolling_std(a, win)
        return (a - mu) / (sd + eps)

    @classmethod
    def rolling_max(cls, x: Any, win: int) -> np.ndarray:
        w = max(1, int(win))
        a = np.nan_to_num(cls._arr(x), nan=-np.inf)
        n = len(a)
        if w == 1 or n == 0:
            return a.copy()
        from collections import deque

        dq: deque[int] = deque()
        out = np.empty(n, dtype=np.float64)
        for i in range(n):
            val = a[i]
            while dq and dq[0] <= i - w:
                dq.popleft()
            while dq and a[dq[-1]] <= val:
                dq.pop()
            dq.append(i)
            out[i] = a[dq[0]]
        return out

    @classmethod
    def rolling_min(cls, x: Any, win: int) -> np.ndarray:
        return -cls.rolling_max(-cls._arr(x), win)

    @classmethod
    def ema(cls, x: Any, span: int = 10) -> np.ndarray:
        a = np.nan_to_num(cls._arr(x), nan=0.0)
        n = len(a)
        if n == 0:
            return a.copy()
        alpha = 2.0 / (max(1, int(span)) + 1.0)
        one_m = 1.0 - alpha
        out = np.empty(n, dtype=np.float64)
        cur = float(a[0])
        out[0] = cur
        for i in range(1, n):
            cur = alpha * float(a[i]) + one_m * cur
            out[i] = cur
        return out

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


ALPHA_TEMPLATES: dict[str, dict[str, Any]] = {
    "absorb": {
        "id": "hidden_absorb_ratio",
        "name": "隐藏流动性吸收比 (Iceberg Absorption)",
        "grid": "1s",
        "render": "marker",
        "threshold": 3.5,
        "signalMode": "upper",
        "direction": -1,
        "description": "捕捉卖一可见挂单很薄，但过去 15 桶主动买单持续大额撞击且价格滞涨的冰山压盘区（逆向看跌信号）。",
        "code": """# 隐藏流动性吸收比: 15桶主动买量 / 峰值卖一可见挂单 (要求价格未上涨)
cum_buy = ops.rolling_sum(cols.buy_vol, 15)
max_ask1 = ops.rolling_max(cols.ask1_qty, 15)
d_mid = ops.diff(cols.mid, 15)
ratio = cum_buy / (max_ask1 + 50.0)
alpha = ops.where((d_mid <= 0.01) & (cum_buy > 300), ratio, 0.0)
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
        "description": "检测 5 桶内买盘大额撤单量远超过去 30 桶市场平均成交量，捕捉虚假买单墙瞬间蒸发后的击穿风险。",
        "code": """# 买盘撤单脉冲 / 过去 30 桶平均总成交量
can_bid_5 = ops.rolling_sum(cols.cancel_bid_vol, 5)
avg_vol_30 = ops.rolling_mean(cols.total_vol, 30)
alpha = can_bid_5 / (avg_vol_30 + 120.0)
""",
    },
    "far_pull": {
        "id": "far_depth_pull_alert",
        "name": "远端流动性同步撤离预警 (>10档)",
        "grid": "1s",
        "render": "subchart",
        "threshold": 3.0,
        "signalMode": "upper",
        "direction": -1,
        "description": "监控 >卖10 与 <买10 经过去报价平移过滤后的双侧同步净撤单脉冲，提前预警做市商撤离引发的流动性真空。",
        "code": """# 取双侧远端净撤单的几何平均（要求买卖两侧同步撤离才放大）
ask_pull = ops.rolling_sum(cols.far_cancel_ask, 10)
bid_pull = ops.rolling_sum(cols.far_cancel_bid, 10)
sync_pull = np.sqrt(ask_pull * bid_pull)
alpha = ops.log1p(sync_pull / 500.0)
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
alpha = ops.diff(ops.log1p(bid_seal_rate / 100.0), 3) - ops.diff(ops.log1p(ask_seal_rate / 100.0), 3)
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


def _execute_code(code: str, cols_dict: dict[str, np.ndarray]) -> tuple[np.ndarray, np.ndarray | None]:
    cols = ReadOnlyCols(cols_dict)
    local_env: dict[str, Any] = {}
    global_env: dict[str, Any] = {
        "__builtins__": _SAFE_BUILTINS,
        "cols": cols,
        "ops": CausalOps,
        "np": _SafeNumpyProxy(),
    }
    compiled = compile(code, "<alpha_formula>", "exec")
    exec(compiled, global_env, local_env)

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
    if isinstance(tape_or_grid, FeatureGrid):
        fg = tape_or_grid
    elif hasattr(tape_or_grid, "primitives") and hasattr(tape_or_grid, "primitives_100ms"):
        fg = build_feature_grid(tape_or_grid, grid=grid)
    else:
        # Backward compat: Primitives1s passed directly
        fg = FeatureGrid(
            grid="1s",
            n_bars=tape_or_grid.n_bars,
            ts_us=tape_or_grid.ts_us,
            is_continuous=tape_or_grid.is_continuous,
            cols=tape_or_grid.as_dict(),
            bar_sec_approx=1.0,
        )

    n = fg.n_bars
    t0 = time.perf_counter()
    values, explicit_sig = _execute_code(code, fg.cols)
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
        trunc_cols = {k: v[:cut] for k, v in fg.cols.items()}
        try:
            prefix_vals, _ = _execute_code(code, trunc_cols)
            v_full = values[:cut]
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
                    "message": f"因果自检通过（{fg.grid} 网格 · {n:,} 根bar · 截断尾部 28% 重算零偏移）",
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
        "bar_sec_approx": fg.bar_sec_approx,
        "values": values,
        "signals": signals,
        "compileMs": round(elapsed_ms, 2),
        "triggerCount": int(np.count_nonzero(signals[fg.is_continuous])),
        "causality": causality,
    }


def export_factor_module(
    name: str,
    code: str,
    grid: str,
    threshold: float,
    signal_mode: str,
    direction: int,
    fmt: str = "polars",
) -> str:
    """Export a validated sandbox Alpha formula as a clean standalone Python/Polars backtest module."""
    indented = "\n".join(f"    {line}" for line in code.strip().splitlines())
    if fmt == "polars":
        return f'''"""Auto-exported from TickAtlas v0.7 Alpha Lab
Factor: {name}
Grid:   {grid} | Threshold: {threshold} | SignalMode: {signal_mode} | Direction: {direction}
"""

from __future__ import annotations

import numpy as np
import polars as pl
from tickatlas_bridge.alpha.runtime import CausalOps, ReadOnlyCols


def compute_alpha_polars(df: pl.DataFrame) -> pl.DataFrame:
    """Vectorized strictly causal factor computation on a Polars DataFrame."""
    cols = ReadOnlyCols({{c: df[c].to_numpy().astype(np.float64) for c in df.columns if df[c].dtype.is_numeric()}})
    ops = CausalOps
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
    return f'''"""Auto-exported from TickAtlas v0.7 Alpha Lab (NumPy)
Factor: {name}
Grid:   {grid} | Threshold: {threshold} | SignalMode: {signal_mode} | Direction: {direction}
"""

import numpy as np
from tickatlas_bridge.alpha.runtime import CausalOps, ReadOnlyCols


def compute_alpha_numpy(cols_dict: dict[str, np.ndarray]) -> tuple[np.ndarray, np.ndarray]:
    cols = ReadOnlyCols(cols_dict)
    ops = CausalOps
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
