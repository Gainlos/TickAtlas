# TickAtlas v2 · A 股 Level-2/L3 与 QR Alpha 研究工作台

从 **A 股深交所（SZSE）/ 上交所（SSE）逐笔委托 + 逐笔成交双表 CSV**，一路打通到 **QR（量化研究员）Alpha 因子因果沙盒、外部因子侧载与微观归因诊断** 的端到端 Level-2/L3 行情分析系统。

## 核心架构

- **本地 Python + DuckDB Bridge（[bridge/](bridge/)）**
  - **A 股双表适配器**：原生支持深交所（`ApplSeqNum` 统一归并、`ExecType='4'` 成交表撤单、市价/本方最优）与上交所（`BizIndex` 与老逐笔双兼容、`OrderType='D'` 撤单、即时主动成交缺失委托容错），同时兼容单表 MBO CSV 与字段别名自动探测。
  - **真 L2/L3 订单簿与双级检查点**：完整纳入 `09:15–09:25` 开盘集合竞价与 `14:57–15:00` 收盘集合竞价，自动还原 `09:30` 精确期初盘口；L2 全深度检查点（每 256 笔，最多 256 档）+ 稀疏 L3 活跃单检查点（每 4,096 笔，严格 FIFO 排队顺序）。
  - **可合并多尺度金字塔与远端雷达**：按秒预物化时间积分、峰值及时刻、列末余量与 M4 价格四点，支持 **`均量 TW-Avg / 峰值 Max / 列末 Last`** 切换；实时追踪 `>卖10 / <买10` 远端净撤单（内置 50 ms / ±3 档严格因果报价平移过滤）。
  - **QR Alpha 因子引擎与诊断台**：
    - 网页内嵌 **Python / NumPy 严格因果公式沙盒**，内置截断尾部 28% 数据重算的**未来函数自动拦截检测**；
    - 支持外部因子 CSV / Parquet 通过 **DuckDB `ASOF JOIN`** 严格因果侧载；
    - 提供 **Jupyter / Python SDK（`tickatlas_bridge`）** 实时热推送因子与策略成交回报（WebSocket 同步至浏览器）；
    - 自动输出多视野（`1s–300s`）**Mid 理论收益 vs 扣点差可执行收益（Ask1 买 / Bid1 卖）**、RankIC、五分位分层、**毫秒级执行延迟衰减（`+0ms → +3s`）** 与 **Hit / Miss 极值案例导航（点击直达微观盘口现场）**。
- **Web 研究工作台（[src/](src/)）**
  - **三层脏标记渲染**：动态价格视窗 **WebGL2 RG8 纹理 + Fragment Shader LUT + 实时 Gamma 增益** + Canvas 2D 数据层 + 独立 HUD 十字层（悬停 0 次 WebGL 重绘，静止 0% GPU）。
  - **物理 / 事件（`SeqNum`）/ 成交量三时钟**、多轨道同步副图（CVD、一档 OFI、Alpha 曲线、价差）、右侧真实 **L3 FIFO 队列砖块 + 上帧残影 DOM** 与点击砖块高亮完整委托轨迹。

## 快速启动

环境要求：Node.js 22.18+、`uv`（Python 3.11+）。

```sh
# 1. 安装前端与 Python/DuckDB Bridge 依赖
npm ci
cd bridge && uv sync --extra dev && cd ..

# 2. 一键同时启动本地 Bridge (127.0.0.1:8765) 与前端工作台 (127.0.0.1:5186)
npm run dev
```

打开 `http://127.0.0.1:5186`，默认自动加载包含真实集合竞价、22 档深度、冰山吸收、晃骗假墙、做市商远端同步撤离与 TWAP/VWAP 拆单的 **深交所 000001.SZ 双表示例**，也可一键切换 **上交所 688981.SH 双表示例** 或点击「导入双表 CSV」加载本地实盘文件。

## Jupyter / Python 实时联动示例

在 Bridge 运行期间，直接运行 [examples/jupyter_quickstart.py](examples/jupyter_quickstart.py)：

```sh
cd bridge && uv run python ../examples/jupyter_quickstart.py
```

```python
import tickatlas_bridge as ta

client = ta.connect("http://127.0.0.1:8765")
session = client.load_dual_csv("000001_orders.csv", "000001_trades.csv", exchange="szse")

# 推送外部回测/ML 因子（DuckDB ASOF JOIN 因果对齐，浏览器工作台自动热刷新）
res = session.push_factor("my_alpha", timestamps=df["time"], values=df["score"], render="subchart")
print(res["diagnostics"]["focusSummary"])

# 叠加策略成交回报，计算实时相对中价滑点
session.push_fills([{"time": "09:48:15", "side": "S", "price": 25.37, "qty": 500, "label": "Entry"}])
```

## 验证与测试

```sh
npm run check       # TypeScript 严格类型检查
npm run build       # 前端生产构建
npm run test:all    # 前端旧引擎 12 项单测 + Python Bridge 6 项深度重建与 Alpha 单测
```
