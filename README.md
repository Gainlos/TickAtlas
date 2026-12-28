# TickAtlas v0.6 · Rust L3 A 股微结构与 QR Alpha 研究工作台

从 **A 股深交所（SZSE）/ 上交所（SSE）逐笔双表 CSV、Parquet 与 L2 MBP 快照**，一路打通到 **Native Rust L3 核心撮合引擎、多网格 QR Alpha 因果沙盒、真实 L3 FIFO Maker 队列模拟、跨日 ICIR 批量回测与盘中多股实时监控** 的端到端量化微结构分析系统。

## 核心架构 (v0.3 – v0.6 全量落地)

- **v0.3 高性能 Native Rust L3 内核 & A 股深度协议（[bridge/rust_core/](bridge/rust_core/)）**
  - **纯 Rust 零外部依赖核心库（`libtickatlas_core`）**：Flat Arena 内存池 + 侵入式双向 FIFO 链表 + 双级检查点（L2 256 步长 + L3 4,096 步长）+ 同步构建 1s 与 100ms 微结构基元，通过 `extern "C"` 零拷贝对接 Python `ctypes`。
  - **DuckDB 全向量化 SQL 归并 & SHA-256 指纹磁盘缓存**：彻底消除 Python 逐行解析瓶颈，冷加载后自动持久化 `.npz + primitives_1s.parquet`，二次热加载秒开；同步支持 **L2 10 档 MBP 快照适配**与**本地多股目录/Parquet 自动配对扫描**。
  - **A 股微观制度支持**：内置 `09:15–09:25` / `14:57–15:00` 集合竞价、`±10% / ±20%`（主板/科创/创业板）涨跌停参考线与涨跌停封单撤单加速指标（`seal_cancel_bid` / `seal_cancel_ask`）。
- **v0.4 QR Alpha Lab 进阶（[bridge/tickatlas_bridge/alpha/](bridge/tickatlas_bridge/alpha/)）**
  - **五种计算网格**：同一套严格因果公式引擎原生支持 **`1s` / `500ms` / `100ms` / `event_bar` / `volume_bar`**，并保留尾部扰动未来函数自动检测。
  - **真实 L3 FIFO 队列 Maker 成交模拟器**：对每次触发信号在真实挂单簿中插入模拟被动限价单，精确跟踪其前置所有真实委托的成交与撤单消耗，并列输出 **Taker 扣点差 Exec vs Maker 排队净收益、队列成交率、平均等待毫秒、平均队前手数、1s/5s 逆向选择**。
  - **跨日/多股批量回测引擎（ICIR）**：自动在多个交易日/标的会话上批量评估同一公式，输出跨日均值 **RankIC、ICIR、T-Stat、累计 Taker vs Maker 收益曲线**，点击全局跨日最惨打脸案例自动切换会话并直达微观现场。
  - **双因子 A/B 正交对比 & 生产代码导出**：一键计算 Spearman 相关性、OLS 正交残差增量 IC（`A ⊥ B`、`B ⊥ A`）与等权组合 IC，并一键导出可直接落盘运行的 **Polars / NumPy `.py` 因子模块**。
- **v0.5 桌面级交互流畅度与无损微观解剖（[src/](src/)）**
  - **60fps WebGL2 UV 拖拽/缩放零延迟预览**：拖拽平移与滚轮缩放时直接在 GPU Fragment Shader 变换 `u_uvTransform` 实时跟手，同时节流拉取精确高密瓦片。
  - **委托档位阶梯 & 队前排队消耗副轨**：选中任意委托后，主图下方同步展开其 `买1↔买2↔买3` 实时档位阶梯与精确 FIFO 队前剩余手数消耗曲线。
  - **单价位无损差分展开带**：点击右侧盘口任意价格，展开该价位在视口内的 `+ADD`（向上）/ `-FILL`（实心向下）/ `-CANCEL`（空心向下）差分柱及累计挂单余量轮廓。
- **v0.6 同源引擎盘中多股实时监控（[bridge/tickatlas_bridge/live/](bridge/tickatlas_bridge/live/)）**
  - 复用同一套 Rust `L3OrderBook` 状态机，同时驱动多只 A 股（`000001.SZ`、`688981.SH`、`300750.SZ`、`600519.SH`）实时 L3 盘口流与 WebSocket `/ws/live` 推送。
  - 内置实时微观异动告警总线（`ICEBERG_ABSORB`、`SPOOF_CANCEL`、`FAR_MM_PULL`、`LIMIT_SEAL_PULL`）与外部实时行情网关推流接口 `POST /api/live/ingest`；点击任意监控卡片或告警条一键转入完整 L3 盘口复盘。

## 快速启动

环境要求：Node.js 22.18+、`uv`（Python 3.11+）、Rust (`cargo`)。

```sh
# 1. 安装依赖并编译 Native Rust L3 核心库
npm ci
npm run build:rust
cd bridge && uv sync --extra dev && cd ..

# 2. 一键同时启动本地 Rust/DuckDB Bridge (127.0.0.1:8765) 与前端工作台 (127.0.0.1:5186)
npm run dev
```

打开 `http://127.0.0.1:5186`，支持顶部一键在 **「盘后研究」** 与 **「盘中监控」** 模式间切换。

## Jupyter / Python 实时联动示例

在 Bridge 运行期间，运行 [examples/jupyter_quickstart.py](examples/jupyter_quickstart.py)：

```sh
cd bridge && uv run python ../examples/jupyter_quickstart.py
```

```python
import tickatlas_bridge as ta

client = ta.connect("http://127.0.0.1:8765")
session = client.load_dual_csv("000001_orders.csv", "000001_trades.csv", exchange="szse")

# 1. 推送外部回测/ML 因子（DuckDB ASOF JOIN 因果对齐 + L3 Maker 排队模拟）
res = session.push_factor("my_alpha", timestamps=df["time"], values=df["score"], render="subchart")
print(res["diagnostics"]["maker"])

# 2. 跨日批量回测 ICIR
batch = client.batch_alpha("ofi_1 / (ask1_qty + bid1_qty + 1.0)", name="OFI_Norm", grid="500ms")
print(batch["aggregate"])

# 3. 叠加策略成交回报，计算相对中价滑点
session.push_fills([{"time": "09:48:15", "side": "S", "price": 25.37, "qty": 500, "label": "Entry"}])
```

## 验证、单测与百万级压测

```sh
npm run check       # TypeScript 严格类型检查
npm run build       # 前端生产构建
npm run test:all    # 前端 12 项单测 + Python/Rust Bridge 端到端全功能单测
npm run bench:rust  # 100 万事件 Rust L3 重放 + 100ms Alpha + Maker 模拟 + 缓存热加载压测
```
