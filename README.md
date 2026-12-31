<div align="center">
  <img src="public/mark.svg" width="56" height="56" alt="TickAtlas logo" />
  <h1>TickAtlas</h1>
  <p>
    <strong>End-to-End Multi-Market Level-2 / L3 Order Book Microstructure &amp; QR Alpha Research System</strong><br />
    开箱直连真实 <strong>NASDAQ TotalView-ITCH (LOBSTER)</strong> 与 <strong>CME Globex 期货 (ES / GC MBO)</strong> 逐笔 L3 数据，深度适配 <strong>中国 A 股深/沪双表 CSV &amp; Parquet</strong>（含创业板/科创板 ±2% 价格笼子暂存队列），集 Rust L3 撮合引擎、多网格因果 Alpha 沙盒、真实 FIFO Maker 模拟与盘中同源实时监控于一体的量化研究工作台
  </p>

  <p>
    <a href="https://github.com/Gainlos/TickAtlas/releases/latest"><img src="https://img.shields.io/github/v/release/Gainlos/TickAtlas?color=2563eb&style=flat-square" alt="Latest Release" /></a>
    <a href="https://github.com/Gainlos/TickAtlas/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/Gainlos/TickAtlas/ci.yml?branch=main&style=flat-square&label=CI" alt="CI Status" /></a>
    <a href="LICENSE"><img src="https://img.shields.io/github/license/Gainlos/TickAtlas?color=10b981&style=flat-square" alt="MIT License" /></a>
    <img src="https://img.shields.io/badge/Rust-L3%20Core-f43f5e?style=flat-square&logo=rust&logoColor=white" alt="Rust L3 Core" />
    <img src="https://img.shields.io/badge/DuckDB-Vectorized%20SQL-fbbf24?style=flat-square&logo=duckdb&logoColor=black" alt="DuckDB" />
    <img src="https://img.shields.io/badge/WebGL2-RG8%20Heatmap-a855f7?style=flat-square&logo=webgl&logoColor=white" alt="WebGL2 RG8" />
    <img src="https://img.shields.io/badge/Python-3.11%2B-38bdf8?style=flat-square&logo=python&logoColor=white" alt="Python 3.11+" />
  </p>

  <p>
    <a href="#-quick-start">Quick Start</a> ·
    <a href="docs/DATA_SOURCES.md">Free Data Sources</a> ·
    <a href="#-architecture">Architecture</a> ·
    <a href="#-benchmarks">Benchmarks</a> ·
    <a href="#-qr-alpha-lab--jupyter-sdk">QR Alpha Lab &amp; SDK</a> ·
    <a href="#-multi-market-data-adapters">Data Adapters</a> ·
    <a href="CHANGELOG.md">Changelog</a>
  </p>
</div>

---

![TickAtlas v0.7 Research Workbench — Genuine NASDAQ TotalView-ITCH L3 (AAPL 2012-06-21, 404,821 events), WebGL2 RG8 Heatmap, Synced CVD & Real L3 FIFO Queue Bricks DOM](docs/workbench.png)

## Why TickAtlas?

Quant researchers (QRs) working on **exchange-native Level-2 / Level-3 order-by-order data** (**NASDAQ TotalView-ITCH / LOBSTER** & **China A-share SZSE `ApplSeqNum` / SSE `BizIndex`** dual-table CSV/Parquet) routinely suffer from a fractured workflow:

- Raw exchange tick dumps require error-prone protocol-specific order book reconstruction (NASDAQ hidden Type 5 iceberg executions & `_10` boundary truncation without crossed-book drift; A-share call auctions, SSE immediate fills without resting order rows, SZSE cancellations inside the trade table, lunch-break time folding, `±10% / ±20%` price limits).
- Backtest frameworks report aggregate IC/PnL, but give zero microstructure visibility into **why** an alpha failed at `10:15:30.230` (was it spoofing, hidden iceberg absorption, queue starvation, or far-depth MM pull?).
- Evaluating whether a signal actually survives **real L3 FIFO queue execution (Maker) vs. crossing the spread (Taker)** usually requires rewriting research code in a separate simulator.

**TickAtlas** unifies the entire pipeline—booting out-of-the-box on **100% genuine, verifiable NASDAQ TotalView-ITCH L3 data (`AAPL`, `AMZN`, `MSFT`, `INTC`, `GOOG` — >2.1M real L3 events)** while natively ingesting local A-share SZSE/SSE CSV & Parquet repositories—on a single local **Rust + DuckDB + WebGL2** stack.

---

## Showcase

| Alpha Lab · L3 Maker Sim · Single-Price Delta Strip | v0.7 Intraday Regimes &amp; 5×5 Parameter Sensitivity Heatmap | v0.7 Live Multi-Symbol NASDAQ L3 Monitor &amp; Alert Bus |
| :---: | :---: | :---: |
| ![Alpha Lab, L3 Maker Queue Simulator & Single-Price Lossless Delta Strip](docs/alpha_lab.png) | ![v0.7 Intraday Regimes & 5x5 Parameter Sensitivity Anti-Overfitting Heatmap](docs/sensitivity_v07.png) | ![v0.7 Real NASDAQ AAPL/AMZN/MSFT/INTC Live L3 Monitor & ITCH Type 5 Alert Bus](docs/live_monitor.png) |

---

## Key Capabilities

### 1. Genuine NASDAQ L3 Default Data, Multi-Market Calendar & Native Rust Query Core (`v0.7`)
- **Official LOBSTER NASDAQ TotalView-ITCH L3 Integration**: Boots directly into real exchange-native **`AAPL`** (`2012-06-21`, 404,821 L3 events) with one-click switching across **`AAPL`, `AMZN`, `MSFT`, `INTC`, `GOOG`** (>2.1M real L3 events cached locally in `bridge/cache/lobster/`). Native Rust `ta_normalize_lobster` performs opening-book `orderbook_10` attribution, preserves real **Type 5 hidden iceberg fills**, and eliminates LOBSTER `_10` boundary crossing (`0` crossed ticks across the full 6.5-hour session).
- **Multi-Market Calendar Architecture**: Seamlessly switches clocks, currencies, fee models, and session regimes between **`US_NASDAQ`** (`09:30–16:00 EST` continuous 6.5h, `$`, no price limits, `0.3bp/side`) and **`CN_ASHARE`** (`09:15–15:00 CST` lunch-folded, `¥`, `±10%/±20%` limits, `5bp` stamp + `1.5bp` commission).
- **Zero-Dependency Rust `cdylib` (`libtickatlas_core`)**: Flat Arena memory layout + intrusive doubly-linked FIFO order queues + dual-tier checkpoints (L2 stride 256 / L3 stride 4,096) + simultaneous **1s & 100ms** feature primitives — **plus zero-copy native Rust L3 DOM reconstruction (`ta_reconstruct_book_l3`), 1s pyramid merger + WebGL2 RG8 encoder (`ta_pyramid_frame_rg8`), and Rust Maker v2 execution simulator (`ta_simulate_maker_v2`)**.
- **DuckDB Vectorized SQL Ingestion & Zero-Copy `mmap` Cache**: Time parsing, side/action normalization, and `UNION ALL` merge-sort run inside DuckDB C++ SIMD; cold builds automatically persist SHA-256 fingerprinted `mmap_npy_v1` + `primitives_1s.parquet` caches (**48.6 ms** warm reload on 1,000,000 events!).
- **Full A-Share & Local Catalog Support**: Native support for **SZSE** (`ApplSeqNum`, `ExecType='4'` cancel-in-trade, market/best-own orders), **SSE** (`BizIndex` + legacy dual-table, `OrderType='D'`, missing aggressive order tolerance), **L2 10-level MBP Snapshots**, and recursive local CSV/Parquet folder scanning.

### 2. QR Alpha Lab, A-Share Execution Reality & Overfitting Diagnostics (`v0.4` + `v0.7`)
- **5 Strictly Causal Evaluation Grids**: Run the exact same Python/NumPy formula across **`1s`**, **`500ms`**, **`100ms`**, **`event_bar`**, and **`volume_bar`**, with automatic **tail-truncation lookahead leakage detection**.
- **Rust Real L3 FIFO Maker v2 Simulator (A-Share Reality)**: Models **A-share fees (5bps sell stamp duty + commission) / ETF / zero-fee presets**, 100-share lot sizing, **Cancel-Race latency (`cancel_latency_ms`)**, and **Maker-to-Taker Timeout Chase (`chase_on_timeout`)** alongside exact FIFO queue wait, fill rate, and **1s / 5s Adverse Selection**.
- **Intraday Regime Attribution & 5×5 Parameter Sensitivity Heatmap**: Decomposes Alpha IC & PnL across 4 A-share intraday sessions (`09:30–10:00`, `10:00–11:30`, `13:00–14:30`, `14:30–14:57`) + High/Low volatility splits, and scans a clickable **5×5 `window × threshold` stability matrix** with automated plateau vs. overfit-spike scoring.
- **Cross-Day / Multi-Symbol Batch Runner & Factor A/B**: Computes cross-session mean **RankIC, ICIR, T-Stat**, cumulative Taker vs. Maker PnL curves, clickable global cross-session Hit/Miss cases, OLS orthogonalized residual IC (`A ⊥ B`, `B ⊥ A`), and standalone **Polars / NumPy** `.py` code export.

### 3. Desktop-Fluid WebGL2 Visual Forensics (`v0.5` + `v0.7`)
- **True 60fps L3 Hover Streaming & 3-Tier Dirty-Flag Rendering**: Dynamic-window **WebGL2 RG8 texture + Fragment Shader LUT + real-time Gamma** + 2D vector overlay + independent HUD crosshair layer (`0` WebGL redraws on hover, `0% GPU` when idle), backed by in-flight coalescing L3 DOM hover powered by native Rust.
- **60fps WebGL2 UV Drag & Wheel Preview**: Instant GPU `u_uvTransform` preview during panning/zooming while sharp high-density frames stream in smoothly.
- **3 Clocks & 3 Faithful Aggregation Modes**: Switch seamlessly between **Physical / Event (`SeqNum`) / Volume** clocks and **TW-Avg / Max (anti-spoofing) / Last** heatmap modes, paired with **M4 price extremum preservation** and **`>Ask10 / <Bid10` Far-Depth Overflow Radar Bands**.
- **Lossless Microstructure Anatomy**:
  - **L3 Queue Bricks + Dashed Ghost Shadow DOM**: Inspect individual FIFO orders and exact frame-over-frame deltas per price level.
  - **Order Rank Step & Queue-Ahead Consumption Sub-Track**: Track a selected order's live rank transitions (`Bid1 ↔ Bid2 ↔ Bid3`) and shrinking queue-ahead lots.
  - **Single-Price Lossless Diverging Delta Strip**: Click any price in the DOM to expand `+ADD` (upward), `-FILL` (solid downward), `-CANCEL` (hollow downward), and cumulative resting volume contour.

### 4. Same-Engine Live Multi-Symbol Monitor (`v0.6` + `v0.7`)
- **Zero Research-to-Live Skew on Real NASDAQ Feeds**: Drives 4 concurrent real NASDAQ TotalView-ITCH L3 streams (**`AAPL`, `AMZN`, `MSFT`, `INTC`** — 2012-06-21) using the exact same Rust `L3OrderBook` state machine over WebSocket `/ws/live`.
- **Real-Time Microstructure Alert Bus**: Continuously detects genuine **NASDAQ Type 5 hidden iceberg fills (`ICEBERG_ABSORB`)**, `SPOOF_CANCEL`, `FAR_MM_PULL`, and (for A-share feeds) `LIMIT_SEAL_PULL`—plus external gateway ingestion via `POST /api/live/ingest`.
- **One-Click Live → Forensics Jump**: Click any live stock card or alert entry to open its full historical L3 session directly in the Research Workbench.

---

## Architecture

```mermaid
flowchart LR
  subgraph Data["Data Sources"]
    A1["SZSE / SSE Dual CSV"]
    A2["Parquet / Folder Catalog"]
    A3["L2 MBP 10-Level Snapshot"]
    A4["Live Feed / Gateway Webhook"]
  end

  subgraph Bridge["Local Python + DuckDB + Rust Bridge (127.0.0.1:8765)"]
    B1["DuckDB Vectorized SQL Ingestion"]
    B2["SHA-256 Fingerprinted Cache (.npz + Parquet)"]
    B3["Native Rust L3 Core (libtickatlas_core)\nFlat Arena · FIFO · Dual Checkpoints · 1s/100ms"]
    B4["QR Alpha Engine\n5 Grids · Lookahead Check · L3 Maker Sim · Batch ICIR"]
    B5["LiveMonitorHub\nSame Rust L3 Engine · Alert Bus · /ws/live"]
  end

  subgraph Clients["Research Clients"]
    C1["WebGL2 Workbench (127.0.0.1:5186)\nRG8 Heatmap · L3 Bricks · Delta Strip · Live Monitor"]
    C2["Jupyter / Python SDK\nASOF Factor Push · Fill Attribution · Batch API"]
  end

  A1 & A2 --> B1 --> B3
  A3 --> B3
  B3 <--> B2
  B3 --> B4
  A4 --> B5
  B3 -. "Shared Rust Struct" .-> B5
  B3 & B4 & B5 <--> C1
  B4 <--> C2
```

---

## Benchmarks

Measured with [bridge/scripts/benchmark_rust.py](bridge/scripts/benchmark_rust.py) (`npm run bench:rust`) on **Apple Silicon (macOS arm64, Python 3.14.4, Rust 1.100.0 release LTO)** over a **1,000,000-event** L3 order-by-order stream:

| Operation (1,000,000 Events) | v0.6.0 | **v0.7.0** | Throughput / Speedup |
| :--- | ---: | ---: | :--- |
| **Rust L3 Full Replay + Dual Checkpoints + 1s & 100ms Primitives** | 954.8 ms | **788.3 ms** | **1,268,483 events/s** (`libtickatlas_core`) |
| **Warm Disk Cache Reload (`mmap_npy_v1` + Parquet View)** | 383.4 ms | **48.6 ms** | **7.9× faster** (zero-copy OS `mmap`) |
| **Viewport Frame Build — Full-Day 4h (RG8 Heatmap + M4)** | 355.6 ms | **9.05 ms** (p50) | **39.3× faster** (native Rust RG8 encoder) |
| **Viewport Frame Build — 15-min Window** | 30.9 ms | **3.53 ms** (p50) | **8.8× faster** (3.72 ms p95) |
| **Viewport Frame Build — 1-sec Window** | 4.21 ms | **3.82 ms** (p50) | 4.56 ms (p95) |
| **Exact L3 FIFO Queue Snapshot (`book_l3_at`)** | 83.2 ms | **6.80 ms** (p50) | **12.2× faster** (native Rust L3 query) |
| **100ms Grid Alpha Eval + Lookahead Causality Check** | 2.8 ms | **2.2 ms** | **153,050 bars** vectorized NumPy |
| **Full Diagnostics + Regimes + Rust Maker v2 (Fees + Chase)** | — | **197.0 ms** | Includes latency decay `+0ms → +3s` |

---

## Quick Start

### Prerequisites
- **Node.js** `>= 22.18`
- **Python** `>= 3.11` with **[uv](https://docs.astral.sh/uv/)**
- **Rust toolchain** (`cargo` / `rustc`, **required** — run `npm run build:rust` to compile native `libtickatlas_core` for full L3 replay, event bars, and Maker v2 simulation)

### Install & Run

```bash
# 1. Clone repository
git clone https://github.com/Gainlos/TickAtlas.git
cd TickAtlas

# 2. Install frontend dependencies & build native Rust L3 core
npm ci
npm run build:rust

# 3. Install Python/DuckDB Bridge dependencies
cd bridge && uv sync --extra dev && cd ..

# 4. Start Bridge (127.0.0.1:8765) + WebGL2 Workbench (127.0.0.1:5186) together
npm run dev
```

Open **`http://127.0.0.1:5186`** in your browser:
- Boots directly into genuine **NASDAQ TotalView-ITCH L3 (`AAPL` 2012-06-21 · 404,821 real events)**, downloaded automatically on first launch and cached locally with `mmap_npy_v1` for instant reload.
- Click **`AMZN` / `MSFT` / `INTC` / `GOOG`** (NASDAQ L3) or **`ES期货` / `GC黄金`** (CME Globex L3 MBO) in the header for one-click real L3 switching, click **「导入 CSV / 目录」** to load local **China A-share SZSE/SSE dual CSV/Parquet** (see [docs/DATA_SOURCES.md](docs/DATA_SOURCES.md) for the free 1,000-day A-share Hugging Face replication guide!), LOBSTER, Databento MBO, or MBP snapshot datasets, or toggle **「盘中监控」** to stream 4 real NASDAQ L3 feeds through the same Rust engine.

---

## Multi-Market Data Adapters

TickAtlas supports genuine US NASDAQ L3 & CME Globex Futures MBO out-of-the-box and automatically detects China A-share vendor column aliases (Wind / JoinQuant / RiceQuant / TongLian / Tushare / Exchange raw dumps) and price scaling (`1` yuan vs. `10000` fixed-point integers). For step-by-step free dataset replication instructions (including 1,000 trading days of free China A-share SZSE L3 Parquet data), see **[docs/DATA_SOURCES.md](docs/DATA_SOURCES.md)**.

| Format | Protocol / Mode | Order Book Fidelity | Highlights |
| :--- | :--- | :--- | :--- |
| **NASDAQ TotalView-ITCH (LOBSTER)** | `LOBSTER` (Default) | Full L3 FIFO + Hidden Icebergs | Built-in `AAPL`/`AMZN`/`MSFT`/`INTC`/`GOOG` fetcher, Rust `ta_normalize_lobster` no-cross boundary cleaner, Type 5 hidden fills, `09:30–16:00 EST` |
| **CME Globex / Databento MBO** | `CME_MBO` | Full L3 FIFO MBO (`A/M/C/F/T/R`) | Built-in `ES` (`$0.25` tick) & `GC` (`$0.10` tick) fetcher + universal Databento Parquet support, pre-slice FIFO book replay, NY RTH slices, `0.05bp/side` fee preset |
| **SZSE Dual-Table CSV / Parquet** | `SZSE` | Full L3 FIFO + True Aggressor | Unified `ApplSeqNum` / Wind `ex_order_id` merge, `ExecType='4'/'C'` cancel-in-trade, `'U'` best-own price snap, **ChiNext/STAR ±2% price-cage holding buffer**, `09:30–14:57` continuous default |
| **SSE Dual-Table CSV / Parquet** | `SSE` | Full L3 FIFO + True Aggressor | `BizIndex` & legacy schemas, `OrderType='D'`, immediate fill without resting order tolerance |
| **Single-Table MBO CSV** | `MBO` | Full L3 FIFO | Direct `(ts, order_id, kind, side, price, qty)` stream |
| **L2 MBP 10-Level Snapshot** | `MBP` | L2 10-Level Snapshots | `bid_px1..10`, `bid_vol1..10`, `ask_px1..10`, `ask_vol1..10`, total vol/turnover |

---

## QR Alpha Lab & Jupyter SDK

### Formula Sandbox Primitives
- **Read-only columns (`cols.*`)**: `mid`, `micro_price`, `weighted_mid`, `spread`, `rel_spread_bps`, `vwap`, `bar_vwap`, `twap`, `bid1_px`, `ask1_px`, `bid1_qty`, `ask1_qty`, `bid5_qty`, `ask5_qty`, `bid10_qty`, `ask10_qty`, `buy_vol`, `sell_vol`, `total_vol`, `big_buy_vol`, `big_sell_vol`, `cvd`, `add_bid_vol`, `add_ask_vol`, `cancel_bid_vol`, `cancel_ask_vol`, `cancel_vol`, `cancel_to_add_ratio`, `ofi_1`, `ofi_5`, `depth_imb_1`, `depth_imb_5`, `depth_imb_10`, `book_slope`, `absorb_ratio`, `realized_vol`, `trade_count`, `buy_trade_count`, `sell_trade_count`, `add_count`, `cancel_count`, `far_cancel_ask`, `far_cancel_bid`, `seal_cancel_bid`, `seal_cancel_ask`.
- **Strictly causal operators (`ops.*`)**: `rolling_sum`, `rolling_mean`, `rolling_max`, `rolling_min`, `rolling_std`, `diff`, `shift(x, k >= 0)`, `ema`, `zscore`, `clip`, `where`, `log1p`, `abs`, `sign`.

### Python / Jupyter Research Bridge

While the Bridge is running, connect directly from any notebook or script (see [examples/jupyter_quickstart.py](examples/jupyter_quickstart.py)):

```python
import tickatlas_bridge as ta

client = ta.connect("http://127.0.0.1:8765")
session = client.load_lobster("AAPL")  # or client.load_dual_csv("orders.csv", "trades.csv", exchange="szse")

# 1. Push external ML/backtest factor (DuckDB ASOF JOIN causal alignment + L3 Maker sim)
res = session.push_factor(
    name="LightGBM_Alpha_500ms",
    timestamps=df["time"],
    values=df["pred"],
    signals=df["signal"],
    render="subchart",
    direction=1,
)
print("Focus Horizon:", res["diagnostics"]["focusSummary"])
print("L3 Maker Queue Sim:", res["diagnostics"]["maker"])

# 2. Cross-stock / multi-day ICIR batch evaluation (defaults to real AAPL/AMZN/GOOG/INTC)
batch = client.batch_eval(
    code="alpha = ops.rolling_sum(cols.ofi_1, 5) / (cols.ask1_qty + cols.bid1_qty + 1.0)",
    name="OFI_500ms",
    grid="500ms",
)
print("Cross-Stock ICIR:", batch["aggregate"])

# 3. Push live/backtest strategy execution fills for microstructure slippage attribution
session.push_fills([
    {"time": "10:15:30", "side": "B", "price": 585.50, "qty": 100, "label": "Entry#1"},
])
```

### Key HTTP & WebSocket Endpoints

| Endpoint | Purpose |
| :--- | :--- |
| `POST /api/sessions/load-paths` / `load-upload` | Load SZSE/SSE dual CSV, Parquet, MBO, or MBP snapshot (with cache hit) |
| `POST /api/catalog/scan` | Scan local folder & auto-pair multi-stock CSV/Parquet datasets |
| `GET /api/sessions/{sid}/frame` | Compute RG8 heatmap + M4 + radar + subchart frame for any clock/agg |
| `GET /api/sessions/{sid}/book` | Exact L2 / L3 FIFO queue snapshot with ghost deltas |
| `GET /api/sessions/{sid}/price-strip` | Single-price lossless `+ADD / -FILL / -CANCEL` delta strip |
| `GET /api/sessions/{sid}/order/{oid}` | Order full lifecycle + continuous Rank & Queue-Ahead trajectory |
| `POST /api/sessions/{sid}/alpha/eval` | Evaluate multi-grid formula + lookahead check + Rust Maker v2 + regimes |
| `POST /api/sessions/{sid}/alpha/sensitivity` | Run 5×5 `window × threshold` anti-overfitting stability heatmap |
| `POST /api/sessions/{sid}/alpha/compare` | Factor A/B Spearman correlation & OLS orthogonalized residual IC |
| `GET /api/sessions/{sid}/alpha/{fid}/export` | Export standalone Polars / NumPy `.py` module |
| `POST /api/alpha/batch` | Cross-day / multi-symbol Batch ICIR runner + global Hit/Miss cases |
| `POST /api/live/ingest` & `WS /ws/live` | Push external real-time ticks & stream multi-symbol Rust L3 snapshots + alerts |

---

## Project Structure

```text
TickAtlas/
├── bridge/
│   ├── rust_core/                # Native Rust L3 core library (Flat Arena + FIFO + Checkpoints)
│   │   ├── Cargo.toml
│   │   └── src/lib.rs
│   ├── tickatlas_bridge/
│   │   ├── adapters/             # DuckDB SZSE/SSE dual CSV, MBP snapshot, local catalog
│   │   ├── engine/               # Rust ctypes FFI, OrderBook, Frame builder, NPZ+Parquet cache
│   │   ├── alpha/                # 5-grid builder, causal runtime, L3 Maker sim, Batch ICIR, A/B
│   │   ├── live/                 # Same-engine Rust L3 multi-symbol LiveMonitorHub + Alert Bus
│   │   └── server.py             # FastAPI REST + WebSocket server
│   ├── scripts/benchmark_rust.py # 1,000,000-event end-to-end Rust L3 benchmark
│   └── tests/test_bridge.py      # Full backend integration & equivalence tests
├── src/
│   ├── protocol/                 # Typed Bridge API & WebSocket client
│   ├── renderer/                 # WebGL2 RG8 heatmap (UV preview) & 2D/HUD/micro-track canvases
│   ├── ui/                       # L3 DOM, Alpha Diagnostics Lab, Batch ICIR, Live Monitor panels
│   └── main.ts                   # Workbench controller
├── examples/                     # Jupyter quickstart & sample CSV
├── docs/                         # Showcase screenshots
└── tests/                        # Frontend engine unit tests
```

---

## Development & Testing

```bash
npm run check       # TypeScript strict typecheck
npm run build       # Production frontend bundle
npm run build:rust  # Compile release native Rust L3 core
npm run test:all    # Run 12 frontend unit tests + 7 Rust/Python integration tests
npm run bench:rust  # Run 1,000,000-event Rust L3 + 100ms Alpha + cache benchmark
```

## License

Released under the [MIT License](LICENSE). Copyright © 2026 Gainlos.
