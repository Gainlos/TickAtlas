<div align="center">
  <img src="public/mark.svg" width="56" height="56" alt="TickAtlas logo" />
  <h1>TickAtlas</h1>
  <p>
    <strong>End-to-End A-Share Level-2 / L3 Order Book Microstructure &amp; QR Alpha Research System</strong><br />
    从 A 股深/沪双表逐笔 CSV 与 Parquet 数据源，直通 Rust L3 撮合引擎、多网格因果 Alpha 沙盒、真实 FIFO Maker 模拟与盘中同源实时监控的一体化量化研究工作台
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
    <a href="#-architecture">Architecture</a> ·
    <a href="#-benchmarks">Benchmarks</a> ·
    <a href="#-qr-alpha-lab--jupyter-sdk">QR Alpha Lab &amp; SDK</a> ·
    <a href="#-a-share-data-adapters">A-Share Data Adapters</a> ·
    <a href="CHANGELOG.md">Changelog</a>
  </p>
</div>

---

![TickAtlas v0.6 Research Workbench — WebGL2 RG8 Heatmap, Far-Depth Radar, Synced CVD & Real L3 FIFO Queue Bricks DOM](docs/workbench.png)

## Why TickAtlas?

Quant researchers (QRs) working on **China A-share Level-2 / Level-3 tick data** (SZSE `ApplSeqNum` & SSE `BizIndex` dual-table orders + trades) routinely suffer from a fractured workflow:

- Raw vendor CSV/Parquet files require error-prone exchange-specific order book reconstruction (call auctions, SSE immediate fills without resting order rows, SZSE cancellations inside the trade table, lunch-break time folding, `±10% / ±20%` price limits).
- Backtest frameworks report aggregate IC/PnL, but give zero microstructure visibility into **why** an alpha failed at `09:48:15.230` (was it spoofing, hidden iceberg absorption, queue starvation, or far-depth MM pull?).
- Evaluating whether a signal actually survives **real L3 FIFO queue execution (Maker) vs. crossing the spread (Taker)** usually requires rewriting research code in a separate simulator.

**TickAtlas** unifies the entire pipeline—from raw multi-hundred-MB CSV/Parquet ingestion to interactive WebGL2 order-book forensics, multi-grid causal Alpha diagnostics, real L3 Maker simulation, cross-day ICIR batching, and same-engine live monitoring—on a single local **Rust + DuckDB + WebGL2** stack.

---

## Showcase

| Alpha Diagnostics Lab · 500ms Grid · L3 FIFO Maker Sim · Single-Price Delta Strip | Same-Engine Rust L3 Live Multi-Symbol Monitor & Microstructure Alert Bus |
| :---: | :---: |
| ![Alpha Lab, L3 Maker Queue Simulator & Single-Price Lossless Delta Strip](docs/alpha_lab.png) | ![v0.6 Live Multi-Symbol Rust L3 Monitor & Real-Time Alert Bus](docs/live_monitor.png) |

---

## Key Capabilities

### 1. Native Rust L3 Core & A-Share Protocol Engine (`v0.3`)
- **Zero-Dependency Rust `cdylib` (`libtickatlas_core`)**: Flat Arena memory layout + intrusive doubly-linked FIFO order queues + dual-tier checkpoints (L2 stride 256 / L3 stride 4,096) + simultaneous **1s & 100ms** feature primitive generation, exposed to Python via zero-copy `extern "C"` / `ctypes`.
- **DuckDB Vectorized SQL Ingestion & Fingerprinted Cache**: Time parsing, side/action normalization, and `UNION ALL` merge-sort run inside DuckDB C++ SIMD; cold builds automatically persist SHA-256 fingerprinted `.npz + primitives_1s.parquet` caches for sub-second warm reloads.
- **Full A-Share Market Microstructure**: Native support for **SZSE** (`ApplSeqNum`, `ExecType='4'` cancel-in-trade, market/best-own orders), **SSE** (`BizIndex` + legacy dual-table, `OrderType='D'`, missing aggressive order tolerance), **L2 10-level MBP Snapshots**, `09:15–09:25` / `14:57–15:00` call auctions, `±10% / ±20%` limit-up/down reference lines, and limit-seal cancel acceleration (`seal_cancel_bid` / `seal_cancel_ask`).
- **Local Directory & Parquet Catalog Scanner**: One-click recursive scan over local folders with automatic SZSE/SSE order + trade file pairing.

### 2. QR Alpha Lab, L3 Maker Simulator & Cross-Day ICIR (`v0.4`)
- **5 Strictly Causal Evaluation Grids**: Run the exact same Python/NumPy formula across **`1s`**, **`500ms`**, **`100ms`**, **`event_bar`**, and **`volume_bar`**, with automatic **tail-truncation lookahead leakage detection**.
- **Real L3 FIFO Queue Maker Fill Simulator**: Injects simulated passive limit orders into the real L3 queue at every signal, tracks exact FIFO consumption/cancellations of every pre-existing order ahead, and compares **Taker Spread-Adjusted Exec vs. Maker Net PnL**, fill rate, average queue wait (ms), queue-ahead size, and **1s / 5s Adverse Selection**.
- **Cross-Day / Multi-Symbol Batch Runner**: Computes cross-session mean **RankIC, ICIR, T-Stat**, cumulative Taker vs. Maker PnL curves, and clickable **global cross-session Hit/Miss cases** that auto-switch sessions and jump straight to the exact microstructure scene.
- **Factor A/B Orthogonalization & Production Code Export**: Computes Spearman correlation, OLS orthogonalized residual IC (`A ⊥ B`, `B ⊥ A`), equal-weight combo RankIC, and exports standalone **Polars** or **NumPy** `.py` factor modules.

### 3. Desktop-Fluid WebGL2 Visual Forensics (`v0.5`)
- **3-Tier Dirty-Flag Rendering**: Dynamic-window **WebGL2 RG8 texture + Fragment Shader LUT + real-time Gamma** + 2D vector overlay + independent HUD crosshair layer (`0` WebGL redraws on hover, `0% GPU` when idle).
- **60fps WebGL2 UV Drag & Wheel Preview**: Instant GPU `u_uvTransform` preview during panning/zooming while sharp high-density frames stream in smoothly.
- **3 Clocks & 3 Faithful Aggregation Modes**: Switch seamlessly between **Physical / Event (`SeqNum`) / Volume** clocks and **TW-Avg / Max (anti-spoofing) / Last** heatmap modes, paired with **M4 price extremum preservation** and **`>Ask10 / <Bid10` Far-Depth Overflow Radar Bands**.
- **Lossless Microstructure Anatomy**:
  - **L3 Queue Bricks + Dashed Ghost Shadow DOM**: Inspect individual FIFO orders and exact frame-over-frame deltas per price level.
  - **Order Rank Step & Queue-Ahead Consumption Sub-Track**: Track a selected order's live rank transitions (`Bid1 ↔ Bid2 ↔ Bid3`) and shrinking queue-ahead lots.
  - **Single-Price Lossless Diverging Delta Strip**: Click any price in the DOM to expand `+ADD` (upward), `-FILL` (solid downward), `-CANCEL` (hollow downward), and cumulative resting volume contour.

### 4. Same-Engine Live Multi-Symbol Monitor (`v0.6`)
- **Zero Research-to-Live Skew**: Drives 4 concurrent A-share feeds (`000001.SZ`, `688981.SH`, `300750.SZ`, `600519.SH`) using the exact same Rust `L3OrderBook` state machine over WebSocket `/ws/live`.
- **Real-Time Microstructure Alert Bus**: Continuously detects `ICEBERG_ABSORB`, `SPOOF_CANCEL`, `FAR_MM_PULL`, and `LIMIT_SEAL_PULL`—plus external gateway ingestion via `POST /api/live/ingest`.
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

| Operation (1,000,000 Events) | Latency | Throughput / Notes |
| :--- | ---: | :--- |
| **Rust L3 Full Replay + Dual Checkpoints + 1s & 100ms Primitives** | **954.8 ms** | **1,047,301 events/s** (`libtickatlas_core`) |
| **Warm Disk Cache Reload (`.npz` + `primitives_1s.parquet`)** | **383.4 ms** | SHA-256 fingerprinted, zero-copy slice views |
| **100ms Grid Alpha Eval + Lookahead Causality Check** | **2.8 ms** | **153,050 bars** vectorized NumPy |
| **Full Diagnostics + Multi-Horizon + L3 Maker Queue Simulation** | **148.2 ms** | Includes latency decay `+0ms → +3s` |
| **Viewport Frame Build — 1-sec Window** | **4.21 ms** (p50) | 4.64 ms (p95) |
| **Viewport Frame Build — 60-sec Window** | **16.02 ms** (p50) | 16.50 ms (p95) |
| **Viewport Frame Build — 15-min Window** | **30.92 ms** (p50) | 44.69 ms (p95) |
| **Exact L3 FIFO Queue Snapshot (`book_l3_at`)** | **83.21 ms** (p50) | Full active FIFO order reconstruction |

---

## Quick Start

### Prerequisites
- **Node.js** `>= 22.18`
- **Python** `>= 3.11` with **[uv](https://docs.astral.sh/uv/)**
- **Rust toolchain** (`cargo` / `rustc`, optional—bridge gracefully falls back to Python if omitted, though Rust is strongly recommended for 1M+ event performance)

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
- Boots directly into an A-share SZSE dual-table session (`000001.SZ`) featuring realistic call auctions, 22-level depth, iceberg absorption, spoofing walls, far-depth MM pull, and TWAP/VWAP slicing.
- Switch to **「上交所示例」** (`688981.SH`), click **「导入 / 扫描目录」** to load your own CSV/Parquet files, or toggle **「盘中监控」** to start the 4-stock same-engine Rust L3 live stream.

---

## A-Share Data Adapters

TickAtlas automatically detects vendor column aliases (Wind / JoinQuant / RiceQuant / TongLian / Tushare / Exchange raw dumps) and price scaling (`1` yuan vs. `10000` fixed-point integers):

| Format | Protocol / Mode | Order Book Fidelity | Highlights |
| :--- | :--- | :--- | :--- |
| **SZSE Dual-Table CSV / Parquet** | `SZSE` | Full L3 FIFO + True Aggressor | Unified `ApplSeqNum` merge, `ExecType='4'` cancel-in-trade, market & best-own orders |
| **SSE Dual-Table CSV / Parquet** | `SSE` | Full L3 FIFO + True Aggressor | `BizIndex` & legacy schemas, `OrderType='D'`, immediate fill without resting order tolerance |
| **Single-Table MBO CSV** | `MBO` | Full L3 FIFO | Direct `(ts, order_id, kind, side, price, qty)` stream |
| **L2 MBP 10-Level Snapshot** | `MBP` | L2 10-Level Snapshots | `bid_px1..10`, `bid_vol1..10`, `ask_px1..10`, `ask_vol1..10`, total vol/turnover |

---

## QR Alpha Lab & Jupyter SDK

### Formula Sandbox Primitives
- **Read-only columns (`cols.*`)**: `mid`, `micro_price`, `spread`, `vwap`, `twap`, `bid1_px`, `ask1_px`, `bid1_qty`, `ask1_qty`, `bid5_qty`, `ask5_qty`, `buy_vol`, `sell_vol`, `total_vol`, `cvd`, `ofi_1`, `ofi_5`, `cancel_bid_vol`, `cancel_ask_vol`, `cancel_vol`, `depth_imb_1`, `depth_imb_5`, `depth_imb_10`, `absorb_ratio`, `far_cancel_ask`, `far_cancel_bid`, `seal_cancel_bid`, `seal_cancel_ask`.
- **Strictly causal operators (`ops.*`)**: `rolling_sum`, `rolling_mean`, `rolling_max`, `rolling_min`, `rolling_std`, `diff`, `shift(x, k >= 0)`, `ema`, `zscore`, `clip`, `where`, `log1p`, `abs`, `sign`.

### Python / Jupyter Research Bridge

While the Bridge is running, connect directly from any notebook or script (see [examples/jupyter_quickstart.py](examples/jupyter_quickstart.py)):

```python
import tickatlas_bridge as ta

client = ta.connect("http://127.0.0.1:8765")
session = client.load_dual_csv("000001_orders.csv", "000001_trades.csv", exchange="szse")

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

# 2. Cross-day / multi-symbol ICIR batch evaluation
batch = client.batch_alpha(
    code="alpha = ops.rolling_sum(cols.ofi_1, 5) / (cols.ask1_qty + cols.bid1_qty + 1.0)",
    name="OFI_500ms",
    grid="500ms",
)
print("Cross-Day ICIR:", batch["aggregate"])

# 3. Push live/backtest strategy execution fills for microstructure slippage attribution
session.push_fills([
    {"time": "09:48:15", "side": "S", "price": 25.37, "qty": 500, "label": "Entry#1"},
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
| `POST /api/sessions/{sid}/alpha/eval` | Evaluate multi-grid formula + lookahead check + L3 Maker simulation |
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
