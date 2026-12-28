# Changelog

All notable changes to **TickAtlas** are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.7.0] - 2026-12-28

### Added
- **Genuine NASDAQ TotalView-ITCH Real L3 Default Data Source (LOBSTER)**: Replaced synthetic demo data on initial boot, header ticker bar, Cross-Stock Batch ICIR, and 4-Stock Live Monitor with official real exchange-native NASDAQ TotalView-ITCH L3 datasets (`AAPL`, `AMZN`, `MSFT`, `INTC`, `GOOG` — 2012-06-21, >2.1M real L3 events cached locally in `bridge/cache/lobster/`). Added `adapters/lobster.py`, `GET /api/datasets/lobster`, `POST /api/sessions/lobster`, and native Rust `ta_normalize_lobster` enforcing exact `orderbook_10` opening attribution, Type 5 hidden iceberg preservation, and zero crossed-book ticks across the full 6.5h trading day.
- **Multi-Market Calendar & Fee Architecture (`US_NASDAQ` + `CN_ASHARE`)**: Threaded `MarketCalendar` through Rust `ta_replay_batch`, `ta_live_apply`, Python `clock.py` / `frame.py` / `diagnostics.py`, and frontend WebGL2/Canvas/DOM UI so US continuous `09:30–16:00 EST` (`$`, `0.3bp/side`, no price limits, 4 US intraday regimes) and China A-share lunch-folded `09:15–15:00 CST` (`¥`, `±10%/±20%` limits, `5bp` stamp + `1.5bp` commission) work seamlessly side-by-side.
- **Native Rust Zero-Copy Query Core (`bridge/rust_core`)**: Added `ta_reconstruct_book_l3`, `ta_pyramid_frame_rg8`, and `ta_simulate_maker_v2` operating zero-copy directly over contiguous tape arrays:
  - 1,000,000-event full-day 4h frame build dropped from `355.6 ms` → **`9.05 ms`** (**39.3× speedup**);
  - 1,000,000-event random L3 FIFO book query dropped from `83.2 ms` → **`6.80 ms`** (**12.2× speedup**);
  - Full 1M-event Rust L3 replay reached **`788.3 ms`** (**1,268,483 events/s**).
- **Zero-Copy `mmap_npy_v1` Binary Cache**: Replaced `.npz` ZIP archiving with raw uncompressed `.npy` column directories loaded via OS `mmap_mode="r"` + DuckDB Parquet views, slashing 1M-event warm reload from `383.4 ms` → **`48.6 ms`** (**7.9× speedup**).
- **A-Share Realistic Execution Model (`Rust Maker v2`)**: Added configurable round-trip fee presets (A-share 5bps sell stamp duty + commission, ETF/no-stamp, zero-fee), 100-share lot sizing, **Cancel-Race latency (`cancel_latency_ms`)**, and **Maker-to-Taker Timeout Chase (`chase_on_timeout`)** reporting passive / cancel-race / chase / unfilled breakdowns and after-fee PnL.
- **Intraday Regime Attribution & 5×5 Parameter Sensitivity Heatmap**: Added 6-regime decomposition (`09:30–10:00`, `10:00–11:30`, `13:00–14:30`, `14:30–14:57`, High-Vol Top 30%, Low-Vol Bottom 70%) plus `POST /api/sessions/{sid}/alpha/sensitivity` scanning a clickable 5×5 `window × threshold` anti-overfitting stability grid with one-click parameter application.
- **True 60fps L3 DOM Hover Streaming**: Upgraded frontend hover pipeline from 35ms debounce timer to zero-lag in-flight coalescing backed by native Rust L3 queries.

## [0.6.0] - 2026-12-28

### Added
- **Native Rust L3 Core Library (`bridge/rust_core`)**: Zero-dependency `cdylib` (`libtickatlas_core`) built on a Flat Arena + intrusive doubly-linked FIFO queue, dual-tier checkpoints (L2 stride 256 / L3 stride 4,096), simultaneous 1s & 100ms feature primitives, and A-share limit-up/down seal-order cancellation tracking — reaching **1.05M events/s** full L3 replay on Apple Silicon.
- **DuckDB Vectorized SQL Ingestion & Fingerprinted Cache**: Replaced Python row parsing with vectorized DuckDB SQL ingestion for SZSE/SSE dual-table CSV & Parquet; added SHA-256 fingerprinted `.npz + primitives_1s.parquet` disk caching (**383 ms** warm reload on 1M events).
- **MBP Snapshot Adapter & Local Catalog Browser**: Added L2 10-level MBP snapshot ingestion (`adapters/mbp_snapshot.py`) and local directory/Parquet scanner (`adapters/catalog.py`) with automatic SZSE/SSE order+trade pairing.
- **Multi-Grid Alpha Runtime & L3 FIFO Maker Simulator**: Extended the strictly causal Alpha sandbox to `1s`, `500ms`, `100ms`, `event_bar`, and `volume_bar` grids with lookahead perturbation detection, a `seal_pull` template, Polars/NumPy `.py` code export, and a real L3 FIFO queue Maker fill simulator comparing **Taker Exec vs. Maker Net + 1s/5s Adverse Selection**.
- **Cross-Day Batch Runner (ICIR) & Factor A/B Comparison**: Added multi-session batch evaluation (`alpha/batch.py`) reporting mean RankIC, ICIR, T-Stat, cumulative Taker vs. Maker curves, and one-click cross-session global Hit/Miss drill-down, plus OLS orthogonalized residual IC A/B testing.
- **Desktop-Fluid Microstructure Visuals**: Added 60fps WebGL2 `u_uvTransform` drag/zoom preview, A-share `±10% / ±20%` limit-up/down lines, collapsible **Order Rank Step & Queue-Ahead Consumption** sub-track, and **Single-Price Lossless Diverging Delta Strip** (`+ADD / -FILL / -CANCEL`).
- **Same-Engine Live Multi-Symbol Monitor**: Added `bridge/tickatlas_bridge/live/stream.py`, WebSocket `/ws/live`, external webhook ingestion (`POST /api/live/ingest`), real-time microstructure Alert Bus (`ICEBERG_ABSORB`, `SPOOF_CANCEL`, `FAR_MM_PULL`, `LIMIT_SEAL_PULL`), and one-click jump from any live card or alert into full historical L3 forensics.
- **1M-Event Benchmark Suite & CI**: Added `bridge/scripts/benchmark_rust.py`, GitHub Actions CI, and MIT `LICENSE`.

### Removed
- Removed unused `v0.1.0` frontend files (`src/chart.ts`, `src/worker.ts`, `scripts/standalone.mjs`).

## [0.2.0] - 2026-12-28

### Added
- Local Python + DuckDB + FastAPI research bridge supporting A-share SZSE/SSE dual-table order+trade CSVs, call auctions (`09:15–09:25`, `14:57–15:00`), and exact aggressor inference.
- WebGL2 RG8 heatmap renderer + 3-tier dirty-flag canvas pipeline, Physical/Event/Volume clocks, TW-Avg/Max/Last aggregation modes, `>Ask10 / <Bid10` far-depth overflow radar bands, and L3 FIFO queue bricks DOM.
- Embedded causal Python/NumPy Alpha sandbox with lookahead check, external factor DuckDB `ASOF JOIN` sideloading, Jupyter/Python SDK (`tickatlas_bridge`), and execution latency decay diagnostics.

## [0.1.0] - 2026-12-26

### Added
- Initial pure-frontend TypeScript + Canvas 2D multi-scale Level-2 order book explorer with columnar typed arrays and single-file standalone HTML build.
