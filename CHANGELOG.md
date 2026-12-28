# Changelog

All notable changes to **TickAtlas** are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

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
