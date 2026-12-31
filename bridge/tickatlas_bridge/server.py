"""FastAPI + WebSocket local research bridge server for TickAtlas v0.3–v0.6."""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
import tempfile
from typing import Any

from fastapi import FastAPI, File, Form, HTTPException, Query, UploadFile, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import uvicorn

from .adapters.catalog import scan_local_catalog
from .adapters.dual_csv import inspect_csv_headers
from .adapters.schema import KIND_ADD, KIND_CANCEL, KIND_FILL
from .alpha.diagnostics import diagnose_factor
from .alpha.grids import VALID_GRIDS
from .alpha.runtime import ALPHA_TEMPLATES
from .alpha.store import SessionStore
from .engine.clock import format_session_us, get_calendar
from .engine.frame import compute_frame
from .engine.rust_backend import is_rust_available
from .live.stream import LiveMonitorHub

app = FastAPI(title="TickAtlas Rust + DuckDB Research Bridge", version="0.9.0")
_DEFAULT_CORS_ORIGINS = [
    "http://127.0.0.1:5186",
    "http://localhost:5186",
    "http://127.0.0.1:8765",
    "http://localhost:8765",
]
_extra_origins = [o.strip() for o in os.environ.get("TICKATLAS_CORS_ORIGINS", "").split(",") if o.strip()]
app.add_middleware(
    CORSMiddleware,
    allow_origins=_DEFAULT_CORS_ORIGINS + _extra_origins,
    allow_credentials=False,
    allow_methods=["GET", "POST", "DELETE", "OPTIONS"],
    allow_headers=["Content-Type", "Authorization"],
)

store = SessionStore()
ws_clients: dict[str, set[WebSocket]] = {}
live_ws_clients: set[WebSocket] = set()


def _seed_default_alpha(sess: Any) -> None:
    if sess.factors or sess.tape.n < 200:
        return
    tpl = ALPHA_TEMPLATES["ofi_slope"]
    cal = get_calendar(sess.tape.calendar)
    try:
        store.eval_formula(
            sess.session_id,
            factor_id=tpl["id"],
            name=tpl["name"],
            code=tpl["code"],
            grid=tpl["grid"],
            render=tpl["render"],
            threshold=tpl["threshold"],
            signal_mode=tpl["signalMode"],
            direction=tpl["direction"],
            fee_bps=cal.default_taker_fee_bps,
            maker_fee_bps=cal.default_maker_fee_bps,
            taker_fee_bps=cal.default_taker_fee_bps,
            stamp_duty_bps=cal.default_stamp_duty_bps,
            sim_qty=cal.default_sim_qty,
        )
    except Exception:
        pass


async def _broadcast(session_id: str, payload: dict[str, Any]) -> None:
    peers = list(ws_clients.get(session_id, set()))
    for ws in peers:
        try:
            await ws.send_json(payload)
        except Exception:
            ws_clients.get(session_id, set()).discard(ws)


async def _broadcast_live(payload: dict[str, Any]) -> None:
    peers = list(live_ws_clients)
    for ws in peers:
        try:
            await ws.send_json(payload)
        except Exception:
            live_ws_clients.discard(ws)


live_hub = LiveMonitorHub(store.cache_dir, _broadcast_live)


# --- Request Models ---
class LobsterReq(BaseModel):
    symbol: str = "AAPL"


class BinanceReq(BaseModel):
    symbol: str = "BTCUSDT"
    date: str = "2025-01-01"
    startHour: int = 0
    endHour: int = 4
    market: str = "spot"


class CmeReq(BaseModel):
    symbol: str = "ES"
    startMin: int | None = None
    endMin: int | None = None


class DemoReq(BaseModel):
    exchange: str = "SZSE"
    density: str = "standard"


class InspectCsvReq(BaseModel):
    path: str


class CatalogScanReq(BaseModel):
    directory: str


class LoadPathsReq(BaseModel):
    orderCsv: str
    tradeCsv: str | None = None
    exchange: str = "auto"
    mode: str = "auto"  # "auto" | "dual" | "mbp" | "mbo" | "lobster" | "binance"
    symbol: str | None = None
    orderColMap: dict[str, str] | None = None
    tradeColMap: dict[str, str] | None = None
    priceScale: str | float = "auto"
    targetPriceScale: int | None = None
    prevClose: float | None = None
    datasetDate: str | None = None
    isSt: bool = False
    label: str | None = None
    startHour: int = 0
    endHour: int = 4
    market: str = "spot"
    startMin: int | None = None
    endMin: int | None = None
    tickSizeCents: int | None = None


class AlphaEvalReq(BaseModel):
    code: str
    name: str = "自定义 Alpha"
    factorId: str | None = None
    grid: str = "1s"
    render: str = "subchart"
    threshold: float = 2.0
    signalMode: str = "upper"
    direction: int = 1
    focusHorizon: int = 30
    latencyMs: int = 0
    feeBps: float | None = None
    makerFeeBps: float | None = None
    takerFeeBps: float | None = None
    stampDutyBps: float | None = None
    maxWaitMs: int = 10_000
    cancelLatencyMs: int = 20
    chaseOnTimeout: bool = False
    exitMode: str = "taker_sweep"
    exitMaxWaitMs: int = 5_000
    warmupExcludeS: int = 0
    benchmarkSessionId: str | None = None
    simQty: int | None = None


class AlphaSensitivityReq(BaseModel):
    code: str
    grid: str = "1s"
    threshold: float = 2.0
    signalMode: str = "upper"
    direction: int = 1
    focusHorizon: int = 30
    latencyMs: int = 0
    feeBps: float | None = None
    makerFeeBps: float | None = None
    takerFeeBps: float | None = None
    stampDutyBps: float | None = None
    maxWaitMs: int = 10_000
    cancelLatencyMs: int = 20
    chaseOnTimeout: bool = False
    exitMode: str = "taker_sweep"
    exitMaxWaitMs: int = 5_000
    warmupExcludeS: int = 0
    simQty: int | None = None


class AlphaPushReq(BaseModel):
    name: str
    timestamps: list[Any]
    values: list[float]
    signals: list[int] | None = None
    factorId: str | None = None
    grid: str = "1s"
    render: str = "subchart"
    threshold: float = 2.0
    signalMode: str = "symmetric"
    signalModeExt: str = "impulse"
    maxStalenessMs: int | None = None
    direction: int = 1
    focusHorizon: int = 30
    latencyMs: int = 0
    exitMode: str = "taker_sweep"
    warmupExcludeS: int = 0
    benchmarkSessionId: str | None = None


class AlphaSideloadPathReq(BaseModel):
    path: str
    timeCol: str | None = None
    valueCol: str | None = None
    signalCol: str | None = None
    name: str | None = None
    grid: str = "1s"
    render: str = "subchart"
    threshold: float = 2.0
    signalMode: str = "symmetric"
    signalModeExt: str = "impulse"
    maxStalenessMs: int | None = None
    direction: int = 1


class AlphaCompareReq(BaseModel):
    factorA: str
    factorB: str
    focusHorizon: int = 30
    latencyMs: int = 0


class BatchAlphaReq(BaseModel):
    sessionIds: list[str] | None = None
    code: str
    name: str = "跨日批量 Alpha"
    grid: str = "1s"
    threshold: float = 2.0
    signalMode: str = "upper"
    direction: int = 1
    focusHorizon: int = 30
    latencyMs: int = 0
    feeBps: float | None = None
    makerFeeBps: float | None = None
    takerFeeBps: float | None = None
    stampDutyBps: float | None = None
    maxWaitMs: int = 10_000
    cancelLatencyMs: int = 20
    chaseOnTimeout: bool = False
    exitMode: str = "taker_sweep"
    exitMaxWaitMs: int = 5_000
    warmupExcludeS: int = 0
    simQty: int | None = None
    oosSplitRatio: float | None = None
    oosSplitDate: str | None = None


class OfflinePanelReq(BaseModel):
    code: str
    name: str = "离线缓存 Panel 批量 Alpha"
    grid: str = "1s"
    threshold: float = 2.0
    signalMode: str = "upper"
    direction: int = 1
    focusHorizon: int = 30
    latencyMs: int = 0
    symbols: list[str] | None = None
    exchange: str | None = None
    dateFrom: str | None = None
    dateTo: str | None = None
    fingerprints: list[str] | None = None
    limit: int | None = None
    feeBps: float | None = None
    makerFeeBps: float | None = None
    takerFeeBps: float | None = None
    stampDutyBps: float | None = None
    maxWaitMs: int = 10_000
    cancelLatencyMs: int = 20
    chaseOnTimeout: bool = False
    exitMode: str = "taker_sweep"
    exitMaxWaitMs: int = 5_000
    warmupExcludeS: int = 0
    simQty: int | None = None
    oosSplitRatio: float | None = None
    oosSplitDate: str | None = None


class FillsPushReq(BaseModel):
    fills: list[dict[str, Any]]


class ActivateFactorReq(BaseModel):
    factorId: str | None = None


class LiveControlReq(BaseModel):
    speed: float | None = None


class LiveIngestReq(BaseModel):
    symbol: str
    exchange: str = "SZSE"
    name: str | None = None
    prevClose: float | None = None
    datasetDate: str = ""
    isSt: bool = False
    targetPriceScale: int | None = None
    events: list[dict[str, Any]]


class LiveAttachAlphaReq(BaseModel):
    name: str = "Live Alpha"
    code: str
    threshold: float = 2.0
    signalMode: str = "symmetric"
    direction: int = 1


# --- Core & Ingestion Endpoints ---
@app.get("/api/health")
def health() -> dict[str, Any]:
    return {
        "ok": True,
        "version": "0.9.0",
        "engine": "rust-l3-core" if is_rust_available() else "python-duckdb",
        "rustAccelerated": is_rust_available(),
        "defaultDataSource": "NASDAQ TotalView-ITCH (LOBSTER Real L3)",
        "sessions": len(store.sessions),
        "liveRunning": live_hub.running,
    }


@app.get("/api/datasets/lobster")
def list_lobster_datasets() -> dict[str, Any]:
    return {"datasets": store.list_lobster_catalog()}


@app.post("/api/sessions/lobster")
def load_lobster(req: LobsterReq) -> dict[str, Any]:
    try:
        return store.load_lobster(symbol=req.symbol).summary()
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.get("/api/datasets/cme")
def list_cme_datasets() -> dict[str, Any]:
    return {"datasets": store.list_cme_catalog()}


@app.post("/api/sessions/cme")
def load_cme(req: CmeReq) -> dict[str, Any]:
    try:
        return store.load_cme(symbol=req.symbol, start_min=req.startMin, end_min=req.endMin).summary()
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.get("/api/datasets/binance")
def list_binance_datasets() -> dict[str, Any]:
    return {"datasets": store.list_binance_catalog()}


@app.post("/api/sessions/binance")
def load_binance(req: BinanceReq) -> dict[str, Any]:
    try:
        return store.load_binance(
            symbol=req.symbol,
            date=req.date,
            start_hour=req.startHour,
            end_hour=req.endHour,
            market=req.market,
        ).summary()
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.get("/api/sessions")
def list_sessions() -> dict[str, Any]:
    return {"sessions": store.list_sessions()}


@app.post("/api/sessions/demo")
def load_demo(req: DemoReq) -> dict[str, Any]:
    try:
        return store.load_demo(exchange=req.exchange, density=req.density).summary()
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/api/catalog/scan")
def catalog_scan(req: CatalogScanReq) -> dict[str, Any]:
    try:
        return scan_local_catalog(req.directory)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/api/sessions/inspect-csv")
def inspect_csv(req: InspectCsvReq) -> dict[str, Any]:
    try:
        return inspect_csv_headers(req.path)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/api/sessions/load-paths")
def load_paths(req: LoadPathsReq) -> dict[str, Any]:
    try:
        ex_u = req.exchange.upper()
        if req.mode in ("cme", "cme_mbo", "databento", "databento_mbo") or ex_u in ("CME", "CME_MBO", "DATABENTO", "DATABENTO_MBO"):
            sess = store.load_cme_paths(
                req.orderCsv,
                symbol=req.symbol,
                start_min=req.startMin,
                end_min=req.endMin,
                dataset_date=req.datasetDate,
                tick_size_cents=req.tickSizeCents,
                target_price_scale=req.targetPriceScale,
                label=req.label,
            )
        elif req.mode == "binance" or ex_u in ("BINANCE", "BINANCE_FUTURES", "TARDIS"):
            sess = store.load_binance_paths(
                req.orderCsv,
                trades_path=req.tradeCsv or None,
                symbol=req.symbol,
                dataset_date=req.datasetDate,
                start_hour=req.startHour,
                end_hour=req.endHour,
                market=req.market,
                target_price_scale=req.targetPriceScale,
                label=req.label,
            )
        elif req.mode == "lobster" or ex_u in ("LOBSTER", "NASDAQ"):
            sess = store.load_lobster_paths(
                req.orderCsv,
                orderbook_csv=req.tradeCsv or None,
                symbol=req.symbol,
                dataset_date=req.datasetDate,
                label=req.label,
            )
        elif req.tradeCsv and req.mode != "mbp":
            sess = store.load_dual_csv(
                req.orderCsv,
                req.tradeCsv,
                exchange=req.exchange,
                symbol=req.symbol,
                order_col_map=req.orderColMap,
                trade_col_map=req.tradeColMap,
                price_scale=req.priceScale,
                target_price_scale=req.targetPriceScale,
                prev_close_yuan=req.prevClose,
                dataset_date=req.datasetDate,
                is_st=req.isSt,
                label=req.label,
            )
        elif req.mode == "mbp" or ex_u == "MBP":
            sess = store.load_mbp_snapshot(
                req.orderCsv,
                symbol=req.symbol,
                price_scale=req.priceScale,
                target_price_scale=req.targetPriceScale,
                prev_close_yuan=req.prevClose,
                dataset_date=req.datasetDate,
                label=req.label,
            )
        else:
            info = inspect_csv_headers(req.orderCsv)
            if info["guessedExchange"] == "cme_mbo":
                sess = store.load_cme_paths(
                    req.orderCsv,
                    symbol=req.symbol,
                    start_min=req.startMin,
                    end_min=req.endMin,
                    dataset_date=req.datasetDate,
                    tick_size_cents=req.tickSizeCents,
                    target_price_scale=req.targetPriceScale,
                    label=req.label,
                )
            elif info["guessedExchange"] == "binance":
                sess = store.load_binance_paths(
                    req.orderCsv,
                    trades_path=req.tradeCsv or None,
                    symbol=req.symbol,
                    dataset_date=req.datasetDate,
                    start_hour=req.startHour,
                    end_hour=req.endHour,
                    market=req.market,
                    target_price_scale=req.targetPriceScale,
                    label=req.label,
                )
            elif info["guessedExchange"] == "lobster":
                sess = store.load_lobster_paths(req.orderCsv, symbol=req.symbol, dataset_date=req.datasetDate, label=req.label)
            elif info["guessedExchange"] == "mbp":
                sess = store.load_mbp_snapshot(
                    req.orderCsv,
                    symbol=req.symbol,
                    price_scale=req.priceScale,
                    target_price_scale=req.targetPriceScale,
                    prev_close_yuan=req.prevClose,
                    dataset_date=req.datasetDate,
                    label=req.label,
                )
            else:
                sess = store.load_single_mbo(
                    req.orderCsv,
                    symbol=req.symbol,
                    target_price_scale=req.targetPriceScale,
                    prev_close_yuan=req.prevClose,
                    dataset_date=req.datasetDate,
                    label=req.label,
                )
        _seed_default_alpha(sess)
        return sess.summary()
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/api/sessions/load-upload")
async def load_upload(
    order_file: UploadFile = File(...),
    trade_file: UploadFile | None = File(None),
    exchange: str = Form("auto"),
    symbol: str | None = Form(None),
    prev_close: float | None = Form(None),
    target_price_scale: int | None = Form(None),
) -> dict[str, Any]:
    tmp_dir = Path(tempfile.mkdtemp(prefix="tickatlas_upload_"))
    order_path = tmp_dir / (order_file.filename or "orders.csv")
    order_path.write_bytes(await order_file.read())
    trade_path: Path | None = None
    if trade_file is not None:
        trade_path = tmp_dir / (trade_file.filename or "trades.csv")
        trade_path.write_bytes(await trade_file.read())

    def _run_upload() -> dict[str, Any]:
        ex_u = exchange.upper()
        if ex_u in ("LOBSTER", "NASDAQ"):
            sess = store.load_lobster_paths(str(order_path), orderbook_csv=str(trade_path) if trade_path else None, symbol=symbol or None)
        elif trade_path is not None:
            sess = store.load_dual_csv(
                str(order_path),
                str(trade_path),
                exchange=exchange,
                symbol=symbol or None,
                prev_close_yuan=prev_close,
                target_price_scale=target_price_scale,
            )
        elif ex_u == "MBP":
            sess = store.load_mbp_snapshot(
                str(order_path),
                symbol=symbol or None,
                prev_close_yuan=prev_close,
                target_price_scale=target_price_scale,
            )
        else:
            guessed = inspect_csv_headers(str(order_path))["guessedExchange"]
            if guessed == "lobster":
                sess = store.load_lobster_paths(str(order_path), symbol=symbol or None)
            elif guessed == "mbp":
                sess = store.load_mbp_snapshot(
                    str(order_path),
                    symbol=symbol or None,
                    prev_close_yuan=prev_close,
                    target_price_scale=target_price_scale,
                )
            else:
                sess = store.load_single_mbo(
                    str(order_path),
                    symbol=symbol or None,
                    prev_close_yuan=prev_close,
                    target_price_scale=target_price_scale,
                )
        _seed_default_alpha(sess)
        return sess.summary()

    try:
        return await asyncio.to_thread(_run_upload)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.get("/api/sessions/{sid}/summary")
def session_summary(sid: str) -> dict[str, Any]:
    try:
        return store.get(sid).summary()
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.get("/api/sessions/{sid}/frame")
def get_frame(
    sid: str,
    clock: str = Query("physical"),
    start: float | None = Query(None),
    end: float | None = Query(None),
    agg: str = Query("tw_avg"),
    max_cols: int = Query(600),
    focus_order_id: int | None = Query(None),
    color_max_qty: float | None = Query(None),
) -> dict[str, Any]:
    try:
        sess = store.get(sid)
        return compute_frame(
            sess.tape,
            clock=clock,
            start=start,
            end=end,
            agg=agg,
            max_cols=max_cols,
            focus_order_id=focus_order_id,
            color_scale_max_qty=color_max_qty,
            alpha_series=sess.active_factor_payload(),
        )
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.get("/api/sessions/{sid}/book")
def get_book(
    sid: str,
    event_idx: int | None = Query(None),
    ts_us: int | None = Query(None),
    prev_event_idx: int | None = Query(None),
    l3: bool = Query(True),
) -> dict[str, Any]:
    try:
        sess = store.get(sid)
        tape = sess.tape
        if event_idx is None:
            event_idx = max(0, tape.after(ts_us) - 1) if ts_us is not None else max(0, tape.n - 1)
        if prev_event_idx is None:
            prev_event_idx = max(0, event_idx - 25)
        use_l3 = l3 and tape.capabilities.has_order_lifecycle
        res = tape.book_l3_at(event_idx, prev_event_idx=prev_event_idx, max_bricks_per_level=16 if use_l3 else 1)
        if sess.active_factor_id and sess.active_factor_id in sess.factors:
            f = sess.factors[sess.active_factor_id]
            pos = int(f.ts_us.searchsorted(res["tsUs"], side="right")) - 1
            if pos >= 0:
                v = float(f.values[pos])
                res["alphaReadout"] = {
                    "name": f.name,
                    "grid": f.grid,
                    "value": round(v, 4) if v == v else None,
                    "signal": int(f.signals[pos]),
                }
            else:
                res["alphaReadout"] = None
        else:
            res["alphaReadout"] = None
        return res
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.get("/api/sessions/{sid}/price-strip")
def get_price_strip(
    sid: str,
    tick: int = Query(...),
    start_us: int = Query(...),
    end_us: int = Query(...),
    max_bins: int = Query(240),
) -> dict[str, Any]:
    try:
        return store.get(sid).tape.price_delta_strip(tick=tick, start_us=start_us, end_us=end_us, max_bins=max_bins)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.get("/api/sessions/{sid}/events")
def get_events(
    sid: str,
    first: int = Query(0),
    stop: int | None = Query(None),
    filter_kind: str = Query("all"),
    page: int = Query(0),
    page_size: int = Query(15),
) -> dict[str, Any]:
    try:
        tape = store.get(sid).tape
        lo = max(0, min(tape.n, first))
        hi = tape.n if stop is None else max(lo, min(tape.n, stop))

        if filter_kind == "all":
            total = hi - lo
            end_i = hi - page * page_size
            start_i = max(lo, end_i - page_size)
            idxs = list(range(end_i - 1, start_i - 1, -1))
        else:
            if filter_kind == "big_add":
                arr = tape.big_adds
                sub = arr[int(arr.searchsorted(lo, side="left")) : int(arr.searchsorted(hi, side="left"))]
            elif filter_kind == "big_cancel":
                arr = tape.big_cancels
                sub = arr[int(arr.searchsorted(lo, side="left")) : int(arr.searchsorted(hi, side="left"))]
            elif filter_kind == "far_cancel":
                arr = tape.far_cancels
                sub = arr[int(arr.searchsorted(lo, side="left")) : int(arr.searchsorted(hi, side="left"))]
            else:
                kmap = {"add": KIND_ADD, "fill": KIND_FILL, "cancel": KIND_CANCEL}
                sub = (tape.kind[lo:hi] == kmap.get(filter_kind, KIND_FILL)).nonzero()[0] + lo
            total = len(sub)
            end_p = total - page * page_size
            start_p = max(0, end_p - page_size)
            idxs = [int(sub[j]) for j in range(end_p - 1, start_p - 1, -1)]

        px_scale = float(max(1, get_calendar(tape.calendar).price_scale))
        rows = []
        for idx in idxs:
            kd = int(tape.kind[idx])
            rows.append({
                "idx": idx,
                "tsUs": int(tape.ts_us[idx]),
                "timeStr": format_session_us(int(tape.ts_us[idx]), 6, calendar=tape.calendar),
                "orderId": int(tape.order_id[idx]),
                "buyId": int(tape.buy_id[idx]),
                "sellId": int(tape.sell_id[idx]),
                "kind": kd,
                "kindLabel": ("新增", "成交", "撤单")[kd],
                "side": int(tape.side[idx]),
                "aggressor": int(tape.aggressor[idx]),
                "price": int(tape.tick[idx]) / px_scale,
                "qty": int(tape.qty[idx]),
                "left": int(tape.order_left[idx]),
                "levelQty": max(0, int(tape.level_qty[idx])),
                "isFarCancel": bool(tape.is_far_cancel[idx]),
            })
        return {"total": total, "page": page, "pageSize": page_size, "rows": rows}
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.get("/api/sessions/{sid}/order/{oid}")
def get_order_lifecycle(sid: str, oid: int) -> dict[str, Any]:
    try:
        lc = store.get(sid).tape.order_lifecycle(oid)
        if lc is None:
            raise HTTPException(status_code=404, detail=f"未找到委托号 {oid}")
        return lc
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


# --- QR Alpha Runtime, A/B Compare, Export & Cross-Day Batch Endpoints ---
@app.get("/api/alpha/templates")
def get_alpha_templates() -> dict[str, Any]:
    return {
        "templates": ALPHA_TEMPLATES,
        "grids": list(VALID_GRIDS),
        "columns": [
            "mid", "micro_price", "weighted_mid", "spread", "rel_spread_bps", "vwap", "bar_vwap", "twap",
            "bid1_px", "ask1_px",
            "bid1_qty", "ask1_qty", "bid5_qty", "ask5_qty", "bid10_qty", "ask10_qty",
            "buy_vol", "sell_vol", "total_vol", "big_buy_vol", "big_sell_vol", "cvd",
            "add_bid_vol", "add_ask_vol", "cancel_bid_vol", "cancel_ask_vol", "cancel_vol", "cancel_to_add_ratio",
            "ofi_1", "ofi_5", "depth_imb_1", "depth_imb_5", "depth_imb_10", "book_slope",
            "absorb_ratio", "realized_vol",
            "trade_count", "buy_trade_count", "sell_trade_count", "add_count", "cancel_count",
            "far_cancel_ask", "far_cancel_bid", "seal_cancel_bid", "seal_cancel_ask",
        ],
        "ops": [
            "ops.rolling_sum(x, w)", "ops.rolling_mean(x, w)", "ops.rolling_std(x, w)",
            "ops.rolling_max(x, w)", "ops.rolling_min(x, w)", "ops.diff(x, lag)",
            "ops.shift(x, lag>=0)", "ops.ema(x, span)", "ops.zscore(x, w)", "ops.where(c, a, b)",
            "ops.log1p(x)", "ops.clip(x, lo, hi)",
        ],
    }


@app.post("/api/sessions/{sid}/alpha/eval")
async def eval_alpha(sid: str, req: AlphaEvalReq) -> dict[str, Any]:
    try:
        rec = await asyncio.to_thread(
            store.eval_formula,
            sid,
            code=req.code,
            name=req.name,
            factor_id=req.factorId,
            grid=req.grid,
            render=req.render,
            threshold=req.threshold,
            signal_mode=req.signalMode,
            direction=req.direction,
            focus_horizon=req.focusHorizon,
            latency_ms=req.latencyMs,
            fee_bps=req.feeBps,
            maker_fee_bps=req.makerFeeBps,
            taker_fee_bps=req.takerFeeBps,
            stamp_duty_bps=req.stampDutyBps,
            max_wait_ms=req.maxWaitMs,
            cancel_latency_ms=req.cancelLatencyMs,
            chase_on_timeout=req.chaseOnTimeout,
            exit_mode=req.exitMode,
            exit_max_wait_ms=req.exitMaxWaitMs,
            warmup_exclude_s=req.warmupExcludeS,
            benchmark_session_id=req.benchmarkSessionId,
            sim_qty=req.simQty,
        )
        meta = rec.to_meta()
        await _broadcast(sid, {"type": "factor_updated", "factor": meta, "activeFactorId": rec.id})
        return meta
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/api/sessions/{sid}/alpha/sensitivity")
def alpha_sensitivity(sid: str, req: AlphaSensitivityReq) -> dict[str, Any]:
    try:
        return store.sensitivity_2d(
            sid,
            code=req.code,
            grid=req.grid,
            threshold=req.threshold,
            signal_mode=req.signalMode,
            direction=req.direction,
            focus_horizon=req.focusHorizon,
            latency_ms=req.latencyMs,
            fee_bps=req.feeBps,
            maker_fee_bps=req.makerFeeBps,
            taker_fee_bps=req.takerFeeBps,
            stamp_duty_bps=req.stampDutyBps,
            max_wait_ms=req.maxWaitMs,
            cancel_latency_ms=req.cancelLatencyMs,
            chase_on_timeout=req.chaseOnTimeout,
            exit_mode=req.exitMode,
            exit_max_wait_ms=req.exitMaxWaitMs,
            warmup_exclude_s=req.warmupExcludeS,
            sim_qty=req.simQty,
        )
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/api/sessions/{sid}/alpha/push")
async def push_alpha(sid: str, req: AlphaPushReq) -> dict[str, Any]:
    try:
        rec = await asyncio.to_thread(
            store.register_external_factor,
            sid,
            name=req.name,
            timestamps=req.timestamps,
            values=req.values,
            signals=req.signals,
            factor_id=req.factorId,
            grid=req.grid,
            render=req.render,
            threshold=req.threshold,
            signal_mode=req.signalMode,
            signal_mode_ext=req.signalModeExt,
            max_staleness_ms=req.maxStalenessMs,
            direction=req.direction,
            provenance="python_sdk",
            focus_horizon=req.focusHorizon,
            latency_ms=req.latencyMs,
            exit_mode=req.exitMode,
            warmup_exclude_s=req.warmupExcludeS,
            benchmark_session_id=req.benchmarkSessionId,
        )
        meta = rec.to_meta()
        await _broadcast(sid, {"type": "factor_updated", "factor": meta, "activeFactorId": rec.id})
        return meta
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/api/sessions/{sid}/alpha/sideload-path")
async def sideload_alpha_path(sid: str, req: AlphaSideloadPathReq) -> dict[str, Any]:
    try:
        rec = await asyncio.to_thread(
            store.sideload_factor_file,
            sid,
            file_path=req.path,
            time_col=req.timeCol,
            value_col=req.valueCol,
            signal_col=req.signalCol,
            name=req.name,
            grid=req.grid,
            render=req.render,
            threshold=req.threshold,
            signal_mode=req.signalMode,
            signal_mode_ext=req.signalModeExt,
            max_staleness_ms=req.maxStalenessMs,
            direction=req.direction,
        )
        meta = rec.to_meta()
        await _broadcast(sid, {"type": "factor_updated", "factor": meta, "activeFactorId": rec.id})
        return meta
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/api/sessions/{sid}/alpha/sideload-upload")
async def sideload_alpha_upload(
    sid: str,
    file: UploadFile = File(...),
    name: str | None = Form(None),
    grid: str = Form("1s"),
    render: str = Form("subchart"),
    threshold: float = Form(2.0),
    direction: int = Form(1),
    max_staleness_ms: int | None = Form(None),
    signal_mode_ext: str = Form("impulse"),
) -> dict[str, Any]:
    tmp_dir = Path(tempfile.mkdtemp(prefix="tickatlas_factor_"))
    p = tmp_dir / (file.filename or "factor.csv")
    p.write_bytes(await file.read())
    try:
        rec = await asyncio.to_thread(
            store.sideload_factor_file,
            sid,
            file_path=str(p),
            name=name or None,
            grid=grid,
            render=render,
            threshold=threshold,
            signal_mode_ext=signal_mode_ext,
            max_staleness_ms=max_staleness_ms,
            direction=direction,
        )
        meta = rec.to_meta()
        await _broadcast(sid, {"type": "factor_updated", "factor": meta, "activeFactorId": rec.id})
        return meta
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/api/sessions/{sid}/alpha/activate")
async def activate_factor(sid: str, req: ActivateFactorReq) -> dict[str, Any]:
    try:
        sess = store.get(sid)
        if req.factorId and req.factorId not in sess.factors:
            raise HTTPException(status_code=404, detail="因子不存在")
        sess.active_factor_id = req.factorId
        await _broadcast(sid, {"type": "active_factor_changed", "activeFactorId": req.factorId})
        return {"activeFactorId": sess.active_factor_id}
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.post("/api/sessions/{sid}/alpha/compare")
def compare_alpha(sid: str, req: AlphaCompareReq) -> dict[str, Any]:
    try:
        return store.compare_factors(sid, req.factorA, req.factorB, focus_horizon=req.focusHorizon, latency_ms=req.latencyMs)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.get("/api/sessions/{sid}/alpha/{fid}/export")
def export_alpha(sid: str, fid: str, fmt: str = Query("polars")) -> dict[str, Any]:
    try:
        return store.export_factor(sid, fid, fmt=fmt)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.get("/api/sessions/{sid}/alpha/{fid}/diagnose")
def diagnose_alpha(
    sid: str,
    fid: str,
    focus_horizon: int = Query(30),
    latency_ms: int = Query(0),
    direction: int | None = Query(None),
    fee_bps: float | None = Query(None),
    maker_fee_bps: float | None = Query(None),
    taker_fee_bps: float | None = Query(None),
    stamp_duty_bps: float | None = Query(None),
    max_wait_ms: int = Query(10_000),
    cancel_latency_ms: int = Query(20),
    chase_on_timeout: bool = Query(False),
    exit_mode: str = Query("taker_sweep"),
    exit_max_wait_ms: int = Query(5_000),
    warmup_exclude_s: int = Query(0),
    benchmark_session_id: str | None = Query(None),
    sim_qty: int | None = Query(None),
) -> dict[str, Any]:
    try:
        sess = store.get(sid)
        if fid not in sess.factors:
            raise HTTPException(status_code=404, detail="因子不存在")
        rec = sess.factors[fid]
        d = rec.direction if direction is None else direction
        bm_tape = store.get(benchmark_session_id).tape if benchmark_session_id else None
        diag = diagnose_factor(
            sess.tape,
            rec.values,
            rec.signals,
            ts_us=rec.ts_us,
            is_continuous=rec.is_continuous,
            grid=rec.grid,
            bar_sec_approx=rec.bar_sec_approx,
            focus_horizon=focus_horizon,
            latency_ms=latency_ms,
            direction=d,
            fee_bps=fee_bps,
            maker_fee_bps=maker_fee_bps,
            taker_fee_bps=taker_fee_bps,
            stamp_duty_bps=stamp_duty_bps,
            max_wait_ms=max_wait_ms,
            cancel_latency_ms=cancel_latency_ms,
            chase_on_timeout=chase_on_timeout,
            exit_mode=exit_mode,
            exit_max_wait_ms=exit_max_wait_ms,
            warmup_exclude_s=warmup_exclude_s,
            benchmark_tape=bm_tape,
            sim_qty=sim_qty,
        )
        rec.diagnostics = diag
        return diag
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.delete("/api/sessions/{sid}/alpha/{fid}")
async def delete_alpha(sid: str, fid: str) -> dict[str, Any]:
    try:
        sess = store.get(sid)
        sess.factors.pop(fid, None)
        if sess.active_factor_id == fid:
            sess.active_factor_id = next(iter(sess.factors), None)
        await _broadcast(sid, {"type": "active_factor_changed", "activeFactorId": sess.active_factor_id})
        return {"ok": True, "activeFactorId": sess.active_factor_id}
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.post("/api/alpha/batch")
def batch_alpha_eval(req: BatchAlphaReq) -> dict[str, Any]:
    try:
        return store.batch_eval(
            session_ids=req.sessionIds,
            code=req.code,
            name=req.name,
            grid=req.grid,
            threshold=req.threshold,
            signal_mode=req.signalMode,
            direction=req.direction,
            focus_horizon=req.focusHorizon,
            latency_ms=req.latencyMs,
            fee_bps=req.feeBps,
            maker_fee_bps=req.makerFeeBps,
            taker_fee_bps=req.takerFeeBps,
            stamp_duty_bps=req.stampDutyBps,
            max_wait_ms=req.maxWaitMs,
            cancel_latency_ms=req.cancelLatencyMs,
            chase_on_timeout=req.chaseOnTimeout,
            exit_mode=req.exitMode,
            exit_max_wait_ms=req.exitMaxWaitMs,
            warmup_exclude_s=req.warmupExcludeS,
            sim_qty=req.simQty,
            oos_split_ratio=req.oosSplitRatio,
            oos_split_date=req.oosSplitDate,
        )
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.get("/api/cache/sessions")
def get_cached_sessions() -> dict[str, Any]:
    return {"sessions": store.list_cached_sessions()}


@app.post("/api/alpha/panel")
def offline_panel_eval(req: OfflinePanelReq) -> dict[str, Any]:
    try:
        return store.offline_panel(
            code=req.code,
            name=req.name,
            grid=req.grid,
            threshold=req.threshold,
            signal_mode=req.signalMode,
            direction=req.direction,
            focus_horizon=req.focusHorizon,
            latency_ms=req.latencyMs,
            symbols=req.symbols,
            exchange=req.exchange,
            date_from=req.dateFrom,
            date_to=req.dateTo,
            fingerprints=req.fingerprints,
            limit=req.limit,
            fee_bps=req.feeBps,
            maker_fee_bps=req.makerFeeBps,
            taker_fee_bps=req.takerFeeBps,
            stamp_duty_bps=req.stampDutyBps,
            max_wait_ms=req.maxWaitMs,
            cancel_latency_ms=req.cancelLatencyMs,
            chase_on_timeout=req.chaseOnTimeout,
            exit_mode=req.exitMode,
            exit_max_wait_ms=req.exitMaxWaitMs,
            warmup_exclude_s=req.warmupExcludeS,
            sim_qty=req.simQty,
            oos_split_ratio=req.oosSplitRatio,
            oos_split_date=req.oosSplitDate,
        )
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/api/sessions/{sid}/fills/push")
async def push_fills(sid: str, req: FillsPushReq) -> dict[str, Any]:
    try:
        fills = await asyncio.to_thread(store.push_fills, sid, req.fills)
        await _broadcast(sid, {"type": "fills_updated", "fills": fills[:500]})
        return {"count": len(fills), "fills": fills[:500]}
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


# --- v0.9 Same-Engine Live Streaming Terminal, Live Alpha & Alert Bus Endpoints ---
@app.get("/api/live/status")
def live_status() -> dict[str, Any]:
    return live_hub.snapshot_all()


@app.post("/api/live/start")
async def live_start(req: LiveControlReq) -> dict[str, Any]:
    snap = live_hub.start(speed=req.speed)
    await _broadcast_live({**snap, "type": "live_tick"})
    return snap


@app.post("/api/live/stop")
async def live_stop() -> dict[str, Any]:
    snap = live_hub.stop()
    await _broadcast_live({**snap, "type": "live_tick"})
    return snap


@app.post("/api/live/attach-alpha")
async def live_attach_alpha(req: LiveAttachAlphaReq) -> dict[str, Any]:
    try:
        res = live_hub.attach_alpha(
            name=req.name,
            code=req.code,
            threshold=req.threshold,
            signal_mode=req.signalMode,
            direction=req.direction,
        )
        snap = live_hub.snapshot_all()
        await _broadcast_live({**snap, "type": "live_tick"})
        return res
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.delete("/api/live/attach-alpha")
async def live_detach_alpha() -> dict[str, Any]:
    res = live_hub.detach_alpha()
    snap = live_hub.snapshot_all()
    await _broadcast_live({**snap, "type": "live_tick"})
    return res


@app.post("/api/live/ingest")
async def live_ingest(req: LiveIngestReq) -> dict[str, Any]:
    res = await asyncio.to_thread(
        live_hub.ingest_external,
        req.symbol,
        req.events,
        exchange=req.exchange,
        name=req.name,
        prev_close_yuan=req.prevClose,
        dataset_date=req.datasetDate,
        is_st=req.isSt,
        target_price_scale=req.targetPriceScale,
    )
    snap = live_hub.snapshot_all()
    snap["type"] = "live_tick"
    snap["newAlerts"] = res["alerts"]
    await _broadcast_live(snap)
    return res


@app.post("/api/live/open-session/{symbol}")
def live_open_session(symbol: str) -> dict[str, Any]:
    live_hub.ensure_initialized()
    feed = live_hub.feeds.get(symbol)
    if not feed:
        raise HTTPException(status_code=404, detail=f"标的 {symbol} 不存在")
    if feed.message_csv:
        sess = store.load_lobster(feed.symbol)
        _seed_default_alpha(sess)
        return sess.summary()
    if feed.order_csv and feed.trade_csv:
        sess = store.load_dual_csv(
            feed.order_csv,
            feed.trade_csv,
            exchange=feed.exchange,
            symbol=feed.symbol,
            label=f"{feed.name} {feed.symbol} ({feed.exchange} 实盘回溯)",
        )
        _seed_default_alpha(sess)
        return sess.summary()
    raise HTTPException(status_code=404, detail=f"标的 {symbol} 无可切换的历史文件")


@app.websocket("/ws/live")
async def ws_live(websocket: WebSocket) -> None:
    await websocket.accept()
    live_ws_clients.add(websocket)
    try:
        await websocket.send_json({**live_hub.snapshot_all(), "type": "live_tick"})
        while True:
            msg = await websocket.receive_text()
            if msg == "ping":
                await websocket.send_text("pong")
    except (WebSocketDisconnect, Exception):
        live_ws_clients.discard(websocket)


@app.websocket("/ws/{sid}")
async def ws_session(websocket: WebSocket, sid: str) -> None:
    await websocket.accept()
    ws_clients.setdefault(sid, set()).add(websocket)
    try:
        while True:
            msg = await websocket.receive_text()
            if msg == "ping":
                await websocket.send_text("pong")
    except (WebSocketDisconnect, Exception):
        ws_clients.get(sid, set()).discard(websocket)


def main() -> None:
    uvicorn.run("tickatlas_bridge.server:app", host="127.0.0.1", port=8765, reload=False)


if __name__ == "__main__":
    main()
