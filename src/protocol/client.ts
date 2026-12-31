import type {
  AggMode,
  AlphaGrid,
  AlphaTemplatesPayload,
  BatchAlphaPayload,
  BinanceDatasetEntry,
  BookL3Payload,
  CatalogScanPayload,
  ClockMode,
  CmeDatasetEntry,
  DiagnosticsPayload,
  EventsPagePayload,
  ExecConfig,
  FactorComparePayload,
  FactorMeta,
  FramePayload,
  LiveMonitorPayload,
  LobsterDatasetEntry,
  OrderLifecyclePayload,
  PriceStripPayload,
  Sensitivity2DPayload,
  SessionSummary,
  TapeFilter,
} from './types.ts'

async function reqJson<T>(url: string, init?: RequestInit): Promise<T> {
  const res = await fetch(url, init)
  if (!res.ok) {
    let msg = `HTTP ${res.status}`
    try {
      const err = (await res.json()) as { detail?: string }
      if (err.detail) msg = err.detail
    } catch {
      /* ignore */
    }
    throw new Error(msg)
  }
  return (await res.json()) as T
}

export class BridgeClient {
  private ws: WebSocket | null = null
  private wsPing = 0
  private wsRetry = 0
  private wsActiveSid: string | null = null
  private liveWs: WebSocket | null = null
  private livePing = 0
  private liveRetry = 0
  private liveActive = false

  async health(): Promise<{ ok: boolean; version: string; engine: string; rustAccelerated: boolean; sessions: number }> {
    return reqJson('/api/health')
  }

  async listSessions(): Promise<{
    sessions: { sessionId: string; label: string; symbol: string; exchange: string; events: number; factors: number; fromCache?: boolean }[]
  }> {
    return reqJson('/api/sessions')
  }

  async listLobsterDatasets(): Promise<{ datasets: LobsterDatasetEntry[] }> {
    return reqJson('/api/datasets/lobster')
  }

  async loadLobster(symbol: string): Promise<SessionSummary> {
    return reqJson('/api/sessions/lobster', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ symbol }),
    })
  }

  async listCmeDatasets(): Promise<{ datasets: CmeDatasetEntry[] }> {
    return reqJson('/api/datasets/cme')
  }

  async loadCme(opts: { symbol?: string; startMin?: number; endMin?: number } = {}): Promise<SessionSummary> {
    return reqJson('/api/sessions/cme', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        symbol: opts.symbol ?? 'ES',
        startMin: opts.startMin,
        endMin: opts.endMin,
      }),
    })
  }

  async listBinanceDatasets(): Promise<{ datasets: BinanceDatasetEntry[] }> {
    return reqJson('/api/datasets/binance')
  }

  async loadBinance(opts: {
    symbol?: string
    date?: string
    startHour?: number
    endHour?: number
    market?: string
  } = {}): Promise<SessionSummary> {
    return reqJson('/api/sessions/binance', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        symbol: opts.symbol ?? 'BTCUSDT',
        date: opts.date ?? '2025-01-01',
        startHour: opts.startHour ?? 0,
        endHour: opts.endHour ?? 4,
        market: opts.market ?? 'spot',
      }),
    })
  }

  async loadDemo(exchange: 'SZSE' | 'SSE', density: 'standard' | 'compact' = 'standard'): Promise<SessionSummary> {
    return reqJson('/api/sessions/demo', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ exchange, density }),
    })
  }

  async scanCatalog(directory: string): Promise<CatalogScanPayload> {
    return reqJson('/api/catalog/scan', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ directory }),
    })
  }

  async inspectCsv(path: string): Promise<{
    path: string
    columns: string[]
    preview: Record<string, string>[]
    guessedExchange: string
  }> {
    return reqJson('/api/sessions/inspect-csv', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ path }),
    })
  }

  async loadPaths(payload: {
    orderCsv: string
    tradeCsv?: string
    exchange: string
    mode?: string
    symbol?: string
    priceScale?: string | number
    targetPriceScale?: number
    prevClose?: number
    datasetDate?: string
    isSt?: boolean
    label?: string
    startHour?: number
    endHour?: number
    market?: string
    startMin?: number
    endMin?: number
    tickSizeCents?: number
  }): Promise<SessionSummary> {
    return reqJson('/api/sessions/load-paths', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    })
  }

  async loadUpload(
    orderFile: File,
    tradeFile: File | null,
    exchange: string,
    symbol?: string,
    prevClose?: number,
    targetPriceScale?: number,
  ): Promise<SessionSummary> {
    const fd = new FormData()
    fd.append('order_file', orderFile)
    if (tradeFile) fd.append('trade_file', tradeFile)
    fd.append('exchange', exchange)
    if (symbol) fd.append('symbol', symbol)
    if (prevClose !== undefined && Number.isFinite(prevClose) && prevClose > 0) fd.append('prev_close', String(prevClose))
    if (targetPriceScale !== undefined && targetPriceScale >= 100) fd.append('target_price_scale', String(targetPriceScale))
    return reqJson('/api/sessions/load-upload', { method: 'POST', body: fd })
  }

  async getSummary(sid: string): Promise<SessionSummary> {
    return reqJson(`/api/sessions/${sid}/summary`)
  }

  async getFrame(
    sid: string,
    params: {
      clock: ClockMode
      start?: number
      end?: number
      agg: AggMode
      maxCols?: number
      focusOrderId?: number | null
      colorMaxQty?: number | null
    },
    signal?: AbortSignal,
  ): Promise<FramePayload> {
    const q = new URLSearchParams({ clock: params.clock, agg: params.agg })
    if (params.start !== undefined) q.set('start', String(params.start))
    if (params.end !== undefined) q.set('end', String(params.end))
    if (params.maxCols !== undefined) q.set('max_cols', String(params.maxCols))
    if (params.focusOrderId) q.set('focus_order_id', String(params.focusOrderId))
    if (params.colorMaxQty) q.set('color_max_qty', String(params.colorMaxQty))
    return reqJson(`/api/sessions/${sid}/frame?${q}`, { signal })
  }

  async getBook(
    sid: string,
    params: { eventIdx?: number; tsUs?: number; prevEventIdx?: number; l3: boolean },
    signal?: AbortSignal,
  ): Promise<BookL3Payload> {
    const q = new URLSearchParams({ l3: String(params.l3) })
    if (params.eventIdx !== undefined) q.set('event_idx', String(params.eventIdx))
    if (params.tsUs !== undefined) q.set('ts_us', String(Math.floor(params.tsUs)))
    if (params.prevEventIdx !== undefined) q.set('prev_event_idx', String(params.prevEventIdx))
    return reqJson(`/api/sessions/${sid}/book?${q}`, { signal })
  }

  async getPriceStrip(sid: string, tick: number, startUs: number, endUs: number): Promise<PriceStripPayload> {
    const q = new URLSearchParams({
      tick: String(tick),
      start_us: String(Math.floor(startUs)),
      end_us: String(Math.floor(endUs)),
    })
    return reqJson(`/api/sessions/${sid}/price-strip?${q}`)
  }

  async getEvents(
    sid: string,
    params: { first: number; stop: number; filter: TapeFilter; page: number; pageSize: number },
  ): Promise<EventsPagePayload> {
    const q = new URLSearchParams({
      first: String(params.first),
      stop: String(params.stop),
      filter_kind: params.filter,
      page: String(params.page),
      page_size: String(params.pageSize),
    })
    return reqJson(`/api/sessions/${sid}/events?${q}`)
  }

  async getOrderLifecycle(sid: string, oid: number): Promise<OrderLifecyclePayload> {
    return reqJson(`/api/sessions/${sid}/order/${oid}`)
  }

  async getAlphaTemplates(): Promise<AlphaTemplatesPayload> {
    return reqJson('/api/alpha/templates')
  }

  async evalAlpha(
    sid: string,
    req: {
      code: string
      name: string
      factorId?: string
      grid: AlphaGrid
      render: 'marker' | 'subchart'
      threshold: number
      signalMode: 'upper' | 'symmetric'
      direction: number
      focusHorizon: number
      latencyMs: number
      feeBps?: number
      makerFeeBps?: number
      takerFeeBps?: number
      stampDutyBps?: number
      maxWaitMs?: number
      cancelLatencyMs?: number
      chaseOnTimeout?: boolean
      exitMode?: 'taker_sweep' | 'maker_passive'
      exitMaxWaitMs?: number
      warmupExcludeS?: number
      benchmarkSessionId?: string
      simQty?: number
    },
  ): Promise<FactorMeta> {
    return reqJson(`/api/sessions/${sid}/alpha/eval`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(req),
    })
  }

  async sensitivity2d(
    sid: string,
    req: {
      code: string
      grid: AlphaGrid
      threshold: number
      signalMode: 'upper' | 'symmetric'
      direction: number
      focusHorizon: number
      latencyMs: number
      feeBps?: number
      makerFeeBps?: number
      takerFeeBps?: number
      stampDutyBps?: number
      maxWaitMs?: number
      cancelLatencyMs?: number
      chaseOnTimeout?: boolean
      exitMode?: 'taker_sweep' | 'maker_passive'
      exitMaxWaitMs?: number
      warmupExcludeS?: number
      simQty?: number
    },
  ): Promise<Sensitivity2DPayload> {
    return reqJson(`/api/sessions/${sid}/alpha/sensitivity`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(req),
    })
  }

  async compareFactors(
    sid: string,
    req: { factorA: string; factorB: string; focusHorizon: number; latencyMs: number },
  ): Promise<FactorComparePayload> {
    return reqJson(`/api/sessions/${sid}/alpha/compare`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(req),
    })
  }

  async exportFactor(sid: string, fid: string, fmt: 'polars' | 'numpy' = 'polars'): Promise<{ filename: string; code: string }> {
    return reqJson(`/api/sessions/${sid}/alpha/${fid}/export?fmt=${fmt}`)
  }

  async batchAlpha(req: {
    sessionIds?: string[]
    code: string
    name: string
    grid: AlphaGrid
    threshold: number
    signalMode: 'upper' | 'symmetric'
    direction: number
    focusHorizon: number
    latencyMs: number
    feeBps?: number
    makerFeeBps?: number
    takerFeeBps?: number
    stampDutyBps?: number
    maxWaitMs?: number
    cancelLatencyMs?: number
    chaseOnTimeout?: boolean
    exitMode?: 'taker_sweep' | 'maker_passive'
    exitMaxWaitMs?: number
    warmupExcludeS?: number
    simQty?: number
    oosSplitRatio?: number
    oosSplitDate?: string
  }): Promise<BatchAlphaPayload> {
    return reqJson('/api/alpha/batch', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(req),
    })
  }

  async offlinePanel(req: {
    code: string
    name: string
    grid: AlphaGrid
    threshold: number
    signalMode: 'upper' | 'symmetric'
    direction: number
    focusHorizon: number
    latencyMs: number
    symbols?: string[]
    exchange?: string
    limit?: number
    feeBps?: number
    makerFeeBps?: number
    takerFeeBps?: number
    stampDutyBps?: number
    maxWaitMs?: number
    cancelLatencyMs?: number
    chaseOnTimeout?: boolean
    exitMode?: 'taker_sweep' | 'maker_passive'
    exitMaxWaitMs?: number
    warmupExcludeS?: number
    simQty?: number
    oosSplitRatio?: number
  }): Promise<BatchAlphaPayload> {
    return reqJson('/api/alpha/panel', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(req),
    })
  }

  async sideloadAlphaPath(
    sid: string,
    req: { path: string; name?: string; render: 'marker' | 'subchart'; threshold: number; direction: number },
  ): Promise<FactorMeta> {
    return reqJson(`/api/sessions/${sid}/alpha/sideload-path`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(req),
    })
  }

  async sideloadAlphaUpload(
    sid: string,
    file: File,
    opts: { name?: string; render: 'marker' | 'subchart'; threshold: number; direction: number },
  ): Promise<FactorMeta> {
    const fd = new FormData()
    fd.append('file', file)
    if (opts.name) fd.append('name', opts.name)
    fd.append('render', opts.render)
    fd.append('threshold', String(opts.threshold))
    fd.append('direction', String(opts.direction))
    return reqJson(`/api/sessions/${sid}/alpha/sideload-upload`, { method: 'POST', body: fd })
  }

  async activateFactor(sid: string, factorId: string | null): Promise<{ activeFactorId: string | null }> {
    return reqJson(`/api/sessions/${sid}/alpha/activate`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ factorId }),
    })
  }

  async diagnoseFactor(
    sid: string,
    factorId: string,
    focusHorizon: number,
    latencyMs: number,
    direction?: number,
    exec?: ExecConfig,
    benchmarkSessionId?: string,
  ): Promise<DiagnosticsPayload> {
    const q = new URLSearchParams({ focus_horizon: String(focusHorizon), latency_ms: String(latencyMs) })
    if (direction !== undefined) q.set('direction', String(direction))
    if (benchmarkSessionId) q.set('benchmark_session_id', benchmarkSessionId)
    if (exec) {
      q.set('fee_bps', String(exec.feeBps))
      if (exec.makerFeeBps !== undefined) q.set('maker_fee_bps', String(exec.makerFeeBps))
      if (exec.takerFeeBps !== undefined) q.set('taker_fee_bps', String(exec.takerFeeBps))
      q.set('stamp_duty_bps', String(exec.stampDutyBps))
      q.set('max_wait_ms', String(exec.maxWaitMs))
      q.set('cancel_latency_ms', String(exec.cancelLatencyMs))
      q.set('chase_on_timeout', String(exec.chaseOnTimeout))
      if (exec.exitMode) q.set('exit_mode', exec.exitMode)
      if (exec.exitMaxWaitMs !== undefined) q.set('exit_max_wait_ms', String(exec.exitMaxWaitMs))
      if (exec.warmupExcludeS) q.set('warmup_exclude_s', String(exec.warmupExcludeS))
      if (exec.simQty) q.set('sim_qty', String(exec.simQty))
    }
    return reqJson(`/api/sessions/${sid}/alpha/${factorId}/diagnose?${q}`)
  }

  async deleteFactor(sid: string, factorId: string): Promise<{ ok: boolean; activeFactorId: string | null }> {
    return reqJson(`/api/sessions/${sid}/alpha/${factorId}`, { method: 'DELETE' })
  }

  // v0.9 Live Monitor & Live Alpha Attachment
  async liveStatus(): Promise<LiveMonitorPayload> {
    return reqJson('/api/live/status')
  }

  async liveStart(speed?: number): Promise<LiveMonitorPayload> {
    return reqJson('/api/live/start', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ speed }),
    })
  }

  async liveStop(): Promise<LiveMonitorPayload> {
    return reqJson('/api/live/stop', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: '{}' })
  }

  async liveAttachAlpha(req: {
    name: string
    code: string
    threshold: number
    signalMode: 'upper' | 'symmetric'
    direction: number
  }): Promise<{ attached: boolean; name: string }> {
    return reqJson('/api/live/attach-alpha', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(req),
    })
  }

  async liveDetachAlpha(): Promise<{ attached: boolean }> {
    return reqJson('/api/live/attach-alpha', { method: 'DELETE' })
  }

  async liveOpenSession(symbol: string): Promise<SessionSummary> {
    return reqJson(`/api/live/open-session/${encodeURIComponent(symbol)}`, { method: 'POST' })
  }

  subscribe(sid: string, onMessage: (msg: Record<string, unknown>) => void): void {
    this.wsActiveSid = sid
    clearInterval(this.wsPing)
    clearTimeout(this.wsRetry)
    if (this.ws) {
      this.ws.onclose = null
      this.ws.close()
      this.ws = null
    }
    const connect = () => {
      if (this.wsActiveSid !== sid) return
      const proto = location.protocol === 'https:' ? 'wss:' : 'ws:'
      const ws = new WebSocket(`${proto}//${location.host}/ws/${sid}`)
      this.ws = ws
      ws.onopen = () => {
        clearInterval(this.wsPing)
        this.wsPing = window.setInterval(() => {
          if (ws.readyState === WebSocket.OPEN) ws.send('ping')
        }, 25_000)
      }
      ws.onmessage = (ev) => {
        if (ev.data === 'pong') return
        try {
          onMessage(JSON.parse(String(ev.data)) as Record<string, unknown>)
        } catch {
          /* ignore */
        }
      }
      ws.onclose = () => {
        clearInterval(this.wsPing)
        if (this.wsActiveSid === sid) {
          this.wsRetry = window.setTimeout(connect, 2_000)
        }
      }
    }
    connect()
  }

  subscribeLive(onTick: (data: LiveMonitorPayload) => void): void {
    this.unsubscribeLive()
    this.liveActive = true
    const connect = () => {
      if (!this.liveActive) return
      const proto = location.protocol === 'https:' ? 'wss:' : 'ws:'
      const ws = new WebSocket(`${proto}//${location.host}/ws/live`)
      this.liveWs = ws
      ws.onopen = () => {
        clearInterval(this.livePing)
        this.livePing = window.setInterval(() => {
          if (ws.readyState === WebSocket.OPEN) ws.send('ping')
        }, 25_000)
      }
      ws.onmessage = (ev) => {
        if (ev.data === 'pong') return
        try {
          onTick(JSON.parse(String(ev.data)) as LiveMonitorPayload)
        } catch {
          /* ignore */
        }
      }
      ws.onclose = () => {
        clearInterval(this.livePing)
        if (this.liveActive) {
          this.liveRetry = window.setTimeout(connect, 1_500)
        }
      }
    }
    connect()
  }

  unsubscribeLive(): void {
    this.liveActive = false
    clearInterval(this.livePing)
    clearTimeout(this.liveRetry)
    if (this.liveWs) {
      this.liveWs.onclose = null
      this.liveWs.close()
      this.liveWs = null
    }
  }
}
