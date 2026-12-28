import type {
  AggMode,
  AlphaGrid,
  AlphaTemplatesPayload,
  BatchAlphaPayload,
  BookL3Payload,
  CatalogScanPayload,
  ClockMode,
  DiagnosticsPayload,
  EventsPagePayload,
  FactorComparePayload,
  FactorMeta,
  FramePayload,
  LiveMonitorPayload,
  OrderLifecyclePayload,
  PriceStripPayload,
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
  private liveWs: WebSocket | null = null

  async health(): Promise<{ ok: boolean; version: string; engine: string; rustAccelerated: boolean; sessions: number }> {
    return reqJson('/api/health')
  }

  async listSessions(): Promise<{
    sessions: { sessionId: string; label: string; symbol: string; exchange: string; events: number; factors: number; fromCache?: boolean }[]
  }> {
    return reqJson('/api/sessions')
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
    label?: string
  }): Promise<SessionSummary> {
    return reqJson('/api/sessions/load-paths', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    })
  }

  async loadUpload(orderFile: File, tradeFile: File | null, exchange: string, symbol?: string): Promise<SessionSummary> {
    const fd = new FormData()
    fd.append('order_file', orderFile)
    if (tradeFile) fd.append('trade_file', tradeFile)
    fd.append('exchange', exchange)
    if (symbol) fd.append('symbol', symbol)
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
    },
  ): Promise<FactorMeta> {
    return reqJson(`/api/sessions/${sid}/alpha/eval`, {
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
  }): Promise<BatchAlphaPayload> {
    return reqJson('/api/alpha/batch', {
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
  ): Promise<DiagnosticsPayload> {
    const q = new URLSearchParams({ focus_horizon: String(focusHorizon), latency_ms: String(latencyMs) })
    if (direction !== undefined) q.set('direction', String(direction))
    return reqJson(`/api/sessions/${sid}/alpha/${factorId}/diagnose?${q}`)
  }

  async deleteFactor(sid: string, factorId: string): Promise<{ ok: boolean; activeFactorId: string | null }> {
    return reqJson(`/api/sessions/${sid}/alpha/${factorId}`, { method: 'DELETE' })
  }

  // v0.6 Live Monitor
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

  async liveOpenSession(symbol: string): Promise<SessionSummary> {
    return reqJson(`/api/live/open-session/${encodeURIComponent(symbol)}`, { method: 'POST' })
  }

  subscribe(sid: string, onMessage: (msg: Record<string, unknown>) => void): void {
    this.ws?.close()
    const proto = location.protocol === 'https:' ? 'wss:' : 'ws:'
    const ws = new WebSocket(`${proto}//${location.host}/ws/${sid}`)
    this.ws = ws
    ws.onmessage = (ev) => {
      try {
        onMessage(JSON.parse(String(ev.data)) as Record<string, unknown>)
      } catch {
        /* ignore */
      }
    }
  }

  subscribeLive(onTick: (data: LiveMonitorPayload) => void): void {
    this.liveWs?.close()
    const proto = location.protocol === 'https:' ? 'wss:' : 'ws:'
    const ws = new WebSocket(`${proto}//${location.host}/ws/live`)
    this.liveWs = ws
    ws.onmessage = (ev) => {
      try {
        onTick(JSON.parse(String(ev.data)) as LiveMonitorPayload)
      } catch {
        /* ignore */
      }
    }
  }

  unsubscribeLive(): void {
    this.liveWs?.close()
    this.liveWs = null
  }
}
