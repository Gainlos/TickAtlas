import type {
  ExecutionFill,
  FrameMarker,
  FramePayload,
  MarketCalendarInfo,
  OrderLifecyclePayload,
  PriceStripPayload,
  SessionSummary,
  SubchartMode,
} from '../protocol/types.ts'
import { calUnit, fmtQty, pxDecimals, pxScaleOf } from '../ui/panels.ts'
import { HeatmapRenderer } from './gl_heatmap.ts'

export interface LayerToggles {
  heatmap: boolean
  bid: boolean
  ask: boolean
  m4: boolean
  vwap: boolean
  markers: boolean
  alpha: boolean
}

export interface TelemetrySnapshot {
  state: 'idle' | 'gl_full' | 'gl_only' | 'hud_only'
  fps: number | null
  frameMs: number
  glMs: number
  hudMs: number
  glDraws: number
  glSkips: number
  visibleEvents: number
  texW: number
  texH: number
  vramKB: number
  backend: string
}

const PAD = { left: 10, right: 76, top: 26, bottom: 44 }
const HALF_SESSION_US = 8100 * 1_000_000
const FULL_DAY_US = 15300 * 1_000_000
const FONT_MONO = 'ui-monospace, SFMono-Regular, Menlo, Consolas, monospace'

export const DEFAULT_CN_CALENDAR: MarketCalendarInfo = {
  id: 'CN_ASHARE',
  currency: '¥',
  tz: 'CST',
  continuousStartUs: 900 * 1_000_000,
  closeAuctionStartUs: 15120 * 1_000_000,
  tradingEndUs: 15300 * 1_000_000,
  dayBufferEndS: 15305,
  lunchFoldUs: HALF_SESSION_US,
  morningWallOffsetS: 33300,
  afternoonWallOffsetS: 38700,
  hasPriceLimits: true,
  qtyScale: 1,
  qtyUnit: '股',
  tickSizeCents: 1,
}

export function formatSessionUs(
  us: number,
  decimals = 0,
  closing = false,
  calendar?: MarketCalendarInfo | null,
): string {
  const cal = calendar ?? DEFAULT_CN_CALENDAR
  const maxU = cal.dayBufferEndS * 1_000_000
  const t = Math.max(0, Math.min(maxU, Math.round(us)))
  let offset = cal.morningWallOffsetS
  if (cal.lunchFoldUs > 0) {
    offset = t < cal.lunchFoldUs || (t === cal.lunchFoldUs && closing) ? cal.morningWallOffsetS : cal.afternoonWallOffsetS
  }
  const sec = Math.floor(t / 1_000_000) + offset
  const rem = t % 1_000_000
  const hh = String(Math.floor(sec / 3600)).padStart(2, '0')
  const mm = String(Math.floor((sec % 3600) / 60)).padStart(2, '0')
  const ss = String(sec % 60).padStart(2, '0')
  const base = `${hh}:${mm}:${ss}`
  if (decimals <= 0) return base
  return `${base}.${String(rem).padStart(6, '0').slice(0, decimals)}`
}

export class WorkbenchCanvas {
  readonly heatmap: HeatmapRenderer
  private mainStage: HTMLElement
  private subStage: HTMLElement
  private glCanvas: HTMLCanvasElement
  private overlayCanvas: HTMLCanvasElement
  private hudCanvas: HTMLCanvasElement
  private subCanvas: HTMLCanvasElement
  private subHudCanvas: HTMLCanvasElement
  private overviewCanvas: HTMLCanvasElement
  private tipEl: HTMLElement

  private frame: FramePayload | null = null
  private fills: ExecutionFill[] = []
  private focusOrderId: number | null = null
  private subMode: SubchartMode = 'cvd'
  private gamma = 1.1
  private layers: LayerToggles = {
    heatmap: true,
    bid: true,
    ask: true,
    m4: true,
    vwap: true,
    markers: true,
    alpha: true,
  }

  private hoverColIdx = -1
  private hoverPrice = 0
  private hoverX = 0
  private hoverY = 0
  private isHovering = false
  private pinnedCoord: number | null = null
  private previewRange: { start: number; end: number } | null = null
  private uvTransform: [number, number, number, number] = [1, 0, 1, 0]
  private renderedMarkers: { x: number; y: number; r: number; marker: FrameMarker }[] = []

  // Three-tier dirty flags + rAF coalescing + IDLE sleep
  private dirty = { gl: false, data: false, hover: false }
  private rafId = 0
  private idleTimer = 0
  private glDraws = 0
  private glSkips = 0
  private lastGlMs = 0
  private lastHudMs = 0
  private lastFrameMs = 0
  private frameTs: number[] = []
  private onTelemetry?: (snap: TelemetrySnapshot) => void

  constructor(els: {
    mainStage: HTMLElement
    subStage: HTMLElement
    glCanvas: HTMLCanvasElement
    overlayCanvas: HTMLCanvasElement
    hudCanvas: HTMLCanvasElement
    subCanvas: HTMLCanvasElement
    subHudCanvas: HTMLCanvasElement
    overviewCanvas: HTMLCanvasElement
    tipEl: HTMLElement
    onTelemetry?: (snap: TelemetrySnapshot) => void
  }) {
    this.mainStage = els.mainStage
    this.subStage = els.subStage
    this.glCanvas = els.glCanvas
    this.overlayCanvas = els.overlayCanvas
    this.hudCanvas = els.hudCanvas
    this.subCanvas = els.subCanvas
    this.subHudCanvas = els.subHudCanvas
    this.overviewCanvas = els.overviewCanvas
    this.tipEl = els.tipEl
    this.onTelemetry = els.onTelemetry
    this.heatmap = new HeatmapRenderer(this.glCanvas)
  }

  get currentFrame(): FramePayload | null {
    return this.frame
  }

  private activeRange(): { start: number; end: number } {
    if (this.previewRange) return this.previewRange
    if (this.frame) return this.frame.range
    return { start: 0, end: 1 }
  }

  setFrame(frame: FramePayload, fills: ExecutionFill[], focusOrderId: number | null): void {
    this.frame = frame
    this.fills = fills
    this.focusOrderId = focusOrderId
    this.previewRange = null
    this.uvTransform = [1, 0, 1, 0]
    if (!frame.empty) {
      this.heatmap.upload(frame.heatmap.width, frame.heatmap.height, frame.heatmap.data)
    }
    this.schedule(true, true, true)
  }

  /** Instant 60fps synchronized preview across WebGL2 heatmap, overlays, radar, X-axis, subcharts & HUD. */
  setPreviewRange(previewStart: number, previewEnd: number): void {
    if (!this.frame || this.frame.empty) return
    const { start, end } = this.frame.range
    const fSpan = Math.max(1e-6, end - start)
    const pSpan = Math.max(1e-6, previewEnd - previewStart)
    this.previewRange = { start: previewStart, end: previewEnd }
    this.uvTransform = [pSpan / fSpan, (previewStart - start) / fSpan, 1, 0]
    this.schedule(true, true, true)
  }

  setGamma(g: number): void {
    this.gamma = g
    // Only GL layer dirty: zero data redraw, zero texture re-upload!
    this.schedule(true, false, false)
  }

  setLayers(next: Partial<LayerToggles>): void {
    const glChanged =
      (next.heatmap !== undefined && next.heatmap !== this.layers.heatmap) ||
      (next.bid !== undefined && next.bid !== this.layers.bid) ||
      (next.ask !== undefined && next.ask !== this.layers.ask)
    Object.assign(this.layers, next)
    this.schedule(glChanged, true, false)
  }

  setSubchartMode(mode: SubchartMode): void {
    this.subMode = mode
    this.schedule(false, true, true)
  }

  setPinned(coord: number | null): void {
    this.pinnedCoord = coord
    this.schedule(false, false, true)
  }

  setHoverFromClient(clientX: number, clientY: number, isMain: boolean): { colIdx: number; coord: number; marker: FrameMarker | null } | null {
    if (!this.frame || this.frame.empty) return null
    const stage = isMain ? this.mainStage : this.subStage
    const rect = stage.getBoundingClientRect()
    const plotW = Math.max(1, rect.width - PAD.left - PAD.right)
    const plotH = Math.max(1, rect.height - PAD.top - PAD.bottom)
    const x = clientX - rect.left
    const y = clientY - rect.top
    const relX = Math.max(0, Math.min(1, (x - PAD.left) / plotW))
    const { start, end } = this.activeRange()
    const coord = start + relX * (end - start)

    // Map live coord back to underlying frame column cleanly even during zoom/pan preview
    const nCols = this.frame.columns.starts.length
    const fStart = this.frame.range.start
    const fSpan = Math.max(1e-6, this.frame.range.end - fStart)
    const frameRelX = Math.max(0, Math.min(1, (coord - fStart) / fSpan))
    const colIdx = Math.max(0, Math.min(nCols - 1, Math.floor(frameRelX * nCols)))
    this.hoverColIdx = colIdx
    this.hoverX = x
    this.hoverY = y
    this.isHovering = true

    let hitMarker: FrameMarker | null = null
    if (isMain) {
      const relY = Math.max(0, Math.min(1, (y - PAD.top) / plotH))
      const { low, high } = this.frame.priceBounds
      this.hoverPrice = high - relY * (high - low)
      hitMarker = this.markerAt(x, y)
    } else {
      this.hoverPrice = this.frame.columns.mid[colIdx] || this.frame.columns.m4Close[colIdx] || 0
    }

    // Only HUD dirty: WebGL heatmap skipped (0.00 ms)!
    this.schedule(false, false, true)
    return { colIdx, coord, marker: hitMarker }
  }

  clearHover(): void {
    this.isHovering = false
    this.tipEl.hidden = true
    this.schedule(false, false, true)
  }

  markerAt(x: number, y: number): FrameMarker | null {
    let bestD = Infinity
    let found: FrameMarker | null = null
    for (const item of this.renderedMarkers) {
      const dx = item.x - x
      const dy = item.y - y
      const d2 = dx * dx + dy * dy
      const rad = item.r + 5
      if (d2 < bestD && d2 <= rad * rad) {
        bestD = d2
        found = item.marker
      }
    }
    return found
  }

  plotWidth(): number {
    return Math.max(1, this.mainStage.clientWidth - PAD.left - PAD.right)
  }

  coordFromClientX(clientX: number): number {
    if (!this.frame) return 0
    const rect = this.mainStage.getBoundingClientRect()
    const plotW = Math.max(1, rect.width - PAD.left - PAD.right)
    const relX = Math.max(0, Math.min(1, (clientX - rect.left - PAD.left) / plotW))
    const { start, end } = this.activeRange()
    return start + relX * (end - start)
  }

  resize(): void {
    const dpr = Math.min(window.devicePixelRatio || 1, 2)
    const w = Math.max(320, this.mainStage.clientWidth)
    const h = Math.max(260, this.mainStage.clientHeight)
    for (const c of [this.glCanvas, this.overlayCanvas, this.hudCanvas]) {
      c.width = Math.round(w * dpr)
      c.height = Math.round(h * dpr)
    }
    const sw = Math.max(320, this.subStage.clientWidth)
    const sh = Math.max(100, this.subStage.clientHeight)
    for (const c of [this.subCanvas, this.subHudCanvas]) {
      c.width = Math.round(sw * dpr)
      c.height = Math.round(sh * dpr)
    }
    this.schedule(true, true, true)
  }

  drawOverview(summary: SessionSummary): void {
    const c = this.overviewCanvas
    const dpr = Math.min(window.devicePixelRatio || 1, 2)
    const w = Math.max(200, c.clientWidth)
    const h = Math.max(36, c.clientHeight)
    c.width = Math.round(w * dpr)
    c.height = Math.round(h * dpr)
    const ctx = c.getContext('2d')
    if (!ctx) return
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0)
    ctx.clearRect(0, 0, w, h)

    const prices = summary.overview.prices
    const far = summary.overview.farCancels
    let minP = Infinity
    let maxP = -Infinity
    for (const p of prices) {
      if (p > 0) {
        if (p < minP) minP = p
        if (p > maxP) maxP = p
      }
    }
    if (!Number.isFinite(minP)) return
    const spanP = Math.max(0.01, maxP - minP)

    const cal = summary.calendar ?? DEFAULT_CN_CALENDAR
    const totalUs = Math.max(1, cal.tradingEndUs)

    // Pre-open call auction shading (only for markets with opening auction like A-share)
    if (cal.continuousStartUs > 0) {
      const contX = (cal.continuousStartUs / totalUs) * w
      ctx.fillStyle = 'rgba(245, 158, 11, 0.08)'
      ctx.fillRect(0, 0, contX, h)
    }

    // Far-depth pull vertical highlights on overview
    const scale = cal.qtyScale ?? 1
    const isCrypto = cal.id.startsWith('CRYPTO_')
    const isCme = cal.id.startsWith('CME_')
    const farThresh = isCrypto ? 5 * scale : isCme ? 80 : cal.id === 'US_NASDAQ' ? 1200 : 3000
    for (let i = 0; i < far.length; i++) {
      if (far[i] > farThresh) {
        const x = (i / Math.max(1, far.length - 1)) * w
        ctx.fillStyle = 'rgba(239, 68, 68, 0.45)'
        ctx.fillRect(x - 1, 0, 2.5, h)
      }
    }

    // Price curve + gradient fill
    ctx.beginPath()
    for (let i = 0; i < prices.length; i++) {
      const x = (i / Math.max(1, prices.length - 1)) * w
      const p = prices[i] || minP
      const y = h - 5 - ((p - minP) / spanP) * (h - 10)
      if (i === 0) ctx.moveTo(x, y)
      else ctx.lineTo(x, y)
    }
    ctx.lineWidth = 1.3
    ctx.strokeStyle = '#60a5fa'
    ctx.stroke()
    ctx.lineTo(w, h)
    ctx.lineTo(0, h)
    ctx.closePath()
    ctx.fillStyle = 'rgba(59, 130, 246, 0.16)'
    ctx.fill()

    // Lunch break divider (only for folded-lunch markets like A-share)
    if (cal.lunchFoldUs > 0) {
      const noonX = (cal.lunchFoldUs / totalUs) * w
      ctx.strokeStyle = 'rgba(148, 163, 184, 0.45)'
      ctx.setLineDash([2, 3])
      ctx.beginPath()
      ctx.moveTo(noonX, 0)
      ctx.lineTo(noonX, h)
      ctx.stroke()
      ctx.setLineDash([])
    }
  }

  private schedule(gl: boolean, data: boolean, hover: boolean): void {
    if (gl) this.dirty.gl = true
    if (data) this.dirty.data = true
    if (hover) this.dirty.hover = true
    if (!this.rafId) {
      this.rafId = requestAnimationFrame(() => this.flush())
    }
  }

  private flush(): void {
    this.rafId = 0
    const t0 = performance.now()
    const needGL = this.dirty.gl
    const needData = this.dirty.data
    const needHover = this.dirty.hover
    this.dirty.gl = false
    this.dirty.data = false
    this.dirty.hover = false

    const dpr = Math.min(window.devicePixelRatio || 1, 2)
    const w = this.mainStage.clientWidth || 640
    const h = this.mainStage.clientHeight || 380
    const plotRect = {
      left: PAD.left,
      top: PAD.top,
      width: Math.max(1, w - PAD.left - PAD.right),
      height: Math.max(1, h - PAD.top - PAD.bottom),
    }

    if (needGL) {
      const tGl = performance.now()
      this.heatmap.render({
        width: w,
        height: h,
        dpr,
        plotRect,
        gamma: this.gamma,
        showHeatmap: this.layers.heatmap,
        showBid: this.layers.bid,
        showAsk: this.layers.ask,
        uvTransform: this.uvTransform,
      })
      this.lastGlMs = performance.now() - tGl
      this.glDraws++
    } else if (needHover) {
      this.glSkips++
    }

    if (needData) {
      this.drawOverlay(w, h, dpr, plotRect)
      this.drawSubchart(dpr)
    }

    if (needHover || needData) {
      const tHud = performance.now()
      this.drawHud(w, h, dpr, plotRect)
      this.lastHudMs = performance.now() - tHud
    }

    this.lastFrameMs = performance.now() - t0
    this.emitTelemetry(needGL, needData, needHover)
  }

  private emitTelemetry(ranGL: boolean, ranData: boolean, ranHover: boolean): void {
    if (!this.onTelemetry) return
    const now = performance.now()
    this.frameTs.push(now)
    while (this.frameTs.length && now - this.frameTs[0] > 1000) this.frameTs.shift()
    const [texW, texH] = this.heatmap.textureDims
    const snap: TelemetrySnapshot = {
      state: ranGL ? (ranData ? 'gl_full' : 'gl_only') : ranHover ? 'hud_only' : 'idle',
      fps: this.frameTs.length,
      frameMs: this.lastFrameMs,
      glMs: ranGL ? this.lastGlMs : 0,
      hudMs: this.lastHudMs,
      glDraws: this.glDraws,
      glSkips: this.glSkips,
      visibleEvents: this.frame?.eventRange.visible ?? 0,
      texW,
      texH,
      vramKB: Math.round(this.heatmap.vramBytes / 1024),
      backend: this.heatmap.backend,
    }
    this.onTelemetry(snap)
    clearTimeout(this.idleTimer)
    this.idleTimer = window.setTimeout(() => {
      this.onTelemetry?.({ ...snap, state: 'idle', fps: null, glMs: 0 })
    }, 450)
  }

  private drawOverlay(
    w: number,
    h: number,
    dpr: number,
    plot: { left: number; top: number; width: number; height: number },
  ): void {
    const ctx = this.overlayCanvas.getContext('2d')
    if (!ctx) return
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0)
    ctx.clearRect(0, 0, w, h)
    this.renderedMarkers = []

    const f = this.frame
    if (!f || f.empty) return

    const { start, end } = this.activeRange()
    const span = Math.max(1e-6, end - start)
    const fSpan = Math.max(1e-6, f.range.end - f.range.start)
    const zoomScale = fSpan / span
    const { low, high } = f.priceBounds
    const pSpan = Math.max(0.01, high - low)
    const xOf = (c: number) => plot.left + ((c - start) / span) * plot.width
    const yOf = (p: number) => plot.top + plot.height - ((p - low) / pSpan) * plot.height

    ctx.save()
    ctx.beginPath()
    ctx.rect(plot.left, plot.top, plot.width, plot.height)
    ctx.clip()

    // 1. Price horizontal grid (snapped to native exchange tickSizeCents for CME ES/GC/NQ)
    const cal = f.calendar ?? DEFAULT_CN_CALENDAR
    const ps = pxScaleOf(cal)
    const dec = pxDecimals(cal)
    const baseTick = Math.max(1, cal.tickSizeCents ?? 1)
    const pxPerTick = plot.height / Math.max(1, f.priceBounds.highTick - f.priceBounds.lowTick)
    const rawTickStep = Math.max(baseTick, Math.ceil(36 / Math.max(1e-6, pxPerTick)))
    let tickStep: number
    if (baseTick > 1) {
      const mult = Math.ceil(rawTickStep / baseTick)
      const mMag = 10 ** Math.floor(Math.log10(Math.max(1, mult)))
      const niceM = ([1, 2, 4, 5, 10].find((k) => k * mMag >= mult) ?? 10) * mMag
      tickStep = baseTick * niceM
    } else {
      const mag = 10 ** Math.floor(Math.log10(rawTickStep))
      tickStep = ([1, 2, 5, 10].find((k) => k * mag >= rawTickStep) ?? 10) * mag
    }
    ctx.strokeStyle = 'rgba(148, 163, 184, 0.11)'
    ctx.lineWidth = 0.75
    for (let tk = Math.ceil(f.priceBounds.lowTick / tickStep) * tickStep; tk <= f.priceBounds.highTick; tk += tickStep) {
      const y = Math.round(yOf(tk / ps)) + 0.5
      ctx.beginPath()
      ctx.moveTo(plot.left, y)
      ctx.lineTo(plot.left + plot.width, y)
      ctx.stroke()
    }

    // 1b. Limit-Up (涨停) & Limit-Down (跌停) horizontal reference lines (when market has price limits)
    const { limitUp, limitDown } = f.priceBounds
    if (cal.hasPriceLimits && limitUp && limitUp >= low && limitUp <= high) {
      const ly = Math.round(yOf(limitUp)) + 0.5
      ctx.save()
      ctx.strokeStyle = 'rgba(255, 98, 122, 0.85)'
      ctx.lineWidth = 1.25
      ctx.setLineDash([6, 4])
      ctx.beginPath()
      ctx.moveTo(plot.left, ly)
      ctx.lineTo(plot.left + plot.width, ly)
      ctx.stroke()
      ctx.setLineDash([])
      ctx.fillStyle = 'rgba(255, 98, 122, 0.22)'
      ctx.fillRect(plot.left + 6, ly + 3, 82, 15)
      ctx.fillStyle = '#fecdd3'
      ctx.font = `10px ${FONT_MONO}`
      ctx.textAlign = 'left'
      ctx.textBaseline = 'middle'
      ctx.fillText(`涨停 ${limitUp.toFixed(dec)}`, plot.left + 10, ly + 10.5)
      ctx.restore()
    }
    if (cal.hasPriceLimits && limitDown && limitDown >= low && limitDown <= high) {
      const ly = Math.round(yOf(limitDown)) + 0.5
      ctx.save()
      ctx.strokeStyle = 'rgba(38, 212, 174, 0.85)'
      ctx.lineWidth = 1.25
      ctx.setLineDash([6, 4])
      ctx.beginPath()
      ctx.moveTo(plot.left, ly)
      ctx.lineTo(plot.left + plot.width, ly)
      ctx.stroke()
      ctx.setLineDash([])
      ctx.fillStyle = 'rgba(38, 212, 174, 0.22)'
      ctx.fillRect(plot.left + 6, ly - 18, 82, 15)
      ctx.fillStyle = '#a7f3d0'
      ctx.font = `10px ${FONT_MONO}`
      ctx.textAlign = 'left'
      ctx.textBaseline = 'middle'
      ctx.fillText(`跌停 ${limitDown.toFixed(dec)}`, plot.left + 10, ly - 10.5)
      ctx.restore()
    }

    // Lunch break divider when in physical clock & market has lunch break
    if (f.clock === 'physical' && cal.lunchFoldUs > 0 && start < cal.lunchFoldUs && end > cal.lunchFoldUs) {
      const nx = Math.round(xOf(cal.lunchFoldUs)) + 0.5
      ctx.strokeStyle = 'rgba(148, 163, 184, 0.42)'
      ctx.setLineDash([4, 4])
      ctx.beginPath()
      ctx.moveTo(nx, plot.top)
      ctx.lineTo(nx, plot.top + plot.height)
      ctx.stroke()
      ctx.setLineDash([])
    }

    const cols = f.columns
    const nCols = cols.starts.length

    // 2. Genuine M4 Price Extremum Band (High-Low Wick + Close/Mid Trajectory)
    if (this.layers.m4 && nCols > 0) {
      ctx.strokeStyle = 'rgba(226, 232, 240, 0.28)'
      ctx.lineWidth = Math.max(1, Math.min(3, (plot.width / nCols) * 0.45))
      for (let i = 0; i < nCols; i++) {
        const hi = cols.m4High[i]
        const lo = cols.m4Low[i]
        if (hi > lo && hi > 0 && lo > 0) {
          const cx = xOf((cols.starts[i] + cols.ends[i]) * 0.5)
          ctx.beginPath()
          ctx.moveTo(cx, yOf(hi))
          ctx.lineTo(cx, yOf(lo))
          ctx.stroke()
        }
      }

      // Best Bid & Best Ask boundary lines
      for (const [arr, color, show] of [
        [cols.bestBid, 'rgba(255, 101, 124, 0.8)', this.layers.bid],
        [cols.bestAsk, 'rgba(47, 209, 174, 0.8)', this.layers.ask],
      ] as const) {
        if (!show) continue
        ctx.strokeStyle = color
        ctx.lineWidth = 1.0
        ctx.beginPath()
        let gap = true
        for (let i = 0; i < nCols; i++) {
          const v = arr[i]
          if (!v || v <= 0) {
            gap = true
            continue
          }
          const x0 = xOf(cols.starts[i])
          const x1 = xOf(cols.ends[i])
          const y = yOf(v)
          if (gap) ctx.moveTo(x0, y)
          else ctx.lineTo(x0, y)
          ctx.lineTo(x1, y)
          gap = false
        }
        ctx.stroke()
      }

      // Mid / M4 Close trajectory
      ctx.strokeStyle = 'rgba(241, 245, 249, 0.92)'
      ctx.lineWidth = 1.35
      ctx.beginPath()
      let gap = true
      for (let i = 0; i < nCols; i++) {
        const v = cols.m4Close[i] || cols.mid[i]
        if (!v || v <= 0) {
          gap = true
          continue
        }
        const cx = xOf((cols.starts[i] + cols.ends[i]) * 0.5)
        if (gap) ctx.moveTo(cx, yOf(v))
        else ctx.lineTo(cx, yOf(v))
        gap = false
      }
      ctx.stroke()
    }

    // 3. VWAP & TWAP Reference Lines
    if (this.layers.vwap && nCols > 0) {
      ctx.strokeStyle = '#fbbf24'
      ctx.lineWidth = 1.5
      ctx.setLineDash([5, 3])
      ctx.beginPath()
      let gap = true
      for (let i = 0; i < nCols; i++) {
        const v = cols.vwap[i]
        if (!v || !Number.isFinite(v)) {
          gap = true
          continue
        }
        const cx = xOf((cols.starts[i] + cols.ends[i]) * 0.5)
        if (gap) ctx.moveTo(cx, yOf(v))
        else ctx.lineTo(cx, yOf(v))
        gap = false
      }
      ctx.stroke()
      ctx.setLineDash([])
    }

    // 4. Foreground Discrete Events (Trades, Cancels, Big Adds, Focus Order Lifeline)
    const qtyScale = cal.qtyScale ?? 1
    const isCrypto = cal.id.startsWith('CRYPTO_')
    const isCme = cal.id.startsWith('CME_')
    let maxMarkerQ = 1
    if (this.layers.markers && f.markers.length > 0) {
      for (const m of f.markers) {
        if (m.qty > maxMarkerQ) maxMarkerQ = m.qty
      }
    }
    const baseNorm = qtyScale > 1 ? qtyScale / 100 : isCme ? 0.08 : 1
    const qtyNorm = Math.max(baseNorm, maxMarkerQ / 2500)
    const majorCancelThresh = Math.max(isCrypto ? 10 * qtyScale : isCme ? 40 : 5000, maxMarkerQ * 0.22)
    const maxR = f.trust.isLossless ? 9.0 : 6.8
    if (this.layers.markers) {
      const focusedPts: { x: number; y: number; r: number }[] = []
      for (const m of f.markers) {
        const x = xOf(m.x)
        const y = yOf(m.price)
        if (x < plot.left - 10 || x > plot.left + plot.width + 10) continue
        const isFocus = this.focusOrderId !== null && m.orderId === this.focusOrderId
        const effQ = m.qty / qtyNorm
        const r =
          m.kind === 1
            ? Math.max(2.2, Math.min(maxR, 1.8 + Math.sqrt(effQ) * 0.11))
            : m.kind === 2
              ? Math.max(3.0, Math.min(maxR, 2.2 + Math.sqrt(effQ) * 0.09))
              : Math.max(2.6, Math.min(maxR - 0.8, 2.0 + Math.sqrt(effQ) * 0.06))

        if (m.kind === 1) {
          // FILL: bubble colored by real aggressor (+1 Buy = red-pink, -1 Sell = teal, 0 Auction = amber)
          ctx.beginPath()
          ctx.arc(x, y, r, 0, Math.PI * 2)
          if (m.aggressor > 0) {
            ctx.fillStyle = 'rgba(255, 98, 122, 0.68)'
            ctx.strokeStyle = '#fecdd3'
          } else if (m.aggressor < 0) {
            ctx.fillStyle = 'rgba(38, 212, 174, 0.68)'
            ctx.strokeStyle = '#a7f3d0'
          } else {
            ctx.fillStyle = 'rgba(251, 191, 36, 0.72)'
            ctx.strokeStyle = '#fef3c7'
          }
          ctx.lineWidth = 1
          ctx.fill()
          ctx.stroke()
        } else if (m.kind === 2) {
          // CANCEL: hollow ring + X on major cancels (distinct from solid fills!)
          const major = m.tag === 'big_cancel' || m.qty >= majorCancelThresh
          ctx.beginPath()
          ctx.arc(x, y, r, 0, Math.PI * 2)
          ctx.strokeStyle = major ? '#ff3b3b' : m.side > 0 ? '#fda4af' : '#6ee7b7'
          ctx.lineWidth = major ? 2.1 : 1.2
          ctx.stroke()
          if (major) {
            const cr = r * 0.55
            ctx.beginPath()
            ctx.moveTo(x - cr, y - cr)
            ctx.lineTo(x + cr, y + cr)
            ctx.moveTo(x + cr, y - cr)
            ctx.lineTo(x - cr, y + cr)
            ctx.stroke()
          }
        } else {
          // ADD: directional triangle (big adds or raw mode)
          const dir = m.side > 0 ? 1 : -1
          ctx.beginPath()
          ctx.moveTo(x, y - dir * r)
          ctx.lineTo(x + r * 0.9, y + dir * r * 0.8)
          ctx.lineTo(x - r * 0.9, y + dir * r * 0.8)
          ctx.closePath()
          ctx.fillStyle = m.tag === 'big_add' ? '#7dd3fc' : m.side > 0 ? '#ff657c' : '#2fd1ae'
          ctx.strokeStyle = '#0a111d'
          ctx.lineWidth = 0.9
          ctx.fill()
          ctx.stroke()
        }

        if (isFocus) focusedPts.push({ x, y, r })
        this.renderedMarkers.push({ x, y, r, marker: m })
      }

      // Draw Focus Order Lifeline connecting all visible events of the selected order
      if (focusedPts.length > 0) {
        ctx.strokeStyle = '#fef08a'
        ctx.lineWidth = 1.8
        if (focusedPts.length > 1) {
          ctx.setLineDash([4, 3])
          ctx.beginPath()
          ctx.moveTo(focusedPts[0].x, focusedPts[0].y)
          for (let i = 1; i < focusedPts.length; i++) ctx.lineTo(focusedPts[i].x, focusedPts[i].y)
          ctx.stroke()
          ctx.setLineDash([])
        }
        for (const p of focusedPts) {
          ctx.beginPath()
          ctx.arc(p.x, p.y, p.r + 3.5, 0, Math.PI * 2)
          ctx.stroke()
        }
      }
    }

    // 5. Strategy Execution Fills (from Jupyter SDK / backtest sideload)
    if (this.fills.length > 0 && f.clock === 'physical') {
      for (const fl of this.fills) {
        if (fl.tsUs < start || fl.tsUs > end) continue
        const x = xOf(fl.tsUs)
        const y = yOf(fl.price)
        ctx.fillStyle = fl.side > 0 ? '#38bdf8' : '#f472b6'
        ctx.strokeStyle = '#ffffff'
        ctx.lineWidth = 1.4
        ctx.beginPath()
        ctx.moveTo(x, y - 6.5)
        ctx.lineTo(x + 6.5, y)
        ctx.lineTo(x, y + 6.5)
        ctx.lineTo(x - 6.5, y)
        ctx.closePath()
        ctx.fill()
        ctx.stroke()
      }
    }

    // 6. Active Alpha Trigger Markers (when render === 'marker')
    if (this.layers.alpha && f.alpha && f.alpha.render === 'marker') {
      const sigs = f.alpha.signals
      for (let i = 0; i < nCols; i++) {
        const sg = sigs[i]
        if (!sg) continue
        const cx = xOf((cols.starts[i] + cols.ends[i]) * 0.5)
        const refP = cols.mid[i] || cols.m4Close[i]
        if (!refP) continue
        const cy = yOf(refP) + (sg > 0 ? 12 : -12)
        ctx.fillStyle = sg > 0 ? '#c084fc' : '#f59e0b'
        ctx.strokeStyle = '#faf5ff'
        ctx.lineWidth = 1.1
        ctx.beginPath()
        ctx.moveTo(cx, cy - 5)
        ctx.lineTo(cx + 4.5, cy)
        ctx.lineTo(cx, cy + 5)
        ctx.lineTo(cx - 4.5, cy)
        ctx.closePath()
        ctx.fill()
        ctx.stroke()
      }
    }

    ctx.restore()

    // 7. Top (>Ask10) & Bottom (<Bid10) Far-Depth Net Cancellation Overflow Radar Bands
    const topBandY = 4
    const botBandY = plot.top + plot.height + 4
    const bandH = 16

    ctx.fillStyle = 'rgba(13, 20, 34, 0.94)'
    ctx.strokeStyle = 'rgba(51, 65, 85, 0.72)'
    ctx.lineWidth = 1
    ctx.fillRect(plot.left, topBandY, plot.width, bandH)
    ctx.strokeRect(plot.left, topBandY, plot.width, bandH)
    ctx.fillRect(plot.left, botBandY, plot.width, bandH)
    ctx.strokeRect(plot.left, botBandY, plot.width, bandH)

    ctx.fillStyle = '#94a3b8'
    ctx.font = `10px ${FONT_MONO}`
    ctx.textAlign = 'left'
    ctx.textBaseline = 'middle'
    ctx.fillText('>卖10', plot.left + plot.width + 6, topBandY + bandH / 2)
    ctx.fillText('<买10', plot.left + plot.width + 6, botBandY + bandH / 2)

    const colW = Math.max(2.5, (plot.width * zoomScale) / Math.max(1, nCols))
    const isUs = cal.id === 'US_NASDAQ'
    const colSec = f.clock === 'physical' ? Math.max(1, fSpan / Math.max(1, nCols) / 1_000_000) : 5
    const cryptoScale = Math.max(1, Math.sqrt(colSec))
    const farHigh = isCrypto ? 60 * cryptoScale * qtyScale : isCme ? 150 : isUs ? 1000 : 4000
    const farLow = isCrypto ? 15 * cryptoScale * qtyScale : isCme ? 25 : isUs ? 100 : 200
    const farScale = isCrypto ? 160 * cryptoScale * qtyScale : isCme ? 450 : isUs ? 3500 : 12000
    ctx.save()
    ctx.beginPath()
    ctx.rect(plot.left, 0, plot.width, h)
    ctx.clip()
    for (let i = 0; i < nCols; i++) {
      const fAsk = cols.farCancelAsk[i]
      const fBid = cols.farCancelBid[i]
      const x = xOf(cols.starts[i])
      const bw = Math.max(2.5, xOf(cols.ends[i]) - x)
      if (x + bw < plot.left || x > plot.left + plot.width) continue
      const barDrawW = Math.min(18, Math.max(bw, colW))
      const dualSync = fAsk >= farHigh && fBid >= farHigh
      if (fAsk > farLow) {
        const hr = Math.min(1, Math.sqrt(fAsk / farScale))
        ctx.fillStyle = fAsk >= farHigh ? 'rgba(239, 68, 68, 0.92)' : 'rgba(251, 146, 60, 0.78)'
        ctx.fillRect(x, topBandY + bandH - bandH * hr, barDrawW, bandH * hr)
        if (dualSync) {
          ctx.strokeStyle = '#fde68a'
          ctx.lineWidth = 1
          ctx.strokeRect(x, topBandY + 1, barDrawW, bandH - 2)
        }
      }
      if (fBid > farLow) {
        const hr = Math.min(1, Math.sqrt(fBid / farScale))
        ctx.fillStyle = fBid >= farHigh ? 'rgba(239, 68, 68, 0.92)' : 'rgba(251, 146, 60, 0.78)'
        ctx.fillRect(x, botBandY, barDrawW, bandH * hr)
        if (dualSync) {
          ctx.strokeStyle = '#fde68a'
          ctx.lineWidth = 1
          ctx.strokeRect(x, botBandY + 1, barDrawW, bandH - 2)
        }
      }
    }
    ctx.restore()

    // 8. Right Price Axis Labels
    ctx.strokeStyle = '#1e293b'
    ctx.lineWidth = 1
    ctx.beginPath()
    ctx.moveTo(plot.left + plot.width, plot.top)
    ctx.lineTo(plot.left + plot.width, plot.top + plot.height)
    ctx.stroke()

    ctx.fillStyle = '#94a3b8'
    ctx.font = `11px ${FONT_MONO}`
    ctx.textAlign = 'left'
    ctx.textBaseline = 'middle'
    for (let tk = Math.ceil(f.priceBounds.lowTick / tickStep) * tickStep; tk <= f.priceBounds.highTick; tk += tickStep) {
      const y = yOf(tk / ps)
      if (y < plot.top + 6 || y > plot.top + plot.height - 6) continue
      ctx.fillText((tk / ps).toFixed(dec), plot.left + plot.width + 6, y)
    }

    // 9. Bottom Active Clock Axis
    ctx.fillStyle = '#94a3b8'
    ctx.textAlign = 'center'
    ctx.textBaseline = 'top'
    const nTicks = Math.max(4, Math.min(8, Math.floor(plot.width / 110)))
    const qtyUnit = calUnit(cal)
    for (let t = 0; t <= nTicks; t++) {
      const coord = start + (t / nTicks) * span
      const x = plot.left + (t / nTicks) * plot.width
      let lbl = ''
      if (f.clock === 'physical') {
        const dec = span <= 10 * 1_000_000 ? 2 : 0
        lbl = formatSessionUs(coord, dec, t === nTicks && cal.lunchFoldUs > 0 && coord === cal.lunchFoldUs, cal)
      } else if (f.clock === 'event') {
        lbl = `#${Math.round(coord).toLocaleString('en-US')}`
      } else if (qtyScale > 1) {
        const v = coord / qtyScale
        lbl = `${v >= 1000 ? `${(v / 1000).toFixed(1)}k` : v >= 10 ? v.toFixed(0) : v.toFixed(2)}${qtyUnit}`
      } else {
        lbl = `${Math.round(coord / 1000).toLocaleString('en-US')}k${qtyUnit}`
      }
      ctx.fillText(lbl, Math.max(plot.left + 32, Math.min(plot.left + plot.width - 32, x)), plot.top + plot.height + 25)
    }
  }

  private drawSubchart(dpr: number): void {
    const ctx = this.subCanvas.getContext('2d')
    if (!ctx) return
    const w = this.subStage.clientWidth || 640
    const h = this.subStage.clientHeight || 126
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0)
    ctx.clearRect(0, 0, w, h)

    const f = this.frame
    if (!f || f.empty) return
    const plotW = Math.max(1, w - PAD.left - PAD.right)
    const topPad = 10
    const plotH = Math.max(20, h - 18)
    const { start, end } = this.activeRange()
    const span = Math.max(1e-6, end - start)
    const fSpan = Math.max(1e-6, f.range.end - f.range.start)
    const xOf = (c: number) => PAD.left + ((c - start) / span) * plotW
    const cols = f.columns
    const nCols = cols.starts.length
    if (!nCols) return

    const visCols = Math.max(1, nCols * (span / fSpan))
    const barW = Math.max(1.5, Math.min(14, (plotW / visCols) * 0.72))
    const cal = f.calendar ?? DEFAULT_CN_CALENDAR
    const qtyScale = cal.qtyScale ?? 1
    const isCrypto = cal.id.startsWith('CRYPTO_')
    const isCme = cal.id.startsWith('CME_')
    let labelTop = ''
    let labelBot = ''

    // Determine visible column index window [iVis0, iVis1] so Y-axis auto-fits cleanly during 60fps zoom preview
    let iVis0 = 0
    let iVis1 = nCols - 1
    if (this.previewRange) {
      let lo = nCols
      let hi = -1
      for (let i = 0; i < nCols; i++) {
        if (cols.ends[i] >= start && cols.starts[i] <= end) {
          if (i < lo) lo = i
          if (i > hi) hi = i
        }
      }
      if (lo <= hi) {
        iVis0 = lo
        iVis1 = hi
      }
    }

    ctx.save()
    ctx.beginPath()
    ctx.rect(PAD.left, 0, plotW, h)
    ctx.clip()

    if (this.subMode === 'cvd') {
      const base = cols.cvd[iVis0] || 0
      let minV = 0
      let maxV = 0
      let maxVol = 1
      for (let i = iVis0; i <= iVis1; i++) {
        const rel = cols.cvd[i] - base
        if (rel < minV) minV = rel
        if (rel > maxV) maxV = rel
        const tv = cols.buyVol[i] + cols.sellVol[i]
        if (tv > maxVol) maxVol = tv
      }
      const vSpan = Math.max(10, maxV - minV)
      const yOf = (v: number) => topPad + plotH - ((v - minV) / vSpan) * (plotH - 8) - 4

      // Volume + cancel spike bars (use adaptive p95-like outlier threshold on high-churn Crypto L2)
      let avgCancel = 0
      if (isCrypto) {
        let sumC = 0
        for (let i = iVis0; i <= iVis1; i++) sumC += cols.cancelVol[i]
        avgCancel = sumC / Math.max(1, iVis1 - iVis0 + 1)
      }
      const cancelSpikeMin = isCrypto
        ? Math.max(50 * qtyScale, avgCancel * 3.2)
        : isCme
          ? 120
          : cal.id === 'US_NASDAQ'
            ? 800
            : 2000
      for (let i = 0; i < nCols; i++) {
        const cx = xOf((cols.starts[i] + cols.ends[i]) * 0.5)
        if (cx + barW < PAD.left || cx - barW > PAD.left + plotW) continue
        const tv = cols.buyVol[i] + cols.sellVol[i]
        if (tv > 0) {
          const bh = (tv / maxVol) * (plotH * 0.55)
          ctx.fillStyle = cols.buyVol[i] >= cols.sellVol[i] ? 'rgba(255, 98, 122, 0.36)' : 'rgba(38, 212, 174, 0.36)'
          ctx.fillRect(cx - barW / 2, topPad + plotH - bh, barW, bh)
        }
        if (cols.cancelVol[i] > maxVol * 1.4 && cols.cancelVol[i] > cancelSpikeMin) {
          ctx.fillStyle = 'rgba(239, 68, 68, 0.58)'
          ctx.fillRect(cx - Math.max(1.5, barW * 0.5), topPad + 2, Math.max(3, barW), plotH - 4)
        }
      }
      // Zero line
      const zy = yOf(0)
      ctx.strokeStyle = 'rgba(148, 163, 184, 0.22)'
      ctx.setLineDash([2, 3])
      ctx.beginPath()
      ctx.moveTo(PAD.left, zy)
      ctx.lineTo(PAD.left + plotW, zy)
      ctx.stroke()
      ctx.setLineDash([])

      // CVD line
      ctx.strokeStyle = '#38bdf8'
      ctx.lineWidth = 1.7
      ctx.beginPath()
      for (let i = 0; i < nCols; i++) {
        const cx = xOf((cols.starts[i] + cols.ends[i]) * 0.5)
        const y = yOf(cols.cvd[i] - base)
        if (i === 0) ctx.moveTo(cx, y)
        else ctx.lineTo(cx, y)
      }
      ctx.stroke()
      labelTop = fmtQty(maxV, cal, true)
      labelBot = fmtQty(minV, cal, true)
    } else if (this.subMode === 'ofi') {
      let maxAbs = 1
      for (let i = iVis0; i <= iVis1; i++) maxAbs = Math.max(maxAbs, Math.abs(cols.ofi[i]))
      const zy = topPad + plotH / 2
      ctx.strokeStyle = 'rgba(148, 163, 184, 0.25)'
      ctx.beginPath()
      ctx.moveTo(PAD.left, zy)
      ctx.lineTo(PAD.left + plotW, zy)
      ctx.stroke()
      for (let i = 0; i < nCols; i++) {
        const cx = xOf((cols.starts[i] + cols.ends[i]) * 0.5)
        if (cx + barW < PAD.left || cx - barW > PAD.left + plotW) continue
        const v = cols.ofi[i]
        const bh = (Math.abs(v) / maxAbs) * (plotH * 0.45)
        ctx.fillStyle = v >= 0 ? 'rgba(255, 98, 122, 0.72)' : 'rgba(38, 212, 174, 0.72)'
        ctx.fillRect(cx - barW / 2, v >= 0 ? zy - bh : zy, barW, bh)
      }
      labelTop = fmtQty(maxAbs, cal, true)
      labelBot = fmtQty(-maxAbs, cal, true)
    } else if (this.subMode === 'spread') {
      const dec = pxDecimals(cal)
      let maxS = 2 / pxScaleOf(cal)
      for (let i = iVis0; i <= iVis1; i++) if (cols.spread[i] > maxS) maxS = cols.spread[i]
      const yOf = (v: number) => topPad + plotH - (v / maxS) * (plotH - 8) - 4
      ctx.strokeStyle = '#fbbf24'
      ctx.lineWidth = 1.5
      ctx.beginPath()
      for (let i = 0; i < nCols; i++) {
        const cx = xOf((cols.starts[i] + cols.ends[i]) * 0.5)
        const y = yOf(cols.spread[i])
        if (i === 0) ctx.moveTo(cx, y)
        else ctx.lineTo(cx, y)
      }
      ctx.stroke()
      labelTop = maxS.toFixed(dec)
      labelBot = (0).toFixed(dec)
    }

    // Draw Active Alpha Curve on subchart whenever mode === 'alpha' OR active factor targets 'subchart'
    if (this.layers.alpha && f.alpha && (this.subMode === 'alpha' || f.alpha.render === 'subchart')) {
      const vals = f.alpha.values
      let aMin = Infinity
      let aMax = -Infinity
      for (let i = iVis0; i <= iVis1; i++) {
        const v = vals[i]
        if (v !== null && Number.isFinite(v)) {
          if (v < aMin) aMin = v
          if (v > aMax) aMax = v
        }
      }
      if (!Number.isFinite(aMin)) {
        for (const v of vals) {
          if (v !== null && Number.isFinite(v)) {
            if (v < aMin) aMin = v
            if (v > aMax) aMax = v
          }
        }
      }
      if (Number.isFinite(aMin)) {
        const aSpan = Math.max(1e-5, aMax - aMin)
        const yOfA = (v: number) => topPad + plotH - ((v - aMin) / aSpan) * (plotH - 12) - 6

        // Threshold dashed line
        if (f.alpha.threshold >= aMin && f.alpha.threshold <= aMax) {
          const ty = yOfA(f.alpha.threshold)
          ctx.strokeStyle = 'rgba(192, 132, 252, 0.45)'
          ctx.setLineDash([4, 3])
          ctx.beginPath()
          ctx.moveTo(PAD.left, ty)
          ctx.lineTo(PAD.left + plotW, ty)
          ctx.stroke()
          ctx.setLineDash([])
        }

        ctx.strokeStyle = '#c084fc'
        ctx.lineWidth = this.subMode === 'alpha' ? 2.0 : 1.5
        ctx.beginPath()
        let gap = true
        for (let i = 0; i < nCols; i++) {
          const v = vals[i]
          if (v === null || !Number.isFinite(v)) {
            gap = true
            continue
          }
          const cx = xOf((cols.starts[i] + cols.ends[i]) * 0.5)
          const y = yOfA(v)
          if (gap) ctx.moveTo(cx, y)
          else ctx.lineTo(cx, y)
          gap = false
        }
        ctx.stroke()

        // Highlight triggered points
        for (let i = 0; i < nCols; i++) {
          const sg = f.alpha.signals[i]
          const v = vals[i]
          if (!sg || v === null) continue
          const cx = xOf((cols.starts[i] + cols.ends[i]) * 0.5)
          if (cx < PAD.left - 4 || cx > PAD.left + plotW + 4) continue
          ctx.fillStyle = sg > 0 ? '#e879f9' : '#f59e0b'
          ctx.beginPath()
          ctx.arc(cx, yOfA(v), 2.8, 0, Math.PI * 2)
          ctx.fill()
        }

        if (this.subMode === 'alpha') {
          labelTop = aMax.toFixed(2)
          labelBot = aMin.toFixed(2)
        }
      }
    }

    ctx.restore()

    ctx.fillStyle = '#94a3b8'
    ctx.font = `10px ${FONT_MONO}`
    ctx.textAlign = 'left'
    ctx.textBaseline = 'middle'
    ctx.fillText(labelTop, PAD.left + plotW + 6, topPad + 8)
    ctx.fillText(labelBot, PAD.left + plotW + 6, topPad + plotH - 6)
  }

  private drawHud(
    w: number,
    h: number,
    dpr: number,
    plot: { left: number; top: number; width: number; height: number },
  ): void {
    const ctx = this.hudCanvas.getContext('2d')
    const sCtx = this.subHudCanvas.getContext('2d')
    if (!ctx || !sCtx) return
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0)
    ctx.clearRect(0, 0, w, h)

    const sw = this.subStage.clientWidth || 640
    const sh = this.subStage.clientHeight || 126
    sCtx.setTransform(dpr, 0, 0, dpr, 0, 0)
    sCtx.clearRect(0, 0, sw, sh)

    const f = this.frame
    if (!f || f.empty) {
      this.tipEl.hidden = true
      return
    }
    const { start, end } = this.activeRange()
    const span = Math.max(1e-6, end - start)
    const { low, high } = f.priceBounds
    const pSpan = Math.max(0.01, high - low)
    const xOf = (c: number) => plot.left + ((c - start) / span) * plot.width
    const yOf = (p: number) => plot.top + plot.height - ((p - low) / pSpan) * plot.height

    // Pinned vertical line
    if (this.pinnedCoord !== null && this.pinnedCoord >= start && this.pinnedCoord <= end) {
      const px = xOf(this.pinnedCoord)
      ctx.strokeStyle = '#60a5fa'
      ctx.lineWidth = 1.25
      ctx.beginPath()
      ctx.moveTo(px, plot.top)
      ctx.lineTo(px, plot.top + plot.height)
      ctx.stroke()
      ctx.fillStyle = '#60a5fa'
      ctx.fillRect(px - 3, plot.top, 6, 6)

      sCtx.strokeStyle = '#60a5fa'
      sCtx.lineWidth = 1.1
      sCtx.beginPath()
      sCtx.moveTo(px, 8)
      sCtx.lineTo(px, sh - 8)
      sCtx.stroke()
    }

    if (!this.isHovering || this.hoverColIdx < 0 || this.hoverColIdx >= f.columns.starts.length) {
      this.tipEl.hidden = true
      return
    }

    const col = this.hoverColIdx
    const colCx = xOf((f.columns.starts[col] + f.columns.ends[col]) * 0.5)
    const cx = this.previewRange ? Math.max(plot.left, Math.min(plot.left + plot.width, this.hoverX)) : colCx
    const hy = yOf(this.hoverPrice)

    // Crosshairs
    ctx.strokeStyle = 'rgba(226, 232, 240, 0.55)'
    ctx.lineWidth = 1
    ctx.setLineDash([3, 3])
    ctx.beginPath()
    ctx.moveTo(cx, plot.top)
    ctx.lineTo(cx, plot.top + plot.height)
    if (hy >= plot.top && hy <= plot.top + plot.height) {
      ctx.moveTo(plot.left, hy)
      ctx.lineTo(plot.left + plot.width, hy)
    }
    ctx.stroke()
    ctx.setLineDash([])

    // Right price pill
    const cal = f.calendar ?? DEFAULT_CN_CALENDAR
    const dec = pxDecimals(cal)
    const tagY = Math.max(plot.top + 9, Math.min(plot.top + plot.height - 9, hy))
    ctx.fillStyle = '#2563eb'
    ctx.fillRect(plot.left + plot.width + 2, tagY - 9, PAD.right - 4, 18)
    ctx.fillStyle = '#ffffff'
    ctx.font = `11px ${FONT_MONO}`
    ctx.textAlign = 'left'
    ctx.textBaseline = 'middle'
    ctx.fillText(this.hoverPrice.toFixed(dec), plot.left + plot.width + 6, tagY)

    // Synced subchart crosshair
    sCtx.strokeStyle = 'rgba(226, 232, 240, 0.55)'
    sCtx.lineWidth = 1
    sCtx.setLineDash([3, 3])
    sCtx.beginPath()
    sCtx.moveTo(cx, 8)
    sCtx.lineTo(cx, sh - 8)
    sCtx.stroke()
    sCtx.setLineDash([])

    // Trust-Contract Hover Tooltip disclosing real column compression & flow breakdown
    const isCrypto = cal.id.startsWith('CRYPTO_')
    const cur = cal.currency
    const unit = calUnit(cal)
    const meta = f.columns.meta[col]
    const hit = this.markerAt(this.hoverX, this.hoverY)
    const rows: [string, string][] = []
    if (hit) {
      const kLabel = ['新增', '成交', '撤单'][hit.kind]
      const agLabel =
        hit.kind === 1
          ? hit.orderId === 0
            ? isCrypto
              ? hit.aggressor > 0
                ? '主买'
                : hit.aggressor < 0
                  ? '主卖'
                  : '成交'
              : '隐藏冰山'
            : hit.aggressor > 0
              ? '主买'
              : hit.aggressor < 0
                ? '主卖'
                : '竞价'
          : hit.side > 0
            ? '买盘'
            : '卖盘'
      rows.push(
        [`${agLabel} · ${kLabel}`, hit.orderId > 0 ? `#${hit.orderId}` : isCrypto ? 'Binance L2' : 'Hidden (Type 5)'],
        ['价格 × 数量', `${cur}${hit.price.toFixed(dec)} × ${fmtQty(hit.qty, cal)}${unit}`],
        ['委托剩余', `${fmtQty(hit.left, cal)} ${unit}`],
      )
    } else {
      rows.push(
        ['区间事件', `${meta.events.toLocaleString('en-US')} 笔`],
        ['M4 OHLC', `${cur}${f.columns.m4Open[col].toFixed(dec)} / ${f.columns.m4High[col].toFixed(dec)} / ${f.columns.m4Low[col].toFixed(dec)} / ${f.columns.m4Close[col].toFixed(dec)}`],
        ['主买 / 主卖', `${fmtQty(f.columns.buyVol[col], cal)} / ${fmtQty(f.columns.sellVol[col], cal)} ${unit}`],
        ['撤单总量', `${fmtQty(f.columns.cancelVol[col], cal)} ${unit}`],
      )
      if (f.columns.farCancelAsk[col] > 0 || f.columns.farCancelBid[col] > 0) {
        rows.push([
          '远端净撤 (>10档)',
          `卖:${fmtQty(f.columns.farCancelAsk[col], cal)} 买:${fmtQty(f.columns.farCancelBid[col], cal)}`,
        ])
      }
      if (f.alpha && f.alpha.values[col] !== null) {
        rows.push([f.alpha.name.slice(0, 12), Number(f.alpha.values[col]).toFixed(3)])
      }
    }

    this.tipEl.innerHTML =
      `<strong>${hit ? hit.timeStr : `${meta.tStart} → ${meta.tEnd}`}</strong>` +
      rows.map(([k, v]) => `<div><span>${k}</span><b>${v}</b></div>`).join('') +
      `<em>${hit ? (hit.orderId > 0 ? '单击查看委托完整轨迹' : '单击固定该时刻盘口') : '单击固定盘口 · 双击 6× 放大'}</em>`
    this.tipEl.hidden = false
    const tipW = this.tipEl.offsetWidth || 210
    const tipH = this.tipEl.offsetHeight || 110
    const lx = cx + tipW + 24 < w ? cx + 14 : Math.max(4, cx - tipW - 14)
    const ly = Math.max(4, Math.min(h - tipH - 4, this.hoverY - tipH / 2))
    this.tipEl.style.left = `${lx}px`
    this.tipEl.style.top = `${ly}px`
  }

  static get FULL_DAY_US(): number {
    return FULL_DAY_US
  }
}

/**
 * Draw v0.5 Selected Order Rank Step (买1↔买2↔买3) + Live FIFO Queue-Ahead Consumption Sub-Track.
 */
export function drawOrderTrajectory(
  canvas: HTMLCanvasElement,
  lc: OrderLifecyclePayload,
  visibleRange?: { start: number; end: number },
  calendar?: MarketCalendarInfo | null,
): void {
  const dpr = Math.min(window.devicePixelRatio || 1, 2)
  const w = Math.max(320, canvas.clientWidth || 640)
  const h = Math.max(96, canvas.clientHeight || 110)
  canvas.width = Math.round(w * dpr)
  canvas.height = Math.round(h * dpr)
  const ctx = canvas.getContext('2d')
  if (!ctx) return
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0)
  ctx.clearRect(0, 0, w, h)

  const traj = lc.trajectory ?? []
  const padL = 42
  const padR = 64
  const padT = 14
  const padB = 20
  const plotW = Math.max(10, w - padL - padR)
  const plotH = Math.max(20, h - padT - padB)

  if (!traj.length) {
    ctx.fillStyle = '#94a3b8'
    ctx.font = `11px ${FONT_MONO}`
    ctx.fillText('该委托在队列中无驻留排队轨迹（即时成交或集合竞价）', padL, padT + plotH / 2)
    return
  }

  const t0 = visibleRange ? visibleRange.start : lc.startUs
  const t1 = visibleRange ? visibleRange.end : Math.max(lc.endUs, lc.startUs + 1_000_000)
  const tSpan = Math.max(1, t1 - t0)
  const maxAhead = Math.max(100, ...traj.map((p) => p.queueAhead))
  const maxRank = Math.max(5, Math.min(12, ...traj.map((p) => Math.max(1, p.rank))))
  const xOf = (us: number) => padL + ((us - t0) / tSpan) * plotW
  const yAhead = (q: number) => padT + plotH - (q / maxAhead) * plotH
  const yRank = (r: number) => padT + ((Math.min(maxRank, Math.max(1, r)) - 1) / Math.max(1, maxRank - 1)) * plotH

  // Grid lines
  ctx.strokeStyle = 'rgba(148, 163, 184, 0.14)'
  ctx.lineWidth = 1
  for (let i = 0; i <= 2; i++) {
    const y = padT + (plotH * i) / 2
    ctx.beginPath()
    ctx.moveTo(padL, y)
    ctx.lineTo(padL + plotW, y)
    ctx.stroke()
  }

  ctx.save()
  ctx.beginPath()
  ctx.rect(padL, padT - 4, plotW, plotH + 8)
  ctx.clip()

  // Queue-Ahead area fill + sky curve
  ctx.beginPath()
  for (let i = 0; i < traj.length; i++) {
    const x = xOf(traj[i].tsUs)
    const y = yAhead(traj[i].queueAhead)
    if (i === 0) {
      ctx.moveTo(x, padT + plotH)
      ctx.lineTo(x, y)
    } else {
      ctx.lineTo(x, yAhead(traj[i - 1].queueAhead))
      ctx.lineTo(x, y)
    }
  }
  const lastX = xOf(traj[traj.length - 1].tsUs)
  ctx.lineTo(lastX, padT + plotH)
  ctx.closePath()
  ctx.fillStyle = 'rgba(56, 189, 248, 0.16)'
  ctx.fill()

  ctx.beginPath()
  for (let i = 0; i < traj.length; i++) {
    const x = xOf(traj[i].tsUs)
    const y = yAhead(traj[i].queueAhead)
    if (i === 0) ctx.moveTo(x, y)
    else {
      ctx.lineTo(x, yAhead(traj[i - 1].queueAhead))
      ctx.lineTo(x, y)
    }
  }
  ctx.strokeStyle = '#38bdf8'
  ctx.lineWidth = 1.6
  ctx.stroke()

  // Rank step curve (gold, Rank 1 at top!)
  ctx.beginPath()
  for (let i = 0; i < traj.length; i++) {
    const x = xOf(traj[i].tsUs)
    const y = yRank(traj[i].rank)
    if (i === 0) ctx.moveTo(x, y)
    else {
      ctx.lineTo(x, yRank(traj[i - 1].rank))
      ctx.lineTo(x, y)
    }
  }
  ctx.strokeStyle = '#fbbf24'
  ctx.lineWidth = 1.5
  ctx.setLineDash([4, 2])
  ctx.stroke()
  ctx.setLineDash([])

  // Event dots for fills/cancels of this order
  for (const ev of lc.events) {
    const x = xOf(ev.tsUs)
    if (x < padL - 2 || x > padL + plotW + 2) continue
    ctx.fillStyle = ev.kind === 1 ? '#26d4ae' : ev.kind === 2 ? '#ef4444' : '#7dd3fc'
    ctx.beginPath()
    ctx.arc(x, padT + plotH - 4, 3.2, 0, Math.PI * 2)
    ctx.fill()
  }
  ctx.restore()

  // Axes labels
  const sidePrefix = lc.side > 0 ? '买' : '卖'
  ctx.font = `10px ${FONT_MONO}`
  ctx.fillStyle = '#fbbf24'
  ctx.textAlign = 'right'
  ctx.textBaseline = 'middle'
  ctx.fillText(`${sidePrefix}1`, padL - 6, padT + 2)
  ctx.fillText(`${sidePrefix}${maxRank}`, padL - 6, padT + plotH - 2)

  const unit = calUnit(calendar)
  ctx.fillStyle = '#38bdf8'
  ctx.textAlign = 'left'
  ctx.fillText(`${fmtQty(maxAhead, calendar)}${unit}`, padL + plotW + 6, padT + 2)
  ctx.fillText('队头 0', padL + plotW + 6, padT + plotH - 2)

  ctx.fillStyle = '#94a3b8'
  ctx.textAlign = 'left'
  ctx.textBaseline = 'top'
  ctx.fillText(formatSessionUs(t0, 1, false, calendar), padL, padT + plotH + 5)
  ctx.textAlign = 'right'
  ctx.fillText(formatSessionUs(t1, 1, false, calendar), padL + plotW, padT + plotH + 5)
}

/**
 * Draw v0.5 Single-Price Lossless Diverging Delta Strip (+ADD up / -FILL solid down / -CANCEL hollow down + Level Qty contour).
 */
export function drawPriceDeltaStrip(
  canvas: HTMLCanvasElement,
  strip: PriceStripPayload,
  calendar?: MarketCalendarInfo | null,
): void {
  const dpr = Math.min(window.devicePixelRatio || 1, 2)
  const w = Math.max(320, canvas.clientWidth || 640)
  const h = Math.max(100, canvas.clientHeight || 116)
  canvas.width = Math.round(w * dpr)
  canvas.height = Math.round(h * dpr)
  const ctx = canvas.getContext('2d')
  if (!ctx) return
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0)
  ctx.clearRect(0, 0, w, h)

  const padL = 56
  const padR = 76
  const padT = 12
  const padB = 20
  const plotW = Math.max(10, w - padL - padR)
  const plotH = Math.max(20, h - padT - padB)
  const yMid = padT + plotH * 0.52

  if (!strip.bars.length) {
    const cur = calendar?.currency ?? '¥'
    const dec = pxDecimals(calendar)
    ctx.fillStyle = '#94a3b8'
    ctx.font = `11px ${FONT_MONO}`
    ctx.fillText(`视口内价位 ${cur}${strip.price.toFixed(dec)} 无新增 / 成交 / 撤单变动`, padL, yMid)
    return
  }

  let maxDelta = 100
  let maxLvl = 100
  for (const b of strip.bars) {
    maxDelta = Math.max(maxDelta, b.addQty, b.fillQty + b.cancelQty)
    maxLvl = Math.max(maxLvl, b.levelQty)
  }

  // Center zero axis
  ctx.strokeStyle = 'rgba(148, 163, 184, 0.35)'
  ctx.lineWidth = 1
  ctx.beginPath()
  ctx.moveTo(padL, yMid)
  ctx.lineTo(padL + plotW, yMid)
  ctx.stroke()

  const n = strip.bars.length
  const stepX = plotW / Math.max(1, n)
  const barW = Math.max(2, Math.min(10, stepX * 0.72))
  const halfH = plotH * 0.44

  for (let i = 0; i < n; i++) {
    const b = strip.bars[i]
    const cx = padL + (i + 0.5) * stepX
    if (b.addQty > 0) {
      const bh = Math.max(2, (b.addQty / maxDelta) * halfH)
      ctx.fillStyle = 'rgba(125, 211, 252, 0.85)'
      ctx.fillRect(cx - barW / 2, yMid - bh, barW, bh)
    }
    let downY = yMid
    if (b.fillQty > 0) {
      const fh = Math.max(2, (b.fillQty / maxDelta) * halfH)
      ctx.fillStyle = b.side > 0 ? 'rgba(255, 98, 122, 0.88)' : 'rgba(38, 212, 174, 0.88)'
      ctx.fillRect(cx - barW / 2, downY, barW, fh)
      downY += fh
    }
    if (b.cancelQty > 0) {
      const ch = Math.max(2, (b.cancelQty / maxDelta) * halfH)
      ctx.strokeStyle = '#f87171'
      ctx.lineWidth = 1.25
      ctx.strokeRect(cx - barW / 2 + 0.5, downY + 0.5, Math.max(1, barW - 1), Math.max(1, ch - 1))
    }
  }

  // Cumulative Level Qty Contour
  ctx.strokeStyle = 'rgba(248, 250, 252, 0.85)'
  ctx.lineWidth = 1.35
  ctx.beginPath()
  for (let i = 0; i < n; i++) {
    const cx = padL + (i + 0.5) * stepX
    const y = padT + plotH - (strip.bars[i].levelQty / maxLvl) * plotH
    if (i === 0) ctx.moveTo(cx, y)
    else ctx.lineTo(cx, y)
  }
  ctx.stroke()

  // Labels
  ctx.font = `10px ${FONT_MONO}`
  ctx.textAlign = 'right'
  ctx.textBaseline = 'middle'
  ctx.fillStyle = '#7dd3fc'
  ctx.fillText(fmtQty(maxDelta, calendar, true), padL - 6, padT + 4)
  ctx.fillStyle = '#fca5a5'
  ctx.fillText(fmtQty(-maxDelta, calendar, true), padL - 6, padT + plotH - 4)

  ctx.textAlign = 'left'
  ctx.fillStyle = '#e2e8f0'
  ctx.fillText(`余量${fmtQty(maxLvl, calendar)}`, padL + plotW + 6, padT + 4)
  ctx.fillText('0', padL + plotW + 6, padT + plotH - 4)

  ctx.fillStyle = '#94a3b8'
  ctx.textBaseline = 'top'
  ctx.fillText(strip.bars[0].timeStr.slice(0, 12), padL, padT + plotH + 5)
  ctx.textAlign = 'right'
  ctx.fillText(strip.bars[n - 1].timeStr.slice(0, 12), padL + plotW, padT + plotH + 5)
}
