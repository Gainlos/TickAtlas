import { BridgeClient } from './protocol/client.ts'
import type {
  AggMode,
  AlphaGrid,
  AlphaTemplate,
  BatchAlphaPayload,
  CatalogScanPayload,
  ClockMode,
  DiagnosticsPayload,
  FactorComparePayload,
  FactorMeta,
  FramePayload,
  LiveMonitorPayload,
  OrderLifecyclePayload,
  PriceStripPayload,
  SessionSummary,
  SubchartMode,
  TapeFilter,
} from './protocol/types.ts'
import {
  drawOrderTrajectory,
  drawPriceDeltaStrip,
  formatSessionUs,
  WorkbenchCanvas,
} from './renderer/workbench_canvas.ts'
import {
  escapeHtml,
  fmtNum,
  renderAlphaLab,
  renderAuditPanel,
  renderBatchLab,
  renderCatalogResults,
  renderDomPanel,
  renderLiveMonitor,
  renderOrderLifecycleModal,
  renderTapeRows,
} from './ui/panels.ts'

const $ = <T extends HTMLElement = HTMLElement>(id: string) => document.getElementById(id) as T
const SECOND = 1_000_000
const CONTINUOUS_START = 900 * SECOND
const TRADING_END = 15300 * SECOND

const client = new BridgeClient()

const stage = new WorkbenchCanvas({
  mainStage: $('mainStage'),
  subStage: $('subStage'),
  glCanvas: $<HTMLCanvasElement>('glCanvas'),
  overlayCanvas: $<HTMLCanvasElement>('overlayCanvas'),
  hudCanvas: $<HTMLCanvasElement>('hudCanvas'),
  subCanvas: $<HTMLCanvasElement>('subCanvas'),
  subHudCanvas: $<HTMLCanvasElement>('subHudCanvas'),
  overviewCanvas: $<HTMLCanvasElement>('overviewCanvas'),
  tipEl: $('hoverTip'),
  onTelemetry(snap) {
    const dot = $('perfDot')
    const st = $('perfState')
    if (snap.state === 'idle') {
      dot.className = 'dot idle'
      st.textContent = '静止休眠 (0% GPU)'
      $('perfFps').textContent = 'IDLE'
      $('perfGl').textContent = '0.00 ms'
    } else if (snap.state === 'hud_only') {
      dot.className = 'dot hud'
      st.textContent = '仅 HUD 脏 (WebGL 零重绘)'
      $('perfFps').textContent = `${snap.fps} fps`
      $('perfGl').textContent = '0.00 ms (跳过)'
    } else {
      dot.className = 'dot gl'
      st.textContent = snap.state === 'gl_only' ? 'WebGL 60fps 预览 / 增益重绘' : '全管线重绘 (GL+2D+HUD)'
      $('perfFps').textContent = `${snap.fps} fps`
      $('perfGl').textContent = `${snap.glMs.toFixed(2)} ms`
    }
    $('perfTotal').textContent = `${snap.frameMs.toFixed(2)} ms`
    $('perfGlCnt').textContent = `(重绘${snap.glDraws}/跳过${snap.glSkips})`
    $('perfHud').textContent = `${snap.hudMs.toFixed(2)} ms`
    $('perfVis').textContent = fmtNum(snap.visibleEvents)
    $('perfVram').textContent = `${snap.vramKB} KB (${snap.texW}×${snap.texH})`
    $('badgeEngine').textContent = snap.backend
  },
})

const state: {
  appMode: 'research' | 'live'
  summary: SessionSummary | null
  frame: FramePayload | null
  clock: ClockMode
  agg: AggMode
  subMode: SubchartMode
  domMode: 'l2' | 'l3'
  viewStart: number | undefined
  viewEnd: number | undefined
  focusOrderId: number | null
  activeLifecycle: OrderLifecyclePayload | null
  activeStripTick: number | null
  activeStrip: PriceStripPayload | null
  pinnedEventIdx: number | null
  pinnedCoord: number | null
  tapeFilter: TapeFilter
  tapePage: number
  tapeTotal: number
  templates: Record<string, AlphaTemplate>
  diagHorizon: number
  diagLatency: number
  caseTab: 'worstMisses' | 'bestHits' | 'extremes'
  compareOtherId: string
  compareResult: FactorComparePayload | null
  batchResult: BatchAlphaPayload | null
  lastCatalog: CatalogScanPayload | null
  liveData: LiveMonitorPayload | null
  exportPayload: { filename: string; code: string } | null
} = {
  appMode: 'research',
  summary: null,
  frame: null,
  clock: 'physical',
  agg: 'tw_avg',
  subMode: 'cvd',
  domMode: 'l3',
  viewStart: CONTINUOUS_START,
  viewEnd: TRADING_END,
  focusOrderId: null,
  activeLifecycle: null,
  activeStripTick: null,
  activeStrip: null,
  pinnedEventIdx: null,
  pinnedCoord: null,
  tapeFilter: 'all',
  tapePage: 0,
  tapeTotal: 0,
  templates: {},
  diagHorizon: 30,
  diagLatency: 0,
  caseTab: 'worstMisses',
  compareOtherId: '',
  compareResult: null,
  batchResult: null,
  lastCatalog: null,
  liveData: null,
  exportPayload: null,
}

let frameAbort: AbortController | null = null
let bookAbort: AbortController | null = null
let toastTimer = 0
let hoverBookTimer = 0
let wheelFetchTimer = 0
let lastDragFetchAt = 0

function toast(msg: string) {
  $('toast').textContent = msg
  $('toast').hidden = false
  clearTimeout(toastTimer)
  toastTimer = window.setTimeout(() => ($('toast').hidden = true), 4200)
}

function setLoading(on: boolean, msg = '正在处理数据…') {
  $('loadingMsg').textContent = msg
  $('loadingBanner').hidden = !on
}

// Dialog light-dismiss fallback for browsers without native closedby support
for (const dlg of document.querySelectorAll<HTMLDialogElement>('dialog')) {
  if (!('closedBy' in HTMLDialogElement.prototype)) {
    dlg.addEventListener('click', (e) => {
      if (e.target !== dlg) return
      const r = dlg.getBoundingClientRect()
      const inside = r.top <= e.clientY && e.clientY <= r.bottom && r.left <= e.clientX && e.clientX <= r.right
      if (!inside) dlg.close()
    })
  }
  dlg.querySelector('[data-close]')?.addEventListener('click', () => dlg.close())
}

// Modern Invoker Commands Copy Button + CommandEvent Fallback
const copyTimers = new WeakMap<HTMLElement, number>()
let lastCopyMsg = ''
function reportCopy(btn: HTMLElement, ok: boolean) {
  const tip = btn.nextElementSibling as HTMLElement | null
  clearTimeout(copyTimers.get(btn))
  btn.removeAttribute('data-copied')
  btn.removeAttribute('data-failed')
  let msg = ok ? '已复制' : '复制失败'
  if (msg === lastCopyMsg) msg += '\u00A0'
  lastCopyMsg = msg
  if (tip) tip.textContent = ''
  void btn.offsetWidth
  btn.setAttribute(ok ? 'data-copied' : 'data-failed', '')
  requestAnimationFrame(() => {
    if (tip) tip.textContent = msg
  })
  copyTimers.set(
    btn,
    window.setTimeout(() => {
      btn.removeAttribute('data-copied')
      btn.removeAttribute('data-failed')
      if (tip) tip.textContent = ''
    }, 2000),
  )
}
async function executeCopy(btn: HTMLElement, target: HTMLElement) {
  const text = target.matches('input, textarea')
    ? (target as HTMLInputElement | HTMLTextAreaElement).value
    : target.innerText.trim()
  if (!text) return
  try {
    await navigator.clipboard.writeText(text)
    reportCopy(btn, true)
  } catch {
    reportCopy(btn, false)
  }
}
if ('CommandEvent' in window) {
  document.addEventListener(
    'command',
    (ev) => {
      const ce = ev as Event & { command?: string; source?: HTMLElement }
      if (ce.command === '--copy' && ce.source && ev.target instanceof HTMLElement) {
        void executeCopy(ce.source, ev.target)
      }
    },
    true,
  )
} else {
  document.addEventListener('click', (ev) => {
    if (ev.defaultPrevented) return
    const btn = (ev.target as HTMLElement).closest<HTMLElement>('button[command="--copy"]')
    if (!btn) return
    const targetId = btn.getAttribute('commandfor')
    const target = targetId ? document.getElementById(targetId) : null
    if (target) void executeCopy(btn, target)
  })
}

// Accessible tablists (Bottom & Right panels)
function setupTabs(attrName: 'bpanel' | 'rpanel') {
  const tabs = Array.from(document.querySelectorAll<HTMLButtonElement>(`[role="tab"][data-${attrName}]`))
  const activate = (tab: HTMLButtonElement) => {
    for (const t of tabs) {
      const sel = t === tab
      t.setAttribute('aria-selected', String(sel))
      const panelId = t.dataset[attrName]!
      $(panelId).hidden = !sel
    }
    tab.scrollIntoView({ block: 'nearest', inline: 'nearest' })
  }
  for (const t of tabs) {
    t.addEventListener('click', () => activate(t))
  }
}
setupTabs('bpanel')
setupTabs('rpanel')

// Top-Level App Mode Switcher: Research Workbench <-> v0.6 Live Multi-Symbol Monitor
async function switchAppMode(mode: 'research' | 'live') {
  state.appMode = mode
  $('btnModeResearch').classList.toggle('active', mode === 'research')
  $('btnModeLive').classList.toggle('active', mode === 'live')
  $('researchView').hidden = mode !== 'research'
  $('liveView').hidden = mode !== 'live'
  if (mode === 'live') {
    setLoading(true, '初始化 4 路同源 Rust L3 实时监控流…')
    try {
      const status = await client.liveStatus()
      updateLiveUI(status)
      client.subscribeLive((data) => updateLiveUI(data))
    } catch (err) {
      toast(`实时监控初始化失败: ${(err as Error).message}`)
    } finally {
      setLoading(false)
    }
  } else {
    client.unsubscribeLive()
    stage.resize()
    if (state.summary) stage.drawOverview(state.summary)
  }
}

function updateLiveUI(data: LiveMonitorPayload) {
  state.liveData = data
  $('liveNavDot').className = data.running ? 'live-dot on' : 'live-dot'
  $('liveStatusLabel').textContent = data.running ? `实时推流运行中 (${data.speed}×)` : '实时流已暂停'
  $('btnLiveToggle').textContent = data.running ? '暂停实时监控流' : '启动实时监控流'
  $<HTMLSelectElement>('liveSpeedSelect').value = String(data.speed)
  renderLiveMonitor(data, $('liveCardsGrid'), $('liveAlertsFeed'))
}

$('btnModeResearch').addEventListener('click', () => void switchAppMode('research'))
$('btnModeLive').addEventListener('click', () => void switchAppMode('live'))
$('btnBackResearch').addEventListener('click', () => void switchAppMode('research'))

$('btnLiveToggle').addEventListener('click', async () => {
  try {
    if (state.liveData?.running) {
      updateLiveUI(await client.liveStop())
    } else {
      const spd = parseFloat($<HTMLSelectElement>('liveSpeedSelect').value) || 25
      updateLiveUI(await client.liveStart(spd))
    }
  } catch (err) {
    toast((err as Error).message)
  }
})

$('liveSpeedSelect').addEventListener('change', async (e) => {
  const spd = parseFloat((e.target as HTMLSelectElement).value) || 25
  if (state.liveData?.running) {
    updateLiveUI(await client.liveStart(spd))
  }
})

for (const liveElId of ['liveCardsGrid', 'liveAlertsFeed']) {
  $(liveElId).addEventListener('click', async (e) => {
    const btn = (e.target as HTMLElement).closest<HTMLElement>('[data-live-open]')
    if (!btn) return
    const sym = btn.dataset.liveOpen!
    setLoading(true, `从实时流切入 ${sym} 完整 L3 微观复盘…`)
    try {
      const sum = await client.liveOpenSession(sym)
      await switchAppMode('research')
      await activateSession(sum)
      toast(`已打开 ${sym} 完整 L3 盘口复盘会话`)
    } catch (err) {
      toast((err as Error).message)
    } finally {
      setLoading(false)
    }
  })
}

async function refreshSessionDropdown() {
  const { sessions } = await client.listSessions()
  const sel = $<HTMLSelectElement>('sessionSelect')
  sel.innerHTML = sessions
    .map(
      (s) =>
        `<option value="${escapeHtml(s.sessionId)}" ${s.sessionId === state.summary?.sessionId ? 'selected' : ''}>${escapeHtml(s.label)} · ${fmtNum(s.events)}笔</option>`,
    )
    .join('')
}

function renderSummaryHeader(s: SessionSummary) {
  const st = s.stats
  const chg = st.close - st.open
  const pct = st.open > 0 ? (chg / st.open) * 100 : 0
  $('kpiClose').textContent = st.close > 0 ? st.close.toFixed(2) : '—'
  $('kpiClose').className = chg >= 0 ? 'bid' : 'ask'
  $('kpiChange').textContent = st.open > 0 ? `${chg >= 0 ? '+' : ''}${chg.toFixed(2)} (${pct >= 0 ? '+' : ''}${pct.toFixed(2)}%)` : '无成交'
  $('kpiChange').className = chg >= 0 ? 'bid' : 'ask'
  $('kpiOpen').textContent = st.open > 0 ? st.open.toFixed(2) : '—'
  $('kpiHigh').textContent = st.high > 0 ? st.high.toFixed(2) : '—'
  $('kpiLow').textContent = st.low > 0 ? st.low.toFixed(2) : '—'
  $('kpiLimits').textContent =
    st.limitUp && st.limitDown ? `${st.limitUp.toFixed(2)} / ${st.limitDown.toFixed(2)}` : '—'
  $('kpiVol').textContent = fmtNum(st.totalVol)
  $('kpiCvd').textContent = `${st.cvd >= 0 ? '+' : ''}${fmtNum(st.cvd)}`
  $('kpiCvd').className = st.cvd >= 0 ? 'bid' : 'ask'
  $('kpiEvents').textContent = fmtNum(st.events)

  const capTxt = `${s.exchange} · ${s.capabilities.hasOrderLifecycle ? 'L3' : 'L2'}${s.capabilities.hasAggressor ? '+真主被动' : '+MBP快照'}`
  $('badgeExchange').textContent = capTxt
  $('badgeCore').textContent =
    st.engineBackend === 'rust-l3-core' || st.engineBackend === 'rust_l3_core'
      ? 'Rust L3 Core'
      : st.engineBackend || 'L2 Engine'
  $('badgeCache').hidden = !s.fromCache

  renderAuditPanel(s.capabilities, s.audit, s.sessionId, $('auditContainer'), st.engineBackend, s.fromCache)
  $('sdkDialogBody').innerHTML = `
    <p class="muted" style="margin-bottom:10px">在任意 Python 脚本或 Jupyter Notebook 中实时连接当前本地 Bridge（<code>http://127.0.0.1:8765</code>），推送外部回测/ML因子、执行跨日 ICIR 批量评估、或推流至 v0.6 实时监控：</p>
    <div class="sdk-snippet">
      <div class="sdk-head">快速联调代码（当前会话 ${escapeHtml(s.sessionId)}）</div>
      <pre>import tickatlas_bridge as ta

client = ta.connect("http://127.0.0.1:8765")
session = client.attach("${escapeHtml(s.sessionId)}")

# 1. 推送外部回测/ML因子（DuckDB ASOF 严格因果对齐 + L3 Maker 排队模拟）
res = session.push_factor(
    name="LightGBM_Alpha_500ms",
    timestamps=df["time"],
    values=df["pred"],
    signals=df["signal"],
    render="subchart",
    direction=1,
)
print(res["diagnostics"]["maker"])

# 2. 跨日批量回测 ICIR &amp; 导出 Polars 代码
batch = client.batch_alpha("ofi_1 / (ask1_qty + bid1_qty + 1.0)", name="OFI_Norm", grid="500ms")
print(batch["aggregate"])

# 3. 推送策略成交回报做微观滑点归因
session.push_fills([
    {"time": "09:48:15", "side": "S", "price": 25.37, "qty": 500, "label": "Entry#1"},
])</pre>
    </div>
  `
  renderFactorSelector()
  renderBatchLab(state.batchResult, $('batchLabBody'))
  stage.drawOverview(s)
}

function activeFactor(): FactorMeta | null {
  const s = state.summary
  if (!s || !s.activeFactorId) return null
  return s.factors.find((f) => f.id === s.activeFactorId) ?? null
}

function renderFactorSelector() {
  const s = state.summary
  const sel = $<HTMLSelectElement>('factorSelect')
  if (!s || !s.factors.length) {
    sel.innerHTML = '<option value="">无已注册因子</option>'
    renderAlphaLab(null, null, state.caseTab, [], null, '', $('alphaLabBody'))
    return
  }
  sel.innerHTML =
    '<option value="">（不叠加因子）</option>' +
    s.factors
      .map(
        (f) =>
          `<option value="${escapeHtml(f.id)}" ${f.id === s.activeFactorId ? 'selected' : ''}>${escapeHtml(f.name)} [${f.grid} · ${f.causality.passed ? '因果✓' : '⚠泄露'}]</option>`,
      )
      .join('')
  const cur = activeFactor()
  renderAlphaLab(
    cur,
    cur?.diagnostics ?? null,
    state.caseTab,
    s.factors,
    state.compareResult,
    state.compareOtherId,
    $('alphaLabBody'),
  )
}

async function refreshActivePriceStrip() {
  const s = state.summary
  const f = state.frame
  if (!s || !f || state.activeStripTick === null) return
  const startUs = f.clock === 'physical' ? f.range.start : 0
  const endUs = f.clock === 'physical' ? f.range.end : TRADING_END
  try {
    const strip = await client.getPriceStrip(s.sessionId, state.activeStripTick, startUs, endUs)
    state.activeStrip = strip
    $('priceStripPanel').hidden = false
    $('priceStripTitle').textContent = `单价位差分带 · ¥${strip.price.toFixed(2)} (${fmtNum(strip.totalEvents)} 笔事件)`
    $('priceStripBadge').textContent = strip.isLossless ? '1:1 无损逐笔' : `高密聚合 (${strip.bars.length}柱)`
    $('priceStripBadge').className = strip.isLossless ? 'badge emerald' : 'badge amber'
    drawPriceDeltaStrip($<HTMLCanvasElement>('priceStripCanvas'), strip)
  } catch (err) {
    toast(`单价位差分加载失败: ${(err as Error).message}`)
  }
}

function redrawMicroTracks() {
  if (state.activeLifecycle && !$('orderTrackPanel').hidden) {
    const range =
      state.frame && state.frame.clock === 'physical'
        ? { start: state.frame.range.start, end: state.frame.range.end }
        : undefined
    drawOrderTrajectory($<HTMLCanvasElement>('orderTrackCanvas'), state.activeLifecycle, range)
  }
  if (state.activeStrip && !$('priceStripPanel').hidden) {
    drawPriceDeltaStrip($<HTMLCanvasElement>('priceStripCanvas'), state.activeStrip)
  }
}

async function fetchFrame(refreshTape = true) {
  const s = state.summary
  if (!s) return
  frameAbort?.abort()
  frameAbort = new AbortController()
  try {
    const f = await client.getFrame(
      s.sessionId,
      {
        clock: state.clock,
        start: state.viewStart,
        end: state.viewEnd,
        agg: state.agg,
        maxCols: Math.min(640, Math.max(240, Math.round(stage.plotWidth() * 0.75))),
        focusOrderId: state.focusOrderId,
      },
      frameAbort.signal,
    )
    state.frame = f
    if (!f.empty) {
      state.viewStart = f.range.start
      state.viewEnd = f.range.end
    }
    stage.setFrame(f, s.fills, state.focusOrderId)
    updateTrustAndRangeUI(f)
    redrawMicroTracks()
    if (state.activeStripTick !== null && refreshTape) {
      void refreshActivePriceStrip()
    }
    if (refreshTape) {
      state.tapePage = 0
      void fetchTape()
    }
    const targetIdx = state.pinnedEventIdx ?? (f.eventRange.stop > 0 ? f.eventRange.stop - 1 : 0)
    void fetchBook(targetIdx)
  } catch (err) {
    if ((err as Error).name !== 'AbortError') toast(`视窗计算失败: ${(err as Error).message}`)
  }
}

function updateTrustAndRangeUI(f: FramePayload) {
  const badge = $('badgeFidelity')
  if (f.trust.isLossless) {
    badge.textContent = `1:1 无损逐笔 · ${f.trust.timeStandard}`
    badge.className = 'badge emerald'
  } else {
    const aggName = f.agg === 'tw_avg' ? '均量 TW-Avg' : f.agg === 'max' ? '峰值 Max' : '列末 Last'
    badge.textContent = `${aggName} · M4极值保真 · ${f.trust.stepLabel}`
    badge.className = 'badge amber'
  }

  if (f.clock === 'physical') {
    const span = f.range.end - f.range.start
    const dec = span <= 10 * SECOND ? 3 : 0
    $('rangeText').textContent = `${formatSessionUs(f.range.start, dec)} → ${formatSessionUs(f.range.end, dec, true)} · ${fmtNum(f.eventRange.visible)} 笔`
    const full = WorkbenchCanvas.FULL_DAY_US
    const leftPct = Math.max(0, Math.min(100, (f.range.start / full) * 100))
    const widthPct = Math.max(0.8, Math.min(100 - leftPct, ((f.range.end - f.range.start) / full) * 100))
    $('brushSel').style.left = `${leftPct}%`
    $('brushSel').style.width = `${widthPct}%`
  } else if (f.clock === 'event') {
    $('rangeText').textContent = `事件序号 #${fmtNum(f.range.start)} → #${fmtNum(f.range.end)} · ${fmtNum(f.eventRange.visible)} 笔`
  } else {
    $('rangeText').textContent = `累计成交量 ${fmtNum(f.range.start)} → ${fmtNum(f.range.end)} 手 · ${fmtNum(f.eventRange.visible)} 笔`
  }

  const chip = $('focusOrderChip')
  if (state.focusOrderId) {
    chip.hidden = false
    chip.textContent = `追踪委托 #${state.focusOrderId} (Esc 清除)`
  } else {
    chip.hidden = true
  }

  const cols = f.columns
  const nC = cols.cvd.length
  const netCvd = nC ? cols.cvd[nC - 1] - cols.cvd[0] : 0
  $('subInfo').textContent =
    state.subMode === 'cvd'
      ? `视口净主动 CVD: ${netCvd >= 0 ? '+' : ''}${fmtNum(netCvd)} 手`
      : state.subMode === 'alpha' && f.alpha
        ? `因子: ${f.alpha.name} [${f.alpha.grid || '1s'}] (阈值 ${f.alpha.threshold})`
        : state.subMode === 'ofi'
          ? 'Cont-Kukanov-Stoikov Level-1 OFI'
          : '实时买一/卖一价差 (元)'
}

async function fetchBook(eventIdx: number, prevIdx?: number) {
  const s = state.summary
  if (!s) return
  bookAbort?.abort()
  bookAbort = new AbortController()
  try {
    const bk = await client.getBook(
      s.sessionId,
      { eventIdx, prevEventIdx: prevIdx, l3: state.domMode === 'l3' },
      bookAbort.signal,
    )
    renderDomPanel(bk, state.domMode, {
      timestamp: $('domTime'),
      lastPx: $('domLastPx'),
      spread: $('domSpread'),
      imb: $('domImb'),
      bidTotal: $('domBidTot'),
      askTotal: $('domAskTot'),
      bidRatioBar: $('domBidRatio'),
      deepAlert: $('domDeepAlert'),
      deepTitle: $('domDeepTitle'),
      deepVal: $('domDeepVal'),
      alphaReadout: $('domAlphaVal'),
      asks: $('domAsks'),
      bids: $('domBids'),
    })
  } catch {
    /* ignore abort */
  }
}

async function fetchTape() {
  const s = state.summary
  const f = state.frame
  if (!s || !f) return
  const pageData = await client.getEvents(s.sessionId, {
    first: f.eventRange.first,
    stop: f.eventRange.stop,
    filter: state.tapeFilter,
    page: state.tapePage,
    pageSize: 15,
  })
  state.tapeTotal = pageData.total
  renderTapeRows(pageData, $('tapeBody'))
  const maxP = Math.max(1, Math.ceil(pageData.total / pageData.pageSize))
  $('tapeMeta').textContent = `${fmtNum(pageData.total)} 条 · 第 ${state.tapePage + 1} / ${maxP} 页`
  ;$<HTMLButtonElement>('btnTapePrev').disabled = state.tapePage <= 0
  ;$<HTMLButtonElement>('btnTapeNext').disabled = state.tapePage + 1 >= maxP
}

async function activateSession(summary: SessionSummary, keepRange = false) {
  state.summary = summary
  state.compareResult = null
  state.activeLifecycle = null
  state.activeStripTick = null
  state.activeStrip = null
  $('orderTrackPanel').hidden = true
  $('priceStripPanel').hidden = true
  if (!keepRange) {
    state.clock = 'physical'
    state.viewStart = CONTINUOUS_START
    state.viewEnd = TRADING_END
    state.pinnedEventIdx = null
    state.pinnedCoord = null
    stage.setPinned(null)
  }
  state.focusOrderId = null
  document.querySelectorAll<HTMLButtonElement>('[data-regime]').forEach((b) =>
    b.classList.toggle('active', b.dataset.regime === 'continuous'),
  )
  syncButtonGroups()
  renderSummaryHeader(summary)
  await refreshSessionDropdown()
  client.subscribe(summary.sessionId, (msg) => {
    if (msg.type === 'factor_updated' || msg.type === 'active_factor_changed' || msg.type === 'fills_updated') {
      void client.getSummary(summary.sessionId).then((fresh) => {
        state.summary = fresh
        renderSummaryHeader(fresh)
        void fetchFrame(false)
        toast(msg.type === 'fills_updated' ? '收到外部推送的策略成交回报，已叠加至主图' : 'Alpha 因子已热更新')
      })
    }
  })
  await fetchFrame(true)
}

function syncButtonGroups() {
  document.querySelectorAll<HTMLButtonElement>('[data-clock]').forEach((b) => b.classList.toggle('active', b.dataset.clock === state.clock))
  document.querySelectorAll<HTMLButtonElement>('[data-agg]').forEach((b) => b.classList.toggle('active', b.dataset.agg === state.agg))
  document.querySelectorAll<HTMLButtonElement>('[data-sub]').forEach((b) => b.classList.toggle('active', b.dataset.sub === state.subMode))
  $('btnDomL2').classList.toggle('active', state.domMode === 'l2')
  $('btnDomL3').classList.toggle('active', state.domMode === 'l3')
  $('l3Legend').hidden = state.domMode !== 'l3'
  const head = $('domColsHead')
  if (state.domMode === 'l3') {
    head.className = 'dom-cols-l3'
    head.innerHTML = '<span>档位</span><span>价格</span><span>真实 FIFO 队列砖块</span><span>总量</span><span>Δ上帧</span>'
  } else {
    head.className = 'dom-cols-l2'
    head.innerHTML = '<span>档位</span><span>价格</span><span>委托数</span><span>挂单(手)</span>'
  }
}

async function openOrderModal(oid: number) {
  const s = state.summary
  if (!s) return
  try {
    const lc = await client.getOrderLifecycle(s.sessionId, oid)
    state.focusOrderId = oid
    state.activeLifecycle = lc
    renderOrderLifecycleModal(lc, $('orderDialogBody'))
    $<HTMLDialogElement>('orderDialog').showModal()
    // Automatically populate synchronized Order Rank + Queue-Ahead track
    $('orderTrackPanel').hidden = false
    $('orderTrackTitle').textContent = `委托 #${lc.orderId} (${lc.side > 0 ? '买' : '卖'} ¥${lc.price.toFixed(2)}) · 档位阶梯 & 队前排队消耗`
    redrawMicroTracks()
    void fetchFrame(false)
  } catch (err) {
    toast((err as Error).message)
  }
}

$('btnCloseOrderTrack').addEventListener('click', () => {
  $('orderTrackPanel').hidden = true
  state.activeLifecycle = null
})
$('btnClosePriceStrip').addEventListener('click', () => {
  $('priceStripPanel').hidden = true
  state.activeStripTick = null
  state.activeStrip = null
})

// --- Session & Data Import Bindings ---
$('sessionSelect').addEventListener('change', async (e) => {
  const sid = (e.target as HTMLSelectElement).value
  if (!sid) return
  setLoading(true, '切换研究会话…')
  try {
    await activateSession(await client.getSummary(sid))
  } finally {
    setLoading(false)
  }
})

$('btnLoadSzse').addEventListener('click', async () => {
  setLoading(true, 'Rust L3 Core 重建深交所双表 CSV 示例…')
  try {
    const sum = await client.loadDemo('SZSE', 'standard')
    await activateSession(sum)
    toast(`已加载深交所 000001.SZ (${sum.loadMs}ms${sum.fromCache ? ' · 磁盘缓存命中' : ''})`)
  } catch (err) {
    toast((err as Error).message)
  } finally {
    setLoading(false)
  }
})

$('btnLoadSse').addEventListener('click', async () => {
  setLoading(true, 'Rust L3 Core 重建上交所双表 CSV 示例…')
  try {
    const sum = await client.loadDemo('SSE', 'standard')
    await activateSession(sum)
    toast(`已加载上交所 688981.SH (${sum.loadMs}ms${sum.fromCache ? ' · 磁盘缓存命中' : ''})`)
  } catch (err) {
    toast((err as Error).message)
  } finally {
    setLoading(false)
  }
})

$('btnImportDual').addEventListener('click', () => $<HTMLDialogElement>('importDialog').showModal())
$('btnSdkGuide').addEventListener('click', () => $<HTMLDialogElement>('sdkDialog').showModal())

$('btnInspectPath').addEventListener('click', async () => {
  const p = $<HTMLInputElement>('pathOrderCsv').value.trim()
  if (!p) return toast('请先输入委托 CSV 路径')
  try {
    const info = await client.inspectCsv(p)
    const box = $('inspectPreview')
    box.hidden = false
    box.textContent = `探测协议: ${info.guessedExchange.toUpperCase()} · 共 ${info.columns.length} 列: ${info.columns.join(', ')}`
    if (info.guessedExchange === 'szse' || info.guessedExchange === 'sse') {
      $<HTMLSelectElement>('importExchange').value = info.guessedExchange.toUpperCase()
    }
  } catch (err) {
    toast((err as Error).message)
  }
})

$('btnLoadPath').addEventListener('click', async () => {
  const orderCsv = $<HTMLInputElement>('pathOrderCsv').value.trim()
  const tradeCsv = $<HTMLInputElement>('pathTradeCsv').value.trim()
  if (!orderCsv) return toast('请输入逐笔委托 / MBP 文件路径')
  $<HTMLDialogElement>('importDialog').close()
  setLoading(true, 'DuckDB 向量化归并 + Rust L3 重建盘口…')
  try {
    const ex = $<HTMLSelectElement>('importExchange').value
    const sum = await client.loadPaths({
      orderCsv,
      tradeCsv: tradeCsv || undefined,
      exchange: ex === 'MBP' ? 'auto' : ex,
      mode: ex === 'MBP' ? 'mbp_snapshot' : 'auto',
      symbol: $<HTMLInputElement>('importSymbol').value.trim() || undefined,
      priceScale: $<HTMLSelectElement>('importPriceScale').value,
    })
    await activateSession(sum)
    toast(`导入成功 (${sum.loadMs} ms${sum.fromCache ? ' · 缓存命中' : ''} · ${fmtNum(sum.stats.events)} 笔)`)
  } catch (err) {
    toast(`导入失败: ${(err as Error).message}`)
  } finally {
    setLoading(false)
  }
})

$('btnScanCatalog').addEventListener('click', async () => {
  const dir = $<HTMLInputElement>('catalogDir').value.trim()
  if (!dir) return toast('请输入目录路径')
  try {
    const cat = await client.scanCatalog(dir)
    state.lastCatalog = cat
    renderCatalogResults(cat, $('catalogResults'))
  } catch (err) {
    toast(`目录扫描失败: ${(err as Error).message}`)
  }
})

$('catalogResults').addEventListener('click', async (e) => {
  const btn = (e.target as HTMLElement).closest<HTMLElement>('[data-cat-pair],[data-cat-file]')
  if (!btn || !state.lastCatalog) return
  $<HTMLDialogElement>('importDialog').close()
  setLoading(true, 'DuckDB + Rust 加载本地目录数据…')
  try {
    if (btn.dataset.catPair !== undefined) {
      const p = state.lastCatalog.pairs[Number(btn.dataset.catPair)]
      const sum = await client.loadPaths({
        orderCsv: p.orderCsv,
        tradeCsv: p.tradeCsv,
        exchange: p.exchange,
        label: p.label,
      })
      await activateSession(sum)
      toast(`已加载双表数据集 ${p.label} (${sum.loadMs}ms)`)
    } else if (btn.dataset.catFile) {
      const kind = btn.dataset.catKind || 'auto'
      const sum = await client.loadPaths({
        orderCsv: btn.dataset.catFile,
        exchange: 'auto',
        mode: kind === 'mbp_snapshot' ? 'mbp_snapshot' : 'auto',
      })
      await activateSession(sum)
      toast(`已加载 ${sum.label} (${sum.loadMs}ms)`)
    }
  } catch (err) {
    toast(`加载失败: ${(err as Error).message}`)
  } finally {
    setLoading(false)
  }
})

$('btnUploadLoad').addEventListener('click', async () => {
  const oFile = $<HTMLInputElement>('uploadOrderFile').files?.[0]
  const tFile = $<HTMLInputElement>('uploadTradeFile').files?.[0] ?? null
  if (!oFile) return toast('请先选择委托表 CSV 文件')
  $<HTMLDialogElement>('importDialog').close()
  setLoading(true, '上传并重建 L2/L3 盘口…')
  try {
    const sum = await client.loadUpload(
      oFile,
      tFile,
      $<HTMLSelectElement>('importExchange').value,
      $<HTMLInputElement>('importSymbol').value.trim() || undefined,
    )
    await activateSession(sum)
    toast(`上传解析成功 (${sum.loadMs} ms)`)
  } catch (err) {
    toast(`上传失败: ${(err as Error).message}`)
  } finally {
    setLoading(false)
  }
})

// Regime Quick-Jump Buttons
const REGIME_SPANS: Record<string, [number, number]> = {
  continuous: [900 * SECOND, 15300 * SECOND],
  all_day: [0, 15300 * SECOND],
  iceberg: [1760 * SECOND, 2500 * SECOND],
  spoofing: [4180 * SECOND, 4720 * SECOND],
  mmpull: [8800 * SECOND, 8960 * SECOND],
  algo: [10750 * SECOND, 13850 * SECOND],
}
document.querySelectorAll<HTMLButtonElement>('[data-regime]').forEach((btn) => {
  btn.addEventListener('click', () => {
    const key = btn.dataset.regime!
    const span = REGIME_SPANS[key]
    if (!span) return
    document.querySelectorAll('[data-regime]').forEach((b) => b.classList.toggle('active', b === btn))
    state.clock = 'physical'
    state.viewStart = span[0]
    state.viewEnd = span[1]
    syncButtonGroups()
    void fetchFrame(true)
  })
})

document.querySelectorAll<HTMLButtonElement>('[data-clock]').forEach((btn) => {
  btn.addEventListener('click', () => {
    const next = btn.dataset.clock as ClockMode
    if (next === state.clock) return
    state.clock = next
    state.viewStart = undefined
    state.viewEnd = undefined
    state.pinnedCoord = null
    stage.setPinned(null)
    syncButtonGroups()
    void fetchFrame(true)
  })
})

document.querySelectorAll<HTMLButtonElement>('[data-agg]').forEach((btn) => {
  btn.addEventListener('click', () => {
    state.agg = btn.dataset.agg as AggMode
    syncButtonGroups()
    void fetchFrame(false)
  })
})

document.querySelectorAll<HTMLButtonElement>('[data-sub]').forEach((btn) => {
  btn.addEventListener('click', () => {
    state.subMode = btn.dataset.sub as SubchartMode
    syncButtonGroups()
    stage.setSubchartMode(state.subMode)
    if (state.frame) updateTrustAndRangeUI(state.frame)
  })
})

document.querySelectorAll<HTMLButtonElement>('[data-layer]').forEach((btn) => {
  btn.addEventListener('click', () => {
    const k = btn.dataset.layer as keyof import('./renderer/workbench_canvas.ts').LayerToggles
    const next = btn.getAttribute('aria-pressed') !== 'true'
    btn.setAttribute('aria-pressed', String(next))
    stage.setLayers({ [k]: next })
  })
})

$('gammaSlider').addEventListener('input', (e) => {
  const g = parseFloat((e.target as HTMLInputElement).value)
  $('gammaLabel').textContent = `${g.toFixed(1)}x`
  stage.setGamma(g)
})

function zoomBy(factor: number, anchorCoord?: number, usePreview = false) {
  const f = state.frame
  if (!f || f.empty) return
  const curS = state.viewStart ?? f.range.start
  const curE = state.viewEnd ?? f.range.end
  const { domainMin, domainMax } = f.range
  const curSpan = curE - curS
  const minSpan = f.clock === 'physical' ? 200_000 : f.clock === 'event' ? 20 : 100
  const nextSpan = Math.max(minSpan, Math.min(domainMax - domainMin, curSpan * factor))
  const anchor = anchorCoord ?? (curS + curE) / 2
  const frac = Math.max(0, Math.min(1, (anchor - curS) / Math.max(1e-6, curSpan)))
  let ns = anchor - frac * nextSpan
  let ne = ns + nextSpan
  if (ns < domainMin) {
    ne += domainMin - ns
    ns = domainMin
  }
  if (ne > domainMax) {
    ns -= ne - domainMax
    ne = domainMax
  }
  state.viewStart = Math.max(domainMin, ns)
  state.viewEnd = Math.min(domainMax, ne)
  if (usePreview) {
    // v0.5 Instant 60fps WebGL2 UV transform preview before sharp tile fetch!
    stage.setPreviewRange(state.viewStart, state.viewEnd)
    clearTimeout(wheelFetchTimer)
    wheelFetchTimer = window.setTimeout(() => void fetchFrame(true), 70)
  } else {
    void fetchFrame(true)
  }
}

$('btnZoomIn').addEventListener('click', () => zoomBy(0.4))
$('btnZoomOut').addEventListener('click', () => zoomBy(2.4))
$('btnZoomReset').addEventListener('click', () => {
  state.clock = 'physical'
  state.viewStart = CONTINUOUS_START
  state.viewEnd = TRADING_END
  state.focusOrderId = null
  state.pinnedEventIdx = null
  state.pinnedCoord = null
  stage.setPinned(null)
  document.querySelectorAll<HTMLButtonElement>('[data-regime]').forEach((b) =>
    b.classList.toggle('active', b.dataset.regime === 'continuous'),
  )
  syncButtonGroups()
  void fetchFrame(true)
})

// Stage Pointer Navigation with 60fps WebGL2 UV Drag Preview
function wireStageInteraction(stageEl: HTMLElement, isMain: boolean) {
  let drag: { x: number; start: number; end: number; moved: boolean } | null = null

  stageEl.addEventListener(
    'wheel',
    (e) => {
      if (!state.frame || state.frame.empty || e.deltaY === 0) return
      e.preventDefault()
      const factor = Math.exp(Math.max(-0.85, Math.min(0.85, e.deltaY * (e.deltaMode ? 0.05 : 0.004))))
      zoomBy(factor, stage.coordFromClientX(e.clientX), true)
    },
    { passive: false },
  )

  stageEl.addEventListener('pointerdown', (e) => {
    if (e.button !== 0 || !state.frame || state.frame.empty) return
    stageEl.setPointerCapture(e.pointerId)
    drag = { x: e.clientX, start: state.frame.range.start, end: state.frame.range.end, moved: false }
  })

  stageEl.addEventListener('pointermove', (e) => {
    const f = state.frame
    if (!f || f.empty) return
    if (drag) {
      const dx = drag.x - e.clientX
      if (!drag.moved && Math.abs(dx) < 4) return
      drag.moved = true
      const span = drag.end - drag.start
      const shift = (dx / stage.plotWidth()) * span
      const { domainMin, domainMax } = f.range
      let ns = drag.start + shift
      let ne = drag.end + shift
      if (ns < domainMin) {
        ne += domainMin - ns
        ns = domainMin
      }
      if (ne > domainMax) {
        ns -= ne - domainMax
        ne = domainMax
      }
      state.viewStart = Math.max(domainMin, ns)
      state.viewEnd = Math.min(domainMax, ne)
      // 1) Instant 60fps WebGL2 UV shift on GPU!
      stage.setPreviewRange(state.viewStart, state.viewEnd)
      // 2) Throttled network fetch so crisp tiles keep up smoothly without spamming
      const now = performance.now()
      if (now - lastDragFetchAt > 90) {
        lastDragFetchAt = now
        void fetchFrame(false)
      }
      return
    }

    const res = stage.setHoverFromClient(e.clientX, e.clientY, isMain)
    if (!res) return
    clearTimeout(hoverBookTimer)
    hoverBookTimer = window.setTimeout(() => {
      const cols = f.columns
      const idx = res.marker ? res.marker.idx : Math.max(0, (cols.endIdxs[res.colIdx] || 1) - 1)
      const prevIdx = res.colIdx > 0 ? Math.max(0, (cols.endIdxs[res.colIdx - 1] || 1) - 1) : Math.max(0, idx - 20)
      void fetchBook(idx, prevIdx)
    }, 35)
  })

  stageEl.addEventListener('pointerup', (e) => {
    if (!drag) return
    const wasClick = !drag.moved
    drag = null
    if (!wasClick) {
      void fetchFrame(true)
      return
    }
    const res = stage.setHoverFromClient(e.clientX, e.clientY, isMain)
    if (!res || !state.frame) return
    if (res.marker) {
      state.pinnedEventIdx = res.marker.idx
      state.pinnedCoord = res.marker.x
      stage.setPinned(res.marker.x)
      void openOrderModal(res.marker.orderId)
    } else {
      const cols = state.frame.columns
      const idx = Math.max(0, (cols.endIdxs[res.colIdx] || 1) - 1)
      const prevIdx = res.colIdx > 0 ? Math.max(0, (cols.endIdxs[res.colIdx - 1] || 1) - 1) : Math.max(0, idx - 20)
      state.pinnedEventIdx = idx
      state.pinnedCoord = res.coord
      stage.setPinned(res.coord)
      void fetchBook(idx, prevIdx)
    }
  })

  stageEl.addEventListener('pointerleave', () => {
    stage.clearHover()
  })

  stageEl.addEventListener('dblclick', (e) => {
    zoomBy(1 / 6, stage.coordFromClientX(e.clientX))
  })
}
wireStageInteraction($('mainStage'), true)
wireStageInteraction($('subStage'), false)

// Overview Brush
const ovBox = $('overviewBox')
let ovDrag: { x0: number } | null = null
const ovTimeAt = (clientX: number) => {
  const r = ovBox.getBoundingClientRect()
  const frac = Math.max(0, Math.min(1, (clientX - r.left) / Math.max(1, r.width)))
  return frac * WorkbenchCanvas.FULL_DAY_US
}
ovBox.addEventListener('pointerdown', (e) => {
  if (e.button !== 0) return
  ovBox.setPointerCapture(e.pointerId)
  ovDrag = { x0: ovTimeAt(e.clientX) }
})
ovBox.addEventListener('pointermove', (e) => {
  if (!ovDrag) return
  const x1 = ovTimeAt(e.clientX)
  const lo = Math.min(ovDrag.x0, x1)
  const hi = Math.max(ovDrag.x0, x1)
  if (hi - lo < 5 * SECOND) return
  state.clock = 'physical'
  state.viewStart = lo
  state.viewEnd = hi
  syncButtonGroups()
  const now = performance.now()
  if (now - lastDragFetchAt > 80) {
    lastDragFetchAt = now
    void fetchFrame(false)
  }
})
ovBox.addEventListener('pointerup', () => {
  if (ovDrag) {
    ovDrag = null
    void fetchFrame(true)
  }
})

// DOM Mode, Brick Click (Order Lifecycle + Rank Track), and Price Click (Single-Price Lossless Delta Strip!)
$('btnDomL2').addEventListener('click', () => {
  state.domMode = 'l2'
  syncButtonGroups()
  const idx = state.pinnedEventIdx ?? (state.frame ? state.frame.eventRange.stop - 1 : 0)
  void fetchBook(idx)
})
$('btnDomL3').addEventListener('click', () => {
  state.domMode = 'l3'
  syncButtonGroups()
  const idx = state.pinnedEventIdx ?? (state.frame ? state.frame.eventRange.stop - 1 : 0)
  void fetchBook(idx)
})
for (const sideId of ['domAsks', 'domBids']) {
  $(sideId).addEventListener('click', (e) => {
    const stripBtn = (e.target as HTMLElement).closest<HTMLElement>('[data-strip-tick]')
    if (stripBtn) {
      state.activeStripTick = Number(stripBtn.dataset.stripTick)
      void refreshActivePriceStrip()
      return
    }
    const brick = (e.target as HTMLElement).closest<HTMLElement>('[data-oid]')
    if (!brick) return
    const oid = Number(brick.dataset.oid)
    if (oid > 0) void openOrderModal(oid)
  })
}

// Order Lifecycle Modal Navigation
$('orderDialogBody').addEventListener('click', (e) => {
  const target = (e.target as HTMLElement).closest<HTMLElement>('[data-go-us],[data-trace-span]')
  if (!target) return
  $<HTMLDialogElement>('orderDialog').close()
  if (target.dataset.traceSpan) {
    const [a, b] = target.dataset.traceSpan.split(':').map(Number)
    const dur = Math.max(SECOND, b - a)
    const pad = Math.max(500_000, Math.round(dur * 0.2))
    state.clock = 'physical'
    state.viewStart = Math.max(0, a - pad)
    state.viewEnd = Math.min(TRADING_END, b + pad)
    state.focusOrderId = Number(target.dataset.traceOid)
    syncButtonGroups()
    void fetchFrame(true)
  } else {
    const us = Number(target.dataset.goUs)
    const idx = Number(target.dataset.goIdx)
    state.clock = 'physical'
    state.viewStart = Math.max(0, us - SECOND)
    state.viewEnd = Math.min(TRADING_END, us + SECOND)
    state.pinnedEventIdx = idx
    state.pinnedCoord = us
    stage.setPinned(us)
    syncButtonGroups()
    void fetchFrame(true)
  }
})

// Alpha Editor, Multi-Grid Eval, Batch ICIR, A/B Compare & Polars Export
function loadTemplateUI(key: string) {
  const tpl = state.templates[key]
  if (!tpl) return
  $<HTMLTextAreaElement>('alphaCode').value = tpl.code.trim()
  $<HTMLInputElement>('alphaName').value = tpl.name
  $<HTMLSelectElement>('alphaGrid').value = tpl.grid || '1s'
  $<HTMLSelectElement>('alphaRender').value = tpl.render
  $<HTMLInputElement>('alphaThreshold').value = String(tpl.threshold)
  $<HTMLSelectElement>('alphaSigMode').value = tpl.signalMode
  $<HTMLSelectElement>('alphaDirection').value = String(tpl.direction)
  document.querySelectorAll<HTMLButtonElement>('.tpl-btn').forEach((b) => b.classList.toggle('active', b.dataset.tpl === key))
}

document.querySelectorAll<HTMLButtonElement>('.tpl-btn').forEach((btn) => {
  btn.addEventListener('click', () => loadTemplateUI(btn.dataset.tpl!))
})

$('btnRunAlpha').addEventListener('click', async () => {
  const s = state.summary
  if (!s) return
  const code = $<HTMLTextAreaElement>('alphaCode').value.trim()
  if (!code) return toast('请输入 Python/NumPy 因子代码')
  const grid = $<HTMLSelectElement>('alphaGrid').value as AlphaGrid
  $('alphaStatus').textContent = `正在 ${grid} 网格上运行因果沙盒 + 未来函数检测 + L3 Maker 队列模拟…`
  try {
    const meta = await client.evalAlpha(s.sessionId, {
      code,
      name: $<HTMLInputElement>('alphaName').value.trim() || '自定义 Alpha',
      grid,
      render: $<HTMLSelectElement>('alphaRender').value as 'marker' | 'subchart',
      threshold: parseFloat($<HTMLInputElement>('alphaThreshold').value) || 2.0,
      signalMode: $<HTMLSelectElement>('alphaSigMode').value as 'upper' | 'symmetric',
      direction: parseInt($<HTMLSelectElement>('alphaDirection').value, 10) || 1,
      focusHorizon: state.diagHorizon,
      latencyMs: state.diagLatency,
    })
    state.compareResult = null
    state.summary = await client.getSummary(s.sessionId)
    renderFactorSelector()
    $('tabAlphaLab').click()
    if (meta.render === 'subchart') {
      state.subMode = 'alpha'
      syncButtonGroups()
      stage.setSubchartMode('alpha')
    }
    await fetchFrame(false)
    $('alphaStatus').textContent = `${meta.causality.passed ? '✓ 因果通过' : '⚠ 检测到未来函数'} · 网格 ${meta.grid} · 编译 ${meta.compileMs}ms · 触发 ${meta.triggerCount} 处`
    toast(meta.causality.passed ? `因子「${meta.name}」诊断 + L3 Maker 模拟完成` : meta.causality.message)
  } catch (err) {
    $('alphaStatus').textContent = `编译错误: ${(err as Error).message}`
    toast(`公式运行失败: ${(err as Error).message}`)
  }
})

async function runBatchBacktest() {
  const code = $<HTMLTextAreaElement>('alphaCode').value.trim()
  if (!code) return toast('请先输入因子公式')
  const grid = $<HTMLSelectElement>('alphaGrid').value as AlphaGrid
  setLoading(true, `跨日/多股批量回测中 (${grid} · ICIR + Maker)…`)
  try {
    const res = await client.batchAlpha({
      code,
      name: $<HTMLInputElement>('alphaName').value.trim() || '自定义 Alpha',
      grid,
      threshold: parseFloat($<HTMLInputElement>('alphaThreshold').value) || 2.0,
      signalMode: $<HTMLSelectElement>('alphaSigMode').value as 'upper' | 'symmetric',
      direction: parseInt($<HTMLSelectElement>('alphaDirection').value, 10) || 1,
      focusHorizon: state.diagHorizon,
      latencyMs: state.diagLatency,
    })
    state.batchResult = res
    await refreshSessionDropdown()
    renderBatchLab(res, $('batchLabBody'))
    $('tabBatchLab').click()
    toast(`跨日批量完成 (${res.sessionCount} 会话 · ICIR ${res.aggregate.icir.toFixed(2)})`)
  } catch (err) {
    toast(`批量回测失败: ${(err as Error).message}`)
  } finally {
    setLoading(false)
  }
}

$('btnRunBatch').addEventListener('click', () => void runBatchBacktest())
$('btnBatchRerun').addEventListener('click', () => void runBatchBacktest())

$('batchLabBody').addEventListener('click', async (e) => {
  const jumpBtn = (e.target as HTMLElement).closest<HTMLElement>('[data-batch-jump]')
  if (jumpBtn) {
    const [sid, tsRaw] = jumpBtn.dataset.batchJump!.split(':')
    const ts = Number(tsRaw)
    setLoading(true, '切换至目标交易日并定位打脸微观现场…')
    try {
      const sum = await client.getSummary(sid)
      const h = state.diagHorizon * SECOND
      state.clock = 'physical'
      state.viewStart = Math.max(0, ts - 15 * SECOND)
      state.viewEnd = Math.min(TRADING_END, ts + Math.max(30 * SECOND, h))
      state.pinnedCoord = ts
      stage.setPinned(ts)
      await activateSession(sum, true)
      const bk = await client.getBook(sum.sessionId, { tsUs: ts, l3: state.domMode === 'l3' })
      state.pinnedEventIdx = bk.eventIdx
      renderDomPanel(bk, state.domMode, {
        timestamp: $('domTime'),
        lastPx: $('domLastPx'),
        spread: $('domSpread'),
        imb: $('domImb'),
        bidTotal: $('domBidTot'),
        askTotal: $('domAskTot'),
        bidRatioBar: $('domBidRatio'),
        deepAlert: $('domDeepAlert'),
        deepTitle: $('domDeepTitle'),
        deepVal: $('domDeepVal'),
        alphaReadout: $('domAlphaVal'),
        asks: $('domAsks'),
        bids: $('domBids'),
      })
      toast(`已定位跨日案例现场 (${sum.symbol} · ${bk.timeStr.slice(0, 8)})`)
    } finally {
      setLoading(false)
    }
    return
  }
  const sessRow = (e.target as HTMLElement).closest<HTMLElement>('[data-batch-session]')
  if (sessRow) {
    const sid = sessRow.dataset.batchSession!
    setLoading(true, '切换研究会话…')
    try {
      await activateSession(await client.getSummary(sid))
    } finally {
      setLoading(false)
    }
  }
})

$('btnSideloadPath').addEventListener('click', async () => {
  const s = state.summary
  const path = $<HTMLInputElement>('sideloadPath').value.trim()
  if (!s || !path) return toast('请输入外部因子 CSV / Parquet 本地路径')
  setLoading(true, 'DuckDB ASOF JOIN 因果对齐外部因子…')
  try {
    const meta = await client.sideloadAlphaPath(s.sessionId, {
      path,
      render: $<HTMLSelectElement>('alphaRender').value as 'marker' | 'subchart',
      threshold: parseFloat($<HTMLInputElement>('alphaThreshold').value) || 2.0,
      direction: parseInt($<HTMLSelectElement>('alphaDirection').value, 10) || 1,
    })
    state.summary = await client.getSummary(s.sessionId)
    renderFactorSelector()
    $('tabAlphaLab').click()
    await fetchFrame(false)
    toast(`已侧载外部因子「${meta.name}」`)
  } catch (err) {
    toast(`侧载失败: ${(err as Error).message}`)
  } finally {
    setLoading(false)
  }
})

$('btnSideloadFile').addEventListener('click', () => $('sideloadInput').click())
$('sideloadInput').addEventListener('change', async (e) => {
  const s = state.summary
  const file = (e.target as HTMLInputElement).files?.[0]
  if (!s || !file) return
  setLoading(true, '上传并 DuckDB ASOF 对齐外部因子…')
  try {
    const meta = await client.sideloadAlphaUpload(s.sessionId, file, {
      render: $<HTMLSelectElement>('alphaRender').value as 'marker' | 'subchart',
      threshold: parseFloat($<HTMLInputElement>('alphaThreshold').value) || 2.0,
      direction: parseInt($<HTMLSelectElement>('alphaDirection').value, 10) || 1,
    })
    state.summary = await client.getSummary(s.sessionId)
    renderFactorSelector()
    $('tabAlphaLab').click()
    await fetchFrame(false)
    toast(`已上传外部因子「${meta.name}」`)
  } catch (err) {
    toast(`上传失败: ${(err as Error).message}`)
  } finally {
    ;(e.target as HTMLInputElement).value = ''
    setLoading(false)
  }
})

$('factorSelect').addEventListener('change', async (e) => {
  const s = state.summary
  if (!s) return
  const fid = (e.target as HTMLSelectElement).value || null
  await client.activateFactor(s.sessionId, fid)
  state.compareResult = null
  state.summary = await client.getSummary(s.sessionId)
  renderFactorSelector()
  void fetchFrame(false)
})

$('btnDelFactor').addEventListener('click', async () => {
  const s = state.summary
  if (!s || !s.activeFactorId) return
  await client.deleteFactor(s.sessionId, s.activeFactorId)
  state.compareResult = null
  state.summary = await client.getSummary(s.sessionId)
  renderFactorSelector()
  void fetchFrame(false)
})

async function refreshDiagnostics() {
  const s = state.summary
  const f = activeFactor()
  if (!s || !f) return
  const diag: DiagnosticsPayload = await client.diagnoseFactor(s.sessionId, f.id, state.diagHorizon, state.diagLatency)
  f.diagnostics = diag
  renderAlphaLab(f, diag, state.caseTab, s.factors, state.compareResult, state.compareOtherId, $('alphaLabBody'))
}

$('diagHorizon').addEventListener('change', (e) => {
  state.diagHorizon = parseInt((e.target as HTMLSelectElement).value, 10) || 30
  void refreshDiagnostics()
})
$('diagLatency').addEventListener('change', (e) => {
  state.diagLatency = parseInt((e.target as HTMLSelectElement).value, 10) || 0
  void refreshDiagnostics()
})

$('btnDownloadExport').addEventListener('click', () => {
  if (!state.exportPayload) return
  const blob = new Blob([state.exportPayload.code], { type: 'text/x-python' })
  const url = URL.createObjectURL(blob)
  const a = Object.assign(document.createElement('a'), { href: url, download: state.exportPayload.filename })
  a.click()
  URL.revokeObjectURL(url)
})

// Alpha Lab interactive delegation: Latency, Case Tabs, Case Jump, Polars/NumPy Export, A/B Compare
$('alphaLabBody').addEventListener('click', async (e) => {
  const target = (e.target as HTMLElement).closest<HTMLElement>(
    '[data-latency],[data-case-tab],[data-jump-us],[data-export-factor],[data-run-compare]',
  )
  if (!target) return
  const s = state.summary
  const f = activeFactor()
  if (target.dataset.exportFactor && s && f) {
    const fmt = target.dataset.exportFactor as 'polars' | 'numpy'
    try {
      const exp = await client.exportFactor(s.sessionId, f.id, fmt)
      state.exportPayload = exp
      $('exportFilename').textContent = exp.filename
      $('exportCodeBlock').textContent = exp.code
      $<HTMLDialogElement>('exportDialog').showModal()
    } catch (err) {
      toast((err as Error).message)
    }
    return
  }
  if (target.dataset.runCompare && s && f) {
    const selB = document.getElementById('compareFactorSelect') as HTMLSelectElement | null
    const otherId = selB?.value || ''
    if (!otherId) return
    state.compareOtherId = otherId
    try {
      state.compareResult = await client.compareFactors(s.sessionId, {
        factorA: f.id,
        factorB: otherId,
        focusHorizon: state.diagHorizon,
        latencyMs: state.diagLatency,
      })
      renderAlphaLab(f, f.diagnostics, state.caseTab, s.factors, state.compareResult, state.compareOtherId, $('alphaLabBody'))
    } catch (err) {
      toast(`正交对比失败: ${(err as Error).message}`)
    }
    return
  }
  if (target.dataset.latency !== undefined) {
    state.diagLatency = parseInt(target.dataset.latency, 10) || 0
    $<HTMLSelectElement>('diagLatency').value = String(state.diagLatency)
    void refreshDiagnostics()
    return
  }
  if (target.dataset.caseTab) {
    state.caseTab = target.dataset.caseTab as 'worstMisses' | 'bestHits' | 'extremes'
    renderAlphaLab(f, f?.diagnostics ?? null, state.caseTab, s?.factors ?? [], state.compareResult, state.compareOtherId, $('alphaLabBody'))
    return
  }
  if (target.dataset.jumpUs) {
    const ts = Number(target.dataset.jumpUs)
    const h = state.diagHorizon * SECOND
    state.clock = 'physical'
    state.viewStart = Math.max(0, ts - 15 * SECOND)
    state.viewEnd = Math.min(TRADING_END, ts + Math.max(30 * SECOND, h))
    state.pinnedCoord = ts
    stage.setPinned(ts)
    syncButtonGroups()
    void fetchFrame(true)
    if (s) {
      void client.getBook(s.sessionId, { tsUs: ts, l3: state.domMode === 'l3' }).then((bk) => {
        state.pinnedEventIdx = bk.eventIdx
        renderDomPanel(bk, state.domMode, {
          timestamp: $('domTime'),
          lastPx: $('domLastPx'),
          spread: $('domSpread'),
          imb: $('domImb'),
          bidTotal: $('domBidTot'),
          askTotal: $('domAskTot'),
          bidRatioBar: $('domBidRatio'),
          deepAlert: $('domDeepAlert'),
          deepTitle: $('domDeepTitle'),
          deepVal: $('domDeepVal'),
          alphaReadout: $('domAlphaVal'),
          asks: $('domAsks'),
          bids: $('domBids'),
        })
      })
    }
    $('mainStage').scrollIntoView({ behavior: 'smooth', block: 'nearest' })
  }
})

// Tape Table Filters, Pagination, Search, Row click
document.querySelectorAll<HTMLButtonElement>('[data-tfilter]').forEach((btn) => {
  btn.addEventListener('click', () => {
    state.tapeFilter = btn.dataset.tfilter as TapeFilter
    state.tapePage = 0
    document.querySelectorAll('[data-tfilter]').forEach((b) => b.classList.toggle('active', b === btn))
    void fetchTape()
  })
})
$('btnTapePrev').addEventListener('click', () => {
  if (state.tapePage > 0) {
    state.tapePage--
    void fetchTape()
  }
})
$('btnTapeNext').addEventListener('click', () => {
  state.tapePage++
  void fetchTape()
})
$('tapeBody').addEventListener('click', (e) => {
  const row = (e.target as HTMLElement).closest<HTMLElement>('tr[data-oid]')
  if (!row) return
  const oid = Number(row.dataset.oid)
  const idx = Number(row.dataset.evIdx)
  const ts = Number(row.dataset.evTs)
  state.pinnedEventIdx = idx
  state.pinnedCoord = state.clock === 'physical' ? ts : idx
  stage.setPinned(state.pinnedCoord)
  void openOrderModal(oid)
})
$('tapeSearchForm').addEventListener('submit', (e) => {
  e.preventDefault()
  const raw = $<HTMLInputElement>('tapeSearchInput').value.trim()
  if (!raw) return
  if (raw.includes(':')) {
    const m = /^(\d{1,2}):([0-5]\d):([0-5]\d)(?:\.(\d{1,6}))?$/.exec(raw)
    if (!m) return toast('时间格式应为 HH:MM:SS 或 HH:MM:SS.fff')
    const wall = (+m[1] * 3600 + +m[2] * 60 + +m[3]) * SECOND + +(m[4] ?? '').padEnd(6, '0')
    const us = wall < 12 * 3600 * SECOND ? wall - 33300 * SECOND : wall - 38700 * SECOND
    if (us < 0 || us > TRADING_END) return toast('时间超出 09:15–15:00 交易时段')
    state.clock = 'physical'
    state.viewStart = Math.max(0, us - 3 * SECOND)
    state.viewEnd = Math.min(TRADING_END, us + 3 * SECOND)
    state.pinnedCoord = us
    stage.setPinned(us)
    syncButtonGroups()
    void fetchFrame(true)
  } else if (/^\d+$/.test(raw)) {
    void openOrderModal(Number(raw))
  } else {
    toast('请输入委托号或 HH:MM:SS')
  }
})

// Keyboard shortcuts
document.addEventListener('keydown', (e) => {
  if (
    e.ctrlKey ||
    e.metaKey ||
    e.altKey ||
    e.target instanceof HTMLInputElement ||
    e.target instanceof HTMLTextAreaElement ||
    e.target instanceof HTMLSelectElement ||
    document.querySelector('dialog[open]')
  )
    return
  if (e.key === '0') $('btnZoomReset').click()
  if (e.key === '+' || e.key === '=') $('btnZoomIn').click()
  if (e.key === '-' || e.key === '_') $('btnZoomOut').click()
  if (e.key === 'Escape') {
    state.focusOrderId = null
    state.pinnedEventIdx = null
    state.pinnedCoord = null
    stage.setPinned(null)
    void fetchFrame(false)
  }
})

new ResizeObserver(() => {
  if (state.appMode !== 'research') return
  stage.resize()
  if (state.summary) stage.drawOverview(state.summary)
  redrawMicroTracks()
}).observe($('mainStage'))

// Boot sequence
async function boot() {
  stage.resize()
  setLoading(true, '连接本地 Rust L3 + DuckDB Bridge 并加载深交所双表示例…')
  try {
    const h = await client.health()
    $('badgeCore').textContent = h.rustAccelerated ? 'Rust L3 Core' : 'Python L3 Core'
    const tplPayload = await client.getAlphaTemplates()
    state.templates = tplPayload.templates
    loadTemplateUI('absorb')
    const { sessions } = await client.listSessions()
    if (sessions.length > 0) {
      await activateSession(await client.getSummary(sessions[0].sessionId))
    } else {
      await activateSession(await client.loadDemo('SZSE', 'standard'))
    }
  } catch (err) {
    toast(`无法连接本地 Bridge (127.0.0.1:8765): ${(err as Error).message}。请先运行 npm run dev 或 npm run dev:bridge`)
  } finally {
    setLoading(false)
  }
}

void boot()
