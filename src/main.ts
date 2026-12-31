import { BridgeClient } from './protocol/client.ts'
import type {
  AggMode,
  AlphaGrid,
  AlphaTemplate,
  BatchAlphaPayload,
  CatalogScanPayload,
  ClockMode,
  DiagnosticsPayload,
  ExecConfig,
  FactorComparePayload,
  FactorMeta,
  FramePayload,
  LiveMonitorPayload,
  MarketCalendarInfo,
  OrderLifecyclePayload,
  PriceStripPayload,
  Sensitivity2DPayload,
  SessionSummary,
  SubchartMode,
  TapeFilter,
} from './protocol/types.ts'
import {
  DEFAULT_CN_CALENDAR,
  drawOrderTrajectory,
  drawPriceDeltaStrip,
  formatSessionUs,
  WorkbenchCanvas,
} from './renderer/workbench_canvas.ts'
import {
  calUnit,
  escapeHtml,
  fmtNum,
  fmtQty,
  isCmeCal,
  isCryptoCal,
  pxDecimals,
  pxScaleOf,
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

function activeCal(): MarketCalendarInfo {
  return state.summary?.calendar ?? state.frame?.calendar ?? DEFAULT_CN_CALENDAR
}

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
  benchmarkSessionId: string
  caseTab: 'worstMisses' | 'bestHits' | 'extremes'
  compareOtherId: string
  compareResult: FactorComparePayload | null
  sensitivityResult: Sensitivity2DPayload | null
  execConfig: ExecConfig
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
  viewStart: undefined,
  viewEnd: undefined,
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
  benchmarkSessionId: '',
  caseTab: 'worstMisses',
  compareOtherId: '',
  compareResult: null,
  sensitivityResult: null,
  execConfig: {
    feeBps: 0.3,
    makerFeeBps: -0.2,
    takerFeeBps: 0.3,
    stampDutyBps: 0.0,
    maxWaitMs: 10_000,
    cancelLatencyMs: 20,
    chaseOnTimeout: false,
    exitMode: 'taker_sweep',
    exitMaxWaitMs: 5_000,
    simQty: 100,
  },
  batchResult: null,
  lastCatalog: null,
  liveData: null,
  exportPayload: null,
}

let frameAbort: AbortController | null = null
let bookAbort: AbortController | null = null
let toastTimer = 0
let hoverBookInFlight = false
let pendingHoverBook: { idx: number; prevIdx: number } | null = null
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
    setLoading(true, '初始化 4 路真实 NASDAQ TotalView-ITCH L3 实时流 (AAPL/AMZN/MSFT/INTC)…')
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
  const attBtn = $('btnLiveAttachAlpha')
  attBtn.textContent = data.attachedAlpha ? `已挂载 Alpha: ${data.attachedAlpha.name} (点击卸载)` : '挂载当前 Alpha'
  $<HTMLSelectElement>('liveSpeedSelect').value = String(data.speed)
  renderLiveMonitor(data, $('liveCardsGrid'), $('liveAlertsFeed'))
}

$('btnLiveAttachAlpha').addEventListener('click', async () => {
  try {
    if (state.liveData?.attachedAlpha) {
      await client.liveDetachAlpha()
      toast('已从实时告警总线卸载 Alpha 因子')
    } else {
      const code = $<HTMLTextAreaElement>('alphaCode').value.trim()
      if (!code) return toast('请先在研究工作台的 Alpha 编辑器中输入公式')
      const name = $<HTMLInputElement>('alphaName').value.trim() || 'Live Alpha'
      const threshold = parseFloat($<HTMLInputElement>('alphaThreshold').value) || 2.0
      const signalMode = $<HTMLSelectElement>('alphaSigMode').value as 'upper' | 'symmetric'
      const direction = parseInt($<HTMLSelectElement>('alphaDirection').value, 10) || 1
      await client.liveAttachAlpha({ name, code, threshold, signalMode, direction })
      toast(`已将因果公式「${name}」挂载至盘中实时告警总线`)
    }
    updateLiveUI(await client.liveStatus())
  } catch (err) {
    toast(`实时 Alpha 挂载失败: ${(err as Error).message}`)
  }
})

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
  const bmSel = $<HTMLSelectElement>('diagBenchmark')
  const curSid = state.summary?.sessionId
  const others = sessions.filter((s) => s.sessionId !== curSid)
  bmSel.innerHTML =
    '<option value="">基准中性: 关闭</option>' +
    others
      .map(
        (s) =>
          `<option value="${escapeHtml(s.sessionId)}" ${s.sessionId === state.benchmarkSessionId ? 'selected' : ''}>基准: ${escapeHtml(s.symbol)} (${escapeHtml(s.exchange)})</option>`,
      )
      .join('')
  if (!others.some((s) => s.sessionId === state.benchmarkSessionId)) {
    state.benchmarkSessionId = ''
    bmSel.value = ''
  }
}

function parseCmeSliceMins(cal: MarketCalendarInfo): [number, number] | null {
  const m = /^CME_EST_(\d{2})(\d{2})_(\d{2})(\d{2})/.exec(cal.id)
  if (!m) return null
  return [Number(m[1]) * 60 + Number(m[2]), Number(m[3]) * 60 + Number(m[4])]
}

function cmeRootOf(symbol: string): string {
  const m = /^([A-Z]{1,4})[FGHJKMNQUVXZ]\d{1,2}$/.exec(symbol.toUpperCase())
  return m ? m[1] : symbol.toUpperCase()
}

function parseCryptoSliceHours(cal: MarketCalendarInfo): [number, number] | null {
  const m = /^CRYPTO_UTC_(\d{2})_(\d{2})/.exec(cal.id)
  if (!m) return null
  return [Number(m[1]), Number(m[2])]
}

function renderRegimeBar(cal: MarketCalendarInfo, activeKey: string) {
  const bar = $('regimeBar')
  if (isCmeCal(cal)) {
    const cur = parseCmeSliceMins(cal) ?? [570, 630]
    const root = cmeRootOf(state.summary?.symbol || 'ES')
    const slices: [number, number, string][] =
      root === 'GC' || root === 'MGC'
        ? [
            [8 * 60 + 20, 10 * 60 + 30, 'COMEX开盘'],
            [10 * 60 + 30, 13 * 60 + 30, '美盘中段'],
            [13 * 60 + 30, 16 * 60, 'COMEX尾盘'],
          ]
        : [
            [8 * 60 + 30, 9 * 60 + 30, '盘前宏观'],
            [9 * 60 + 30, 10 * 60 + 30, '美股开盘'],
            [10 * 60 + 30, 12 * 60, '上午主力'],
            [12 * 60, 14 * 60 + 30, '午盘博弈'],
            [14 * 60 + 30, 16 * 60, '尾盘冲刺'],
          ]
    const fmtM = (m: number) => `${String(Math.floor(m / 60)).padStart(2, '0')}:${String(m % 60).padStart(2, '0')}`
    const sliceHtml = slices
      .map(([m0, m1, desc]) => {
        const isCur = m0 === cur[0] && m1 === cur[1]
        const lbl = `${fmtM(m0)}–${fmtM(m1)}`
        return `<button type="button" data-cme-slice="${m0}:${m1}" class="pill cme-slice-pill${isCur ? ' active' : ''}" title="切换至真实 CME ${root} L3 MBO 切片 ${lbl} NY (${desc})">${lbl} NY</button>`
      })
      .join('')
    const zooms: [string, string][] = [
      ['continuous', '全段'],
      ['crypto_q1', '前1/4'],
      ['crypto_mid', '中段'],
      ['crypto_q4', '尾1/4'],
    ]
    const zoomHtml = zooms
      .map(([k, lbl]) => `<button type="button" data-regime="${k}" class="pill${k === activeKey ? ' active' : ''}">${lbl}</button>`)
      .join('')
    bar.innerHTML = `${sliceHtml}<span class="regime-sep" aria-hidden="true"></span>${zoomHtml}`
    return
  }
  if (isCryptoCal(cal)) {
    const cur = parseCryptoSliceHours(cal) ?? [0, 4]
    const durH = Math.max(1, cur[1] - cur[0])
    const slices: [number, number, string][] = [
      [0, 4, '亚盘早段'],
      [4, 8, '亚盘午后'],
      [8, 12, '欧盘开盘'],
      [12, 16, '欧美重叠'],
      [16, 20, '美盘主力'],
      [20, 24, '美盘尾盘'],
    ]
    const sliceHtml = slices
      .map(([h0, h1, desc]) => {
        const isCur = h0 === cur[0] && h1 === cur[1]
        const lbl = `${String(h0).padStart(2, '0')}–${String(h1).padStart(2, '0')} UTC`
        return `<button type="button" data-btc-slice="${h0}:${h1}" class="pill slice-pill${isCur ? ' active' : ''}" title="切换至原始微秒逐笔切片 ${lbl} (${desc})">${lbl}</button>`
      })
      .join('')
    const zooms: [string, string][] = [
      ['continuous', `全段 ${durH}h`],
      ['crypto_q1', '前 1/4'],
      ['crypto_mid', '中段'],
      ['crypto_q4', '尾 1/4'],
    ]
    const zoomHtml = zooms
      .map(([k, lbl]) => `<button type="button" data-regime="${k}" class="pill${k === activeKey ? ' active' : ''}">${lbl}</button>`)
      .join('')
    bar.innerHTML = `${sliceHtml}<span class="regime-sep" aria-hidden="true"></span>${zoomHtml}`
    return
  }
  const items: [string, string][] =
    cal.id === 'US_NASDAQ'
      ? [
          ['continuous', '全天 (09:30–16:00)'],
          ['us_open', '开盘冲锋 (09:30–10:30)'],
          ['us_am', '上午主力 (10:30–12:30)'],
          ['us_pm', '午盘博弈 (12:30–14:30)'],
          ['us_close', '尾盘放量 (14:30–16:00)'],
        ]
      : [
          ['continuous', '连续竞价'],
          ['all_day', '含集合竞价'],
          ['cn_open', '早盘 (09:30–10:00)'],
          ['cn_am', '上午 (10:00–11:30)'],
          ['cn_pm', '午盘 (13:00–14:30)'],
          ['cn_close', '尾盘 (14:30–14:57)'],
        ]
  bar.innerHTML = items
    .map(
      ([k, lbl]) =>
        `<button type="button" data-regime="${k}" class="pill${k === activeKey ? ' active' : ''}">${lbl}</button>`,
    )
    .join('')
}

function renderSummaryHeader(s: SessionSummary) {
  const st = s.stats
  const cal = s.calendar ?? DEFAULT_CN_CALENDAR
  const cur = cal.currency
  const dec = pxDecimals(cal)
  const chg = st.close - st.open
  const pct = st.open > 0 ? (chg / st.open) * 100 : 0
  $('kpiClose').textContent = st.close > 0 ? `${cur}${st.close.toFixed(dec)}` : '—'
  $('kpiClose').className = chg >= 0 ? 'bid' : 'ask'
  $('kpiChange').textContent = st.open > 0 ? `${chg >= 0 ? '+' : ''}${chg.toFixed(dec)} (${pct >= 0 ? '+' : ''}${pct.toFixed(2)}%)` : '无成交'
  $('kpiChange').className = chg >= 0 ? 'bid' : 'ask'
  $('kpiOpen').textContent = st.open > 0 ? `${cur}${st.open.toFixed(dec)}` : '—'
  $('kpiHigh').textContent = st.high > 0 ? `${cur}${st.high.toFixed(dec)}` : '—'
  $('kpiLow').textContent = st.low > 0 ? `${cur}${st.low.toFixed(dec)}` : '—'
  $('kpiLimits').textContent =
    cal.hasPriceLimits && st.limitUp && st.limitDown
      ? `${cur}${st.limitUp.toFixed(dec)} / ${cur}${st.limitDown.toFixed(dec)}`
      : cal.hasPriceLimits
        ? '—'
        : '无涨跌停'
  const isCrypto = isCryptoCal(cal)
  const unit = calUnit(cal)
  $('kpiVol').textContent = isCrypto ? `${fmtQty(st.totalVol, cal)} ${unit}` : fmtQty(st.totalVol, cal)
  $('kpiCvd').textContent = isCrypto ? `${fmtQty(st.cvd, cal, true)} ${unit}` : fmtQty(st.cvd, cal, true)
  $('kpiCvd').className = st.cvd >= 0 ? 'bid' : 'ask'
  $('kpiEvents').textContent = fmtNum(st.events)

  const capTxt = `${s.exchange} · ${s.capabilities.hasOrderLifecycle ? '真实 L3' : '真实 L2'}${s.capabilities.hasAggressor ? '+真主被动' : '+MBP快照'}`
  $('badgeExchange').textContent = capTxt
  $('badgeCore').textContent =
    st.engineBackend === 'rust-l3-core' || st.engineBackend === 'rust_l3_core'
      ? 'Rust L3 Core'
      : st.engineBackend || 'L2 Engine'
  $('badgeCache').hidden = !s.fromCache

  document.querySelectorAll<HTMLButtonElement>('[data-lobster]').forEach((b) => {
    b.classList.toggle('active', s.exchange === 'NASDAQ' && b.dataset.lobster === s.symbol)
  })
  document.querySelectorAll<HTMLButtonElement>('[data-cme]').forEach((b) => {
    b.classList.toggle('active', s.exchange === 'CME' && b.dataset.cme === cmeRootOf(s.symbol))
  })
  document.querySelectorAll<HTMLButtonElement>('[data-binance]').forEach((b) => {
    b.classList.toggle('active', s.exchange.startsWith('BINANCE'))
  })

  renderAuditPanel(s.capabilities, s.audit, s.sessionId, $('auditContainer'), st.engineBackend, s.fromCache)
  const sampleFill = isCrypto
    ? `{"time": "${formatSessionUs(1800 * SECOND, 0, false, cal)}", "side": "B", "price": ${st.close > 0 ? st.close.toFixed(2) : '93576.00'}, "qty": 10000, "label": "Entry#1"}`
    : cal.id === 'US_NASDAQ'
      ? `{"time": "10:15:30", "side": "B", "price": ${st.close > 0 ? st.close.toFixed(2) : '585.50'}, "qty": 100, "label": "Entry#1"}`
      : `{"time": "09:48:15", "side": "S", "price": ${st.close > 0 ? st.close.toFixed(2) : '25.37'}, "qty": 500, "label": "Entry#1"}`
  $('sdkDialogBody').innerHTML = `
    <p class="muted" style="margin-bottom:10px">在任意 Python 脚本或 Jupyter Notebook 中实时连接当前本地 Bridge（<code>http://127.0.0.1:8765</code>），加载真实 NASDAQ L3 或本地 A 股双表、推送外部回测/ML因子、执行跨股 ICIR 批量评估：</p>
    <div class="sdk-snippet">
      <div class="sdk-head">快速联调代码（当前会话 ${escapeHtml(s.sessionId)} · ${escapeHtml(s.symbol)}）</div>
      <pre>import tickatlas_bridge as ta

client = ta.connect("http://127.0.0.1:8765")
session = client.attach("${escapeHtml(s.sessionId)}")
# 或直接加载真实 NASDAQ L3: session = client.load_lobster("AAPL")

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

# 2. 跨股批量回测 ICIR (AAPL / AMZN / GOOG / INTC)
batch = client.batch_eval("ofi_1 / (ask1_qty + bid1_qty + 1.0)", grid="500ms")
print(batch["aggregate"])

# 3. 推送策略成交回报做微观滑点归因
session.push_fills([
    ${sampleFill},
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
    renderAlphaLab(null, null, state.caseTab, [], null, '', null, $('alphaLabBody'))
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
    state.sensitivityResult,
    $('alphaLabBody'),
    activeCal(),
  )
}

async function refreshActivePriceStrip() {
  const s = state.summary
  const f = state.frame
  if (!s || !f || state.activeStripTick === null) return
  const cal = activeCal()
  const startUs = f.clock === 'physical' ? f.range.start : 0
  const endUs = f.clock === 'physical' ? f.range.end : cal.tradingEndUs
  try {
    const strip = await client.getPriceStrip(s.sessionId, state.activeStripTick, startUs, endUs)
    state.activeStrip = strip
    $('priceStripPanel').hidden = false
    $('priceStripTitle').textContent = `单价位差分带 · ${cal.currency}${strip.price.toFixed(pxDecimals(cal))} (${fmtNum(strip.totalEvents)} 笔事件)`
    $('priceStripBadge').textContent = strip.isLossless ? '1:1 无损逐笔' : `高密聚合 (${strip.bars.length}柱)`
    $('priceStripBadge').className = strip.isLossless ? 'badge emerald' : 'badge amber'
    drawPriceDeltaStrip($<HTMLCanvasElement>('priceStripCanvas'), strip, cal)
  } catch (err) {
    toast(`单价位差分加载失败: ${(err as Error).message}`)
  }
}

function redrawMicroTracks() {
  const cal = activeCal()
  if (state.activeLifecycle && !$('orderTrackPanel').hidden) {
    const range =
      state.frame && state.frame.clock === 'physical'
        ? {
            start: state.viewStart ?? state.frame.range.start,
            end: state.viewEnd ?? state.frame.range.end,
          }
        : undefined
    drawOrderTrajectory($<HTMLCanvasElement>('orderTrackCanvas'), state.activeLifecycle, range, cal)
  }
  if (state.activeStrip && !$('priceStripPanel').hidden) {
    drawPriceDeltaStrip($<HTMLCanvasElement>('priceStripCanvas'), state.activeStrip, cal)
  }
}

function updatePreviewChrome(start: number, end: number) {
  const f = state.frame
  if (!f || f.empty) return
  const cal = f.calendar ?? activeCal()
  const unit = calUnit(cal)
  if (f.clock === 'physical') {
    const span = end - start
    const dec = span <= 10 * SECOND ? 3 : 0
    $('rangeText').textContent = `${formatSessionUs(start, dec, false, cal)} → ${formatSessionUs(end, dec, true, cal)} ${cal.tz} · 缩放预览中…`
    const full = Math.max(1, cal.tradingEndUs)
    const leftPct = Math.max(0, Math.min(100, (start / full) * 100))
    const widthPct = Math.max(0.8, Math.min(100 - leftPct, ((end - start) / full) * 100))
    $('brushSel').style.left = `${leftPct}%`
    $('brushSel').style.width = `${widthPct}%`
  } else if (f.clock === 'event') {
    $('rangeText').textContent = `事件序号 #${fmtNum(start)} → #${fmtNum(end)} · 缩放预览中…`
  } else {
    $('rangeText').textContent = `累计成交量 ${fmtQty(start, cal)} → ${fmtQty(end, cal)} ${unit} · 缩放预览中…`
  }
  redrawMicroTracks()
}

async function fetchFrame(refreshTape = true) {
  const s = state.summary
  if (!s) return
  const reqStart = state.viewStart
  const reqEnd = state.viewEnd
  frameAbort?.abort()
  frameAbort = new AbortController()
  try {
    const f = await client.getFrame(
      s.sessionId,
      {
        clock: state.clock,
        start: reqStart,
        end: reqEnd,
        agg: state.agg,
        maxCols: Math.min(640, Math.max(240, Math.round(stage.plotWidth() * 0.75))),
        focusOrderId: state.focusOrderId,
      },
      frameAbort.signal,
    )
    state.frame = f
    const movedAhead =
      !f.empty &&
      state.viewStart !== undefined &&
      state.viewEnd !== undefined &&
      reqStart !== undefined &&
      reqEnd !== undefined &&
      (Math.abs(state.viewStart - reqStart) > 1e-3 || Math.abs(state.viewEnd - reqEnd) > 1e-3)

    if (!f.empty && !movedAhead) {
      state.viewStart = f.range.start
      state.viewEnd = f.range.end
    }
    stage.setFrame(f, s.fills, state.focusOrderId)
    if (movedAhead && state.viewStart !== undefined && state.viewEnd !== undefined) {
      stage.setPreviewRange(state.viewStart, state.viewEnd)
      updatePreviewChrome(state.viewStart, state.viewEnd)
    } else {
      updateTrustAndRangeUI(f)
      redrawMicroTracks()
    }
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
  const cal = f.calendar ?? activeCal()
  const binTicks = f.heatmap.priceBinTicks ?? 1
  const nativeTick = cal.tickSizeCents ?? 1
  const ps = pxScaleOf(cal)
  const dec = pxDecimals(cal)
  const binTag =
    binTicks > 1
      ? isCmeCal(cal) && binTicks === nativeTick
        ? ` · ${cal.currency}${(binTicks / ps).toFixed(dec)}原生跳`
        : ` · ${cal.currency}${(binTicks / ps).toFixed(dec)}/格`
      : ''
  if (f.trust.isLossless) {
    badge.textContent = `1:1 无损逐笔 · ${f.trust.timeStandard}${binTag}`
    badge.className = 'badge emerald'
  } else {
    const aggName = f.agg === 'tw_avg' ? '均量 TW-Avg' : f.agg === 'max' ? '峰值 Max' : '列末 Last'
    badge.textContent = `${aggName} · M4极值保真 · ${f.trust.stepLabel}${binTag}`
    badge.className = 'badge amber'
  }

  const unit = calUnit(cal)
  if (f.clock === 'physical') {
    const span = f.range.end - f.range.start
    const dec = span <= 10 * SECOND ? 3 : 0
    $('rangeText').textContent = `${formatSessionUs(f.range.start, dec, false, cal)} → ${formatSessionUs(f.range.end, dec, true, cal)} ${cal.tz} · ${fmtNum(f.eventRange.visible)} 笔`
    const full = Math.max(1, cal.tradingEndUs)
    const leftPct = Math.max(0, Math.min(100, (f.range.start / full) * 100))
    const widthPct = Math.max(0.8, Math.min(100 - leftPct, ((f.range.end - f.range.start) / full) * 100))
    $('brushSel').style.left = `${leftPct}%`
    $('brushSel').style.width = `${widthPct}%`
  } else if (f.clock === 'event') {
    $('rangeText').textContent = `事件序号 #${fmtNum(f.range.start)} → #${fmtNum(f.range.end)} · ${fmtNum(f.eventRange.visible)} 笔`
  } else {
    $('rangeText').textContent = `累计成交量 ${fmtQty(f.range.start, cal)} → ${fmtQty(f.range.end, cal)} ${unit} · ${fmtNum(f.eventRange.visible)} 笔`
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
      ? `视口净主动 CVD: ${fmtQty(netCvd, cal, true)} ${unit}`
      : state.subMode === 'alpha' && f.alpha
        ? `因子: ${f.alpha.name} [${f.alpha.grid || '1s'}] (阈值 ${f.alpha.threshold})`
        : state.subMode === 'ofi'
          ? 'Cont-Kukanov-Stoikov Level-1 OFI'
          : `实时买一/卖一价差 (${cal.currency})`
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
    renderDomPanel(
      bk,
      state.domMode,
      {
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
      },
      activeCal(),
    )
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
  renderTapeRows(pageData, $('tapeBody'), activeCal())
  const maxP = Math.max(1, Math.ceil(pageData.total / pageData.pageSize))
  $('tapeMeta').textContent = `${fmtNum(pageData.total)} 条 · 第 ${state.tapePage + 1} / ${maxP} 页`
  ;$<HTMLButtonElement>('btnTapePrev').disabled = state.tapePage <= 0
  ;$<HTMLButtonElement>('btnTapeNext').disabled = state.tapePage + 1 >= maxP
}

async function activateSession(summary: SessionSummary, keepRange = false) {
  state.summary = summary
  const cal = summary.calendar ?? DEFAULT_CN_CALENDAR
  state.compareResult = null
  state.sensitivityResult = null
  state.activeLifecycle = null
  state.activeStripTick = null
  state.activeStrip = null
  $('orderTrackPanel').hidden = true
  $('priceStripPanel').hidden = true
  // Sync market-appropriate fee preset & DOM mode automatically (including A-share ETF 0-stamp preset)
  const feeSel = $<HTMLSelectElement>('execFeePreset')
  const isEtf = cal.id.includes('_ETF') || (cal.hasPriceLimits && cal.defaultStampDutyBps === 0)
  const desiredFee = isCmeCal(cal)
    ? 'cme_futures'
    : isCryptoCal(cal)
      ? 'binance_spot'
      : cal.id === 'US_NASDAQ'
        ? 'us_nasdaq'
        : isEtf
          ? 'etf'
          : 'ashare'
  feeSel.value = Array.from(feeSel.options).some((o) => o.value === desiredFee) ? desiredFee : 'us_nasdaq'
  state.domMode = summary.capabilities.hasOrderLifecycle ? 'l3' : 'l2'
  readExecConfigFromUI()
  if (!keepRange) {
    state.clock = 'physical'
    state.viewStart = cal.continuousStartUs
    state.viewEnd = cal.closeAuctionStartUs > cal.continuousStartUs ? cal.closeAuctionStartUs : cal.tradingEndUs
    state.pinnedEventIdx = null
    state.pinnedCoord = null
    stage.setPinned(null)
  }
  state.focusOrderId = null
  renderRegimeBar(cal, 'continuous')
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
  const cal = activeCal()
  const unit = calUnit(cal)
  if (state.domMode === 'l3') {
    head.className = 'dom-cols-l3'
    head.innerHTML = '<span>档位</span><span>价格</span><span>真实 FIFO 队列砖块</span><span>总量</span><span>Δ上帧</span>'
  } else {
    head.className = 'dom-cols-l2'
    const cntCol = isCryptoCal(cal) ? '层级' : '委托数'
    head.innerHTML = `<span>档位</span><span>价格</span><span>${cntCol}</span><span>挂单(${unit})</span>`
  }
}

async function openOrderModal(oid: number) {
  const s = state.summary
  if (!s || oid <= 0) return
  try {
    const cal = activeCal()
    const lc = await client.getOrderLifecycle(s.sessionId, oid)
    state.focusOrderId = oid
    state.activeLifecycle = lc
    renderOrderLifecycleModal(lc, $('orderDialogBody'), cal)
    $<HTMLDialogElement>('orderDialog').showModal()
    // Automatically populate synchronized Order Rank + Queue-Ahead track
    $('orderTrackPanel').hidden = false
    $('orderTrackTitle').textContent = `委托 #${lc.orderId} (${lc.side > 0 ? '买' : '卖'} ${cal.currency}${lc.price.toFixed(pxDecimals(cal))}) · 档位阶梯 & 队前排队消耗`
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

document.querySelectorAll<HTMLButtonElement>('[data-lobster]').forEach((btn) => {
  btn.addEventListener('click', async () => {
    const sym = btn.dataset.lobster!
    setLoading(true, `拉取真实 NASDAQ TotalView-ITCH L3 (${sym} · 2012-06-21) 并重建盘口…`)
    try {
      const sum = await client.loadLobster(sym)
      await activateSession(sum)
      toast(`已加载真实 NASDAQ L3: ${sym} (${sum.loadMs}ms${sum.fromCache ? ' · mmap 缓存命中' : ''} · ${fmtNum(sum.stats.events)}笔)`)
    } catch (err) {
      toast(`加载 ${sym} 失败: ${(err as Error).message}`)
    } finally {
      setLoading(false)
    }
  })
})

async function loadCmeSlice(symbol: string, startMin?: number, endMin?: number) {
  const fmtM = (m: number) => `${String(Math.floor(m / 60)).padStart(2, '0')}:${String(m % 60).padStart(2, '0')}`
  const sTag = startMin !== undefined && endMin !== undefined ? ` ${fmtM(startMin)}–${fmtM(endMin)} NY` : ''
  setLoading(true, `加载真实 CME ${symbol} L3 MBO 期货切片${sTag}（首次下载 Parquet 需数秒，随后自动 mmap 缓存）…`)
  try {
    const sum = await client.loadCme({ symbol, startMin, endMin })
    await activateSession(sum)
    toast(
      `已加载真实 CME L3: ${sum.symbol}${sTag} (${sum.loadMs}ms${sum.fromCache ? ' · mmap 缓存命中' : ''} · ${fmtNum(sum.stats.events)}笔)`,
    )
  } catch (err) {
    toast(`加载 CME ${symbol} 失败: ${(err as Error).message}`)
  } finally {
    setLoading(false)
  }
}

document.querySelectorAll<HTMLButtonElement>('[data-cme]').forEach((btn) => {
  btn.addEventListener('click', () => {
    void loadCmeSlice(btn.dataset.cme || 'ES')
  })
})

async function loadBinanceSlice(symbol: string, date: string, startHour: number, endHour: number, market = 'spot') {
  const sLbl = `${String(startHour).padStart(2, '0')}–${String(endHour).padStart(2, '0')} UTC`
  setLoading(true, `加载真实 Binance ${symbol} (${date} ${sLbl}) 原始微秒逐笔切片（首次下载/Parquet 建索引需数秒）…`)
  try {
    const sum = await client.loadBinance({ symbol, date, startHour, endHour, market })
    await activateSession(sum)
    toast(
      `已加载真实 Binance ${symbol} ${sLbl} (${sum.loadMs}ms${sum.fromCache ? ' · mmap 缓存命中' : ''} · ${fmtNum(sum.stats.events)}笔)`,
    )
  } catch (err) {
    toast(`加载 Binance ${symbol} 失败: ${(err as Error).message}`)
  } finally {
    setLoading(false)
  }
}

document.querySelectorAll<HTMLButtonElement>('[data-binance]').forEach((btn) => {
  btn.addEventListener('click', () => {
    const sym = btn.dataset.binance || 'BTCUSDT'
    void loadBinanceSlice(sym, '2025-01-01', 0, 4, 'spot')
  })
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
    if (info.guessedExchange === 'lobster_orderbook') {
      box.textContent = `检测到 LOBSTER 盘口快照文件 (_orderbook_) · 请将对应的 _message_ 文件填入上方主路径，此文件填入次路径（可选）`
    } else {
      box.textContent = `探测协议: ${info.guessedExchange.toUpperCase()} · 共 ${info.columns.length} 列: ${info.columns.join(', ')}`
    }
    if (
      info.guessedExchange === 'szse' ||
      info.guessedExchange === 'sse' ||
      info.guessedExchange === 'lobster' ||
      info.guessedExchange === 'cme_mbo'
    ) {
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
    const prevCloseRaw = parseFloat($<HTMLInputElement>('importPrevClose').value)
    const targetScaleRaw = parseInt($<HTMLSelectElement>('importTargetScale').value, 10)
    const sum = await client.loadPaths({
      orderCsv,
      tradeCsv: tradeCsv || undefined,
      exchange: ex === 'MBP' ? 'auto' : ex,
      mode:
        ex === 'MBP'
          ? 'mbp'
          : ex === 'LOBSTER'
            ? 'lobster'
            : ex === 'CME_MBO'
              ? 'cme_mbo'
              : ex === 'BINANCE'
                ? 'binance'
                : 'auto',
      symbol: $<HTMLInputElement>('importSymbol').value.trim() || undefined,
      priceScale: $<HTMLSelectElement>('importPriceScale').value,
      prevClose: Number.isFinite(prevCloseRaw) && prevCloseRaw > 0 ? prevCloseRaw : undefined,
      targetPriceScale: Number.isFinite(targetScaleRaw) && targetScaleRaw >= 100 ? targetScaleRaw : undefined,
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
  const symFilter = $<HTMLInputElement>('importSymbol').value.trim() || undefined
  const scaleOpt = $<HTMLSelectElement>('importPriceScale').value
  $<HTMLDialogElement>('importDialog').close()
  setLoading(true, `DuckDB + Rust 加载本地目录数据${symFilter ? ` (${symFilter})` : ''}…`)
  try {
    if (btn.dataset.catPair !== undefined) {
      const p = state.lastCatalog.pairs[Number(btn.dataset.catPair)]
      const sum = await client.loadPaths({
        orderCsv: p.orderCsv,
        tradeCsv: p.tradeCsv,
        exchange: p.exchange,
        mode: p.exchange === 'LOBSTER' ? 'lobster' : 'auto',
        symbol: symFilter,
        priceScale: scaleOpt,
        label: symFilter ? `${symFilter} (${p.label})` : p.label,
      })
      await activateSession(sum)
      toast(`已加载配对数据集 ${sum.label} (${sum.loadMs}ms${sum.fromCache ? ' · mmap 缓存命中' : ''} · ${fmtNum(sum.stats.events)}笔)`)
    } else if (btn.dataset.catFile) {
      const kind = btn.dataset.catKind || 'auto'
      if (kind === 'lobster_orderbook') {
        toast('此文件为 LOBSTER 盘口快照 (_orderbook_)，请直接点击上方配对项或对应的 _message_ 文件')
        return
      }
      const sum = await client.loadPaths({
        orderCsv: btn.dataset.catFile,
        exchange: kind === 'lobster_l3' ? 'LOBSTER' : kind === 'databento_mbo' ? 'CME_MBO' : 'auto',
        mode:
          kind === 'mbp_snapshot'
            ? 'mbp'
            : kind === 'lobster_l3'
              ? 'lobster'
              : kind === 'databento_mbo'
                ? 'cme_mbo'
                : 'auto',
        symbol: symFilter,
        priceScale: scaleOpt,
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
  const prevCloseRaw = parseFloat($<HTMLInputElement>('importPrevClose').value)
  const targetScaleRaw = parseInt($<HTMLSelectElement>('importTargetScale').value, 10)
  const prevClose = Number.isFinite(prevCloseRaw) && prevCloseRaw > 0 ? prevCloseRaw : undefined
  const targetPriceScale = Number.isFinite(targetScaleRaw) && targetScaleRaw >= 100 ? targetScaleRaw : undefined
  try {
    const sum = await client.loadUpload(
      oFile,
      tFile,
      $<HTMLSelectElement>('importExchange').value,
      $<HTMLInputElement>('importSymbol').value.trim() || undefined,
      prevClose,
      targetPriceScale,
    )
    await activateSession(sum)
    toast(`上传解析成功 (${sum.loadMs} ms)`)
  } catch (err) {
    toast(`上传失败: ${(err as Error).message}`)
  } finally {
    setLoading(false)
  }
})

// Calendar-aware Session Window Quick-Jump & Binance UTC Slice Switcher Delegation
function regimeSpanFor(key: string, cal: MarketCalendarInfo): [number, number] | null {
  if (isCryptoCal(cal) || isCmeCal(cal)) {
    const dur = cal.tradingEndUs
    const map: Record<string, [number, number]> = {
      continuous: [0, dur],
      all_day: [0, dur],
      crypto_q1: [0, Math.round(dur * 0.25)],
      crypto_mid: [Math.round(dur * 0.25), Math.round(dur * 0.75)],
      crypto_q4: [Math.round(dur * 0.75), dur],
    }
    return map[key] ?? null
  }
  if (cal.id === 'US_NASDAQ') {
    const map: Record<string, [number, number]> = {
      continuous: [0, cal.tradingEndUs],
      all_day: [0, cal.tradingEndUs],
      us_open: [0, 3600 * SECOND],
      us_am: [3600 * SECOND, 10800 * SECOND],
      us_pm: [10800 * SECOND, 18000 * SECOND],
      us_close: [18000 * SECOND, cal.tradingEndUs],
    }
    return map[key] ?? null
  }
  const map: Record<string, [number, number]> = {
    continuous: [cal.continuousStartUs, cal.closeAuctionStartUs > cal.continuousStartUs ? cal.closeAuctionStartUs : cal.tradingEndUs],
    all_day: [0, cal.tradingEndUs],
    cn_open: [900 * SECOND, 2700 * SECOND],
    cn_am: [2700 * SECOND, 8100 * SECOND],
    cn_pm: [8100 * SECOND, 13500 * SECOND],
    cn_close: [13500 * SECOND, 15120 * SECOND],
  }
  return map[key] ?? null
}
$('regimeBar').addEventListener('click', (e) => {
  const cmeBtn = (e.target as HTMLElement).closest<HTMLButtonElement>('[data-cme-slice]')
  if (cmeBtn) {
    const [m0, m1] = cmeBtn.dataset.cmeSlice!.split(':').map(Number)
    const root = cmeRootOf(state.summary?.symbol || 'ES')
    void loadCmeSlice(root, m0, m1)
    return
  }
  const sliceBtn = (e.target as HTMLElement).closest<HTMLButtonElement>('[data-btc-slice]')
  if (sliceBtn) {
    const [h0, h1] = sliceBtn.dataset.btcSlice!.split(':').map(Number)
    const sym = state.summary?.symbol || 'BTCUSDT'
    const dt = state.summary?.capabilities.datasetDate || '2025-01-01'
    const mkt = state.summary?.exchange === 'BINANCE_FUTURES' ? 'futures' : 'spot'
    void loadBinanceSlice(sym, dt, h0, h1, mkt)
    return
  }
  const btn = (e.target as HTMLElement).closest<HTMLButtonElement>('[data-regime]')
  if (!btn) return
  const cal = activeCal()
  const span = regimeSpanFor(btn.dataset.regime!, cal)
  if (!span) return
  $('regimeBar').querySelectorAll('[data-regime]').forEach((b) => b.classList.toggle('active', b === btn))
  state.clock = 'physical'
  state.viewStart = span[0]
  state.viewEnd = span[1]
  syncButtonGroups()
  void fetchFrame(true)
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
    // Synchronized 60fps preview across WebGL2 heatmap, overlays, subcharts, brush & range bar
    stage.setPreviewRange(state.viewStart, state.viewEnd)
    updatePreviewChrome(state.viewStart, state.viewEnd)
    const now = performance.now()
    if (now - lastDragFetchAt > 140) {
      lastDragFetchAt = now
      void fetchFrame(false)
    }
    clearTimeout(wheelFetchTimer)
    wheelFetchTimer = window.setTimeout(() => void fetchFrame(true), 80)
  } else {
    void fetchFrame(true)
  }
}

$('btnZoomIn').addEventListener('click', () => zoomBy(0.4))
$('btnZoomOut').addEventListener('click', () => zoomBy(2.4))
$('btnZoomReset').addEventListener('click', () => {
  const cal = activeCal()
  state.clock = 'physical'
  state.viewStart = cal.continuousStartUs
  state.viewEnd = cal.tradingEndUs
  state.focusOrderId = null
  state.pinnedEventIdx = null
  state.pinnedCoord = null
  stage.setPinned(null)
  renderRegimeBar(cal, 'continuous')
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
    drag = {
      x: e.clientX,
      start: state.viewStart ?? state.frame.range.start,
      end: state.viewEnd ?? state.frame.range.end,
      moved: false,
    }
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
      // 1) Instant 60fps synchronized preview across WebGL2 heatmap + all 2D overlays + subcharts + brush!
      stage.setPreviewRange(state.viewStart, state.viewEnd)
      updatePreviewChrome(state.viewStart, state.viewEnd)
      // 2) Throttled network fetch so crisp tiles keep up smoothly without spamming
      const now = performance.now()
      if (now - lastDragFetchAt > 100) {
        lastDragFetchAt = now
        void fetchFrame(false)
      }
      return
    }

    const res = stage.setHoverFromClient(e.clientX, e.clientY, isMain)
    if (!res) return
    // v0.7 True 60fps in-flight coalescing L3 DOM hover (backed by sub-ms Rust L3 core!)
    const cols = f.columns
    const idx = res.marker ? res.marker.idx : Math.max(0, (cols.endIdxs[res.colIdx] || 1) - 1)
    const prevIdx = res.colIdx > 0 ? Math.max(0, (cols.endIdxs[res.colIdx - 1] || 1) - 1) : Math.max(0, idx - 20)
    pendingHoverBook = { idx, prevIdx }
    if (!hoverBookInFlight) {
      const pump = async () => {
        hoverBookInFlight = true
        while (pendingHoverBook) {
          const next = pendingHoverBook
          pendingHoverBook = null
          await fetchBook(next.idx, next.prevIdx)
        }
        hoverBookInFlight = false
      }
      void pump()
    }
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
      if (res.marker.orderId > 0) {
        void openOrderModal(res.marker.orderId)
      } else {
        void fetchBook(res.marker.idx, Math.max(0, res.marker.idx - 20))
        toast(
          isCryptoCal(activeCal())
            ? '该笔为 Binance L2 MBP 真实逐笔成交（无单笔 OrderID），已固定该时刻盘口'
            : '该笔为 NASDAQ Type 5 隐藏冰山成交（无公开委托号），已固定该时刻盘口',
        )
      }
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
  return frac * activeCal().tradingEndUs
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
  const prevClock = state.clock
  state.clock = 'physical'
  state.viewStart = lo
  state.viewEnd = hi
  syncButtonGroups()
  if (prevClock === 'physical') {
    stage.setPreviewRange(lo, hi)
    updatePreviewChrome(lo, hi)
  }
  const now = performance.now()
  if (now - lastDragFetchAt > 100) {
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
  const endMax = activeCal().tradingEndUs
  if (target.dataset.traceSpan) {
    const [a, b] = target.dataset.traceSpan.split(':').map(Number)
    const dur = Math.max(SECOND, b - a)
    const pad = Math.max(500_000, Math.round(dur * 0.2))
    state.clock = 'physical'
    state.viewStart = Math.max(0, a - pad)
    state.viewEnd = Math.min(endMax, b + pad)
    state.focusOrderId = Number(target.dataset.traceOid)
    syncButtonGroups()
    void fetchFrame(true)
  } else {
    const us = Number(target.dataset.goUs)
    const idx = Number(target.dataset.goIdx)
    state.clock = 'physical'
    state.viewStart = Math.max(0, us - SECOND)
    state.viewEnd = Math.min(endMax, us + SECOND)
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
      benchmarkSessionId: state.benchmarkSessionId || undefined,
      ...state.execConfig,
    })
    state.compareResult = null
    state.sensitivityResult = null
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

async function runBatchBacktest(useOfflinePanel = false) {
  const code = $<HTMLTextAreaElement>('alphaCode').value.trim()
  if (!code) return toast('请先输入因子公式')
  const grid = $<HTMLSelectElement>('alphaGrid').value as AlphaGrid
  setLoading(
    true,
    useOfflinePanel
      ? `正在流式遍历磁盘 v0.9 离线缓存 Panel (${grid} · TS-IC + CS-IC + IS/OOS)…`
      : `真实多股跨标批量回测中 (${grid} · TS-IC + CS-IC + IS/OOS + Maker)…`,
  )
  try {
    const baseReq = {
      code,
      name: $<HTMLInputElement>('alphaName').value.trim() || '自定义 Alpha',
      grid,
      threshold: parseFloat($<HTMLInputElement>('alphaThreshold').value) || 2.0,
      signalMode: $<HTMLSelectElement>('alphaSigMode').value as 'upper' | 'symmetric',
      direction: parseInt($<HTMLSelectElement>('alphaDirection').value, 10) || 1,
      focusHorizon: state.diagHorizon,
      latencyMs: state.diagLatency,
      ...state.execConfig,
    }
    const res = useOfflinePanel ? await client.offlinePanel(baseReq) : await client.batchAlpha(baseReq)
    state.batchResult = res
    await refreshSessionDropdown()
    renderBatchLab(res, $('batchLabBody'))
    $('tabBatchLab').click()
    toast(
      `${useOfflinePanel ? '离线磁盘 Panel' : '多股批量'}完成 (${res.sessionCount} 会话 · TS-ICIR ${res.aggregate.icir.toFixed(2)})`,
    )
  } catch (err) {
    toast(`批量回测失败: ${(err as Error).message}`)
  } finally {
    setLoading(false)
  }
}

$('btnRunBatch').addEventListener('click', () => void runBatchBacktest(false))
$('btnBatchRerun').addEventListener('click', () => void runBatchBacktest(false))
$('btnBatchPanel').addEventListener('click', () => void runBatchBacktest(true))

$('batchLabBody').addEventListener('click', async (e) => {
  const jumpBtn = (e.target as HTMLElement).closest<HTMLElement>('[data-batch-jump]')
  if (jumpBtn) {
    const [sid, tsRaw] = jumpBtn.dataset.batchJump!.split(':')
    const ts = Number(tsRaw)
    setLoading(true, '切换至目标交易日并定位打脸微观现场…')
    try {
      const sum = await client.getSummary(sid)
      const cal = sum.calendar ?? DEFAULT_CN_CALENDAR
      const h = state.diagHorizon * SECOND
      state.clock = 'physical'
      state.viewStart = Math.max(0, ts - 15 * SECOND)
      state.viewEnd = Math.min(cal.tradingEndUs, ts + Math.max(30 * SECOND, h))
      state.pinnedCoord = ts
      stage.setPinned(ts)
      await activateSession(sum, true)
      const bk = await client.getBook(sum.sessionId, { tsUs: ts, l3: state.domMode === 'l3' })
      state.pinnedEventIdx = bk.eventIdx
      renderDomPanel(
        bk,
        state.domMode,
        {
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
        },
        cal,
      )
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
  state.sensitivityResult = null
  state.summary = await client.getSummary(s.sessionId)
  renderFactorSelector()
  void fetchFrame(false)
})

$('btnDelFactor').addEventListener('click', async () => {
  const s = state.summary
  if (!s || !s.activeFactorId) return
  await client.deleteFactor(s.sessionId, s.activeFactorId)
  state.compareResult = null
  state.sensitivityResult = null
  state.summary = await client.getSummary(s.sessionId)
  renderFactorSelector()
  void fetchFrame(false)
})

async function refreshDiagnostics() {
  const s = state.summary
  const f = activeFactor()
  if (!s || !f) return
  const diag: DiagnosticsPayload = await client.diagnoseFactor(
    s.sessionId,
    f.id,
    state.diagHorizon,
    state.diagLatency,
    undefined,
    state.execConfig,
    state.benchmarkSessionId || undefined,
  )
  f.diagnostics = diag
  renderAlphaLab(
    f,
    diag,
    state.caseTab,
    s.factors,
    state.compareResult,
    state.compareOtherId,
    state.sensitivityResult,
    $('alphaLabBody'),
    activeCal(),
  )
}

function readExecConfigFromUI(): void {
  const preset = $<HTMLSelectElement>('execFeePreset').value
  if (preset === 'cme_futures') {
    state.execConfig.feeBps = 0.05
    state.execConfig.makerFeeBps = 0.05
    state.execConfig.takerFeeBps = 0.05
    state.execConfig.stampDutyBps = 0.0
    state.execConfig.simQty = 5
  } else if (preset === 'us_nasdaq') {
    state.execConfig.feeBps = 0.3
    state.execConfig.makerFeeBps = -0.2
    state.execConfig.takerFeeBps = 0.3
    state.execConfig.stampDutyBps = 0.0
    state.execConfig.simQty = 100
  } else if (preset === 'binance_spot') {
    state.execConfig.feeBps = 2.5
    state.execConfig.makerFeeBps = 1.0
    state.execConfig.takerFeeBps = 2.5
    state.execConfig.stampDutyBps = 0.0
    state.execConfig.simQty = 10_000
  } else if (preset === 'ashare') {
    state.execConfig.feeBps = 1.5
    state.execConfig.makerFeeBps = 1.5
    state.execConfig.takerFeeBps = 1.5
    state.execConfig.stampDutyBps = 5.0
    state.execConfig.simQty = 100
  } else if (preset === 'etf') {
    state.execConfig.feeBps = 0.5
    state.execConfig.makerFeeBps = 0.5
    state.execConfig.takerFeeBps = 0.5
    state.execConfig.stampDutyBps = 0.0
    state.execConfig.simQty = 100
  } else {
    state.execConfig.feeBps = 0.0
    state.execConfig.makerFeeBps = 0.0
    state.execConfig.takerFeeBps = 0.0
    state.execConfig.stampDutyBps = 0.0
    state.execConfig.simQty = isCmeCal(activeCal()) ? 5 : 100
  }
  state.execConfig.exitMode = $<HTMLSelectElement>('execExitMode').value === 'maker_passive' ? 'maker_passive' : 'taker_sweep'
  state.execConfig.chaseOnTimeout = $<HTMLSelectElement>('execChase').value === '1'
  state.execConfig.maxWaitMs = parseInt($<HTMLSelectElement>('execWaitMs').value, 10) || 10_000
  state.execConfig.cancelLatencyMs = parseInt($<HTMLSelectElement>('execCancelLat').value, 10) || 0
}

for (const id of ['execFeePreset', 'execExitMode', 'execChase', 'execWaitMs', 'execCancelLat']) {
  $(id).addEventListener('change', () => {
    readExecConfigFromUI()
    void refreshDiagnostics()
  })
}

$('diagBenchmark').addEventListener('change', (e) => {
  state.benchmarkSessionId = (e.target as HTMLSelectElement).value
  void refreshDiagnostics()
})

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

// Alpha Lab interactive delegation: Latency, Case Tabs, Case Jump, Polars/NumPy Export, A/B Compare, 2D Sensitivity
$('alphaLabBody').addEventListener('click', async (e) => {
  const target = (e.target as HTMLElement).closest<HTMLElement>(
    '[data-latency],[data-case-tab],[data-jump-us],[data-export-factor],[data-run-compare],[data-run-sensitivity],[data-apply-sens]',
  )
  if (!target) return
  const s = state.summary
  const f = activeFactor()
  if (target.dataset.runSensitivity && s && f && f.code) {
    setLoading(true, '正在扫描 5×5 (窗口 × 阈值) 防过拟合参数网格…')
    try {
      state.sensitivityResult = await client.sensitivity2d(s.sessionId, {
        code: f.code,
        grid: f.grid,
        threshold: f.threshold,
        signalMode: f.signalMode,
        direction: f.direction,
        focusHorizon: state.diagHorizon,
        latencyMs: state.diagLatency,
        ...state.execConfig,
      })
      renderAlphaLab(
        f,
        f.diagnostics,
        state.caseTab,
        s.factors,
        state.compareResult,
        state.compareOtherId,
        state.sensitivityResult,
        $('alphaLabBody'),
        activeCal(),
      )
      toast(`2D 敏感性扫描完成：${state.sensitivityResult.verdictLabel}`)
    } catch (err) {
      toast(`敏感性扫描失败: ${(err as Error).message}`)
    } finally {
      setLoading(false)
    }
    return
  }
  if (target.dataset.applySens && state.sensitivityResult) {
    const [ri, ci] = target.dataset.applySens.split(':').map(Number)
    const cell = state.sensitivityResult.cells[ri]?.[ci]
    if (cell) {
      $<HTMLTextAreaElement>('alphaCode').value = cell.code
      $<HTMLInputElement>('alphaThreshold').value = String(cell.th)
      toast(`已应用参数 w=${cell.w}, th=${cell.th}，正在重新评估…`)
      $('btnRunAlpha').click()
    }
    return
  }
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
      renderAlphaLab(
        f,
        f.diagnostics,
        state.caseTab,
        s.factors,
        state.compareResult,
        state.compareOtherId,
        state.sensitivityResult,
        $('alphaLabBody'),
        activeCal(),
      )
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
    renderAlphaLab(
      f,
      f?.diagnostics ?? null,
      state.caseTab,
      s?.factors ?? [],
      state.compareResult,
      state.compareOtherId,
      state.sensitivityResult,
      $('alphaLabBody'),
      activeCal(),
    )
    return
  }
  if (target.dataset.jumpUs) {
    const ts = Number(target.dataset.jumpUs)
    const cal = activeCal()
    const h = state.diagHorizon * SECOND
    state.clock = 'physical'
    state.viewStart = Math.max(0, ts - 15 * SECOND)
    state.viewEnd = Math.min(cal.tradingEndUs, ts + Math.max(30 * SECOND, h))
    state.pinnedCoord = ts
    stage.setPinned(ts)
    syncButtonGroups()
    void fetchFrame(true)
    if (s) {
      void client.getBook(s.sessionId, { tsUs: ts, l3: state.domMode === 'l3' }).then((bk) => {
        state.pinnedEventIdx = bk.eventIdx
        renderDomPanel(
          bk,
          state.domMode,
          {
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
          },
          cal,
        )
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
  if (oid > 0) {
    void openOrderModal(oid)
  } else {
    void fetchBook(idx, Math.max(0, idx - 20))
    toast(
      isCryptoCal(activeCal())
        ? '该笔为 Binance L2 MBP 真实逐笔成交（无单笔 OrderID），已固定该时刻盘口'
        : '该笔为 NASDAQ Type 5 隐藏冰山成交（无公开委托号），已固定该时刻盘口',
    )
  }
})
$('tapeSearchForm').addEventListener('submit', (e) => {
  e.preventDefault()
  const raw = $<HTMLInputElement>('tapeSearchInput').value.trim()
  if (!raw) return
  if (raw.includes(':')) {
    const m = /^(\d{1,2}):([0-5]\d):([0-5]\d)(?:\.(\d{1,6}))?$/.exec(raw)
    if (!m) return toast('时间格式应为 HH:MM:SS 或 HH:MM:SS.fff')
    const cal = activeCal()
    const wall = (+m[1] * 3600 + +m[2] * 60 + +m[3]) * SECOND + +(m[4] ?? '').padEnd(6, '0')
    const us =
      cal.lunchFoldUs > 0
        ? wall < 12 * 3600 * SECOND
          ? wall - cal.morningWallOffsetS * SECOND
          : wall - cal.afternoonWallOffsetS * SECOND
        : wall - cal.morningWallOffsetS * SECOND
    if (us < 0 || us > cal.tradingEndUs) {
      if (isCmeCal(cal)) {
        return toast(
          `时间超出当前 CME 切片 ${formatSessionUs(0, 0, false, cal)}–${formatSessionUs(cal.tradingEndUs, 0, true, cal)} NY（可在顶部切换其它时段）`,
        )
      }
      if (isCryptoCal(cal)) {
        return toast(
          `时间超出当前切片 ${formatSessionUs(0, 0, false, cal)}–${formatSessionUs(cal.tradingEndUs, 0, true, cal)} UTC（可在顶部切换其它 4h 切片）`,
        )
      }
      return toast(cal.id === 'US_NASDAQ' ? '时间超出 09:30–16:00 EST 交易时段' : '时间超出 09:15–15:00 CST 交易时段')
    }
    state.clock = 'physical'
    state.viewStart = Math.max(0, us - 3 * SECOND)
    state.viewEnd = Math.min(cal.tradingEndUs, us + 3 * SECOND)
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

// Boot sequence: load genuine NASDAQ TotalView-ITCH L3 (AAPL) as default primary source
async function boot() {
  stage.resize()
  setLoading(true, '连接本地 Rust L3 + DuckDB Bridge 并加载真实 NASDAQ TotalView-ITCH L3 (AAPL)…')
  try {
    const h = await client.health()
    $('badgeCore').textContent = h.rustAccelerated ? 'Rust L3 Core' : 'Python L3 Core'
    const tplPayload = await client.getAlphaTemplates()
    state.templates = tplPayload.templates
    loadTemplateUI('ofi_slope')
    const { sessions } = await client.listSessions()
    if (sessions.length > 0) {
      await activateSession(await client.getSummary(sessions[0].sessionId))
    } else {
      await activateSession(await client.loadLobster('AAPL'))
    }
  } catch (err) {
    toast(`无法连接本地 Bridge (127.0.0.1:8765): ${(err as Error).message}。请先运行 npm run dev 或 npm run dev:bridge`)
  } finally {
    setLoading(false)
  }
}

void boot()
