import type {
  BookLevelRow,
  BookL3Payload,
  DataAuditReport,
  DataCapabilities,
  DiagnosticCase,
  DiagnosticsPayload,
  EventsPagePayload,
  FactorMeta,
  OrderLifecyclePayload,
} from '../protocol/types.ts'

export const fmtNum = (n: number) => Math.round(n).toLocaleString('en-US')
export const fmtPx = (p: number | null | undefined) => (p !== null && p !== undefined && p > 0 && Number.isFinite(p) ? p.toFixed(2) : '—')

export function escapeHtml(s: string): string {
  return s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;')
}

export function renderDomPanel(
  book: BookL3Payload,
  domMode: 'l2' | 'l3',
  els: {
    timestamp: HTMLElement
    lastPx: HTMLElement
    spread: HTMLElement
    imb: HTMLElement
    bidTotal: HTMLElement
    askTotal: HTMLElement
    bidRatioBar: HTMLElement
    deepAlert: HTMLElement
    deepTitle: HTMLElement
    deepVal: HTMLElement
    alphaReadout: HTMLElement
    asks: HTMLElement
    bids: HTMLElement
  },
): void {
  els.timestamp.textContent = book.timeStr.slice(0, 12)
  els.lastPx.textContent = book.mid ? `¥${book.mid.toFixed(2)}` : '—'
  els.spread.textContent = book.spread !== null ? `¥${book.spread.toFixed(2)}` : '—'
  const tot = Math.max(1, book.bidTotal + book.askTotal)
  const imb = ((book.bidTotal - book.askTotal) / tot) * 100
  els.imb.textContent = `${imb >= 0 ? '+' : ''}${imb.toFixed(0)}%`
  els.imb.className = `metric-val ${imb >= 0 ? 'bid' : 'ask'}`
  els.bidTotal.textContent = fmtNum(book.bidTotal)
  els.askTotal.textContent = fmtNum(book.askTotal)
  els.bidRatioBar.style.width = `${Math.round((book.bidTotal / tot) * 100)}%`

  // Far-depth overflow radar alert banner
  const fAsk = Math.round(book.farCancelAsk)
  const fBid = Math.round(book.farCancelBid)
  if (fAsk >= 4000 && fBid >= 4000) {
    els.deepAlert.className = 'deep-alert danger'
    els.deepTitle.textContent = '⚠ 流动性枯竭预警 · 跨档位同步撤离'
    els.deepVal.textContent = `>卖10 净撤 ${fmtNum(fAsk)} | <买10 净撤 ${fmtNum(fBid)}`
  } else if (fAsk > 500 || fBid > 500) {
    els.deepAlert.className = 'deep-alert warn'
    els.deepTitle.textContent = '远端异常净撤单 (>10档)'
    els.deepVal.textContent = `卖:${fmtNum(fAsk)} | 买:${fmtNum(fBid)}`
  } else {
    els.deepAlert.className = 'deep-alert'
    els.deepTitle.textContent = '远端雷达 (>卖10 / <买10)'
    els.deepVal.textContent = '稳定 · 无净撤脉冲'
  }

  if (book.alphaReadout && book.alphaReadout.value !== null) {
    const sg = book.alphaReadout.signal
    els.alphaReadout.textContent = `${book.alphaReadout.value.toFixed(3)}${sg ? (sg > 0 ? ' · 做多信号' : ' · 做空信号') : ''}`
    els.alphaReadout.className = sg ? 'alpha-val hit' : 'alpha-val'
  } else {
    els.alphaReadout.textContent = '未叠加'
    els.alphaReadout.className = 'alpha-val muted'
  }

  const allRows = [...book.asks, ...book.bids]
  const maxQty = Math.max(100, ...allRows.map((r) => Math.max(r.qty, r.prevQty)))

  const renderSide = (rows: BookLevelRow[], isAsk: boolean) => {
    const ordered = isAsk ? [...rows].reverse() : rows
    if (!ordered.length) return '<div class="empty-mini">无挂单</div>'
    return ordered
      .map((row) => {
        const sideLabel = `${isAsk ? '卖' : '买'}${row.level}`
        const cls = isAsk ? 'ask' : 'bid'
        if (domMode === 'l2') {
          const pct = Math.min(100, (row.qty / maxQty) * 100)
          return `<div class="dom-row-l2">
            <div class="dom-bar ${cls}" style="width:${pct.toFixed(1)}%"></div>
            <span class="lvl-lbl">${sideLabel}</span>
            <span class="${cls}">${row.price.toFixed(2)}</span>
            <span class="ord-cnt">${row.orderCount}笔</span>
            <span class="qty-col">${fmtNum(row.qty)}</span>
          </div>`
        }
        // Real L3 FIFO Queue Bricks + Dashed Previous-Frame Ghost Shadow + Exact Delta
        const prevPct = Math.min(100, (row.prevQty / maxQty) * 100)
        const ghostDrop = row.delta < -50 ? 'drop' : ''
        const bricksHtml = row.bricks
          .map((bk) => {
            const wPct = Math.max(2.2, Math.min(98, (bk.qty / maxQty) * 100))
            const kindCls = bk.isAggregated ? 'tail' : bk.isBig ? `big ${cls}` : `small ${cls}`
            const title = bk.isAggregated
              ? `队尾合并 ${bk.orderCount} 笔 · 共 ${fmtNum(bk.qty)} 手`
              : `委托 #${bk.orderId} · 第${bk.rank}位 · ${fmtNum(bk.qty)}手 · 入队 ${bk.enterTime}（点击查看轨迹）`
            const attr = bk.orderId > 0 ? `data-oid="${bk.orderId}"` : ''
            return `<button type="button" class="l3-brick ${kindCls}" ${attr} style="width:${wPct.toFixed(1)}%" title="${escapeHtml(title)}"></button>`
          })
          .join('')
        const dStr = row.delta === 0 ? '0' : `${row.delta > 0 ? '+' : ''}${fmtNum(row.delta)}`
        const dCls = row.delta > 0 ? 'bid' : row.delta < 0 ? 'ask' : 'muted'
        return `<div class="dom-row-l3">
          <span class="lvl-lbl">${sideLabel}</span>
          <span class="${cls}">${row.price.toFixed(2)}</span>
          <div class="l3-track">
            <div class="l3-ghost ${ghostDrop}" style="width:${prevPct.toFixed(1)}%"></div>
            ${bricksHtml}
          </div>
          <span class="qty-col">${fmtNum(row.qty)}</span>
          <span class="delta-col ${dCls}">${dStr}</span>
        </div>`
      })
      .join('')
  }

  els.asks.innerHTML = renderSide(book.asks, true)
  els.bids.innerHTML = renderSide(book.bids, false)
}

export function renderAlphaLab(
  factor: FactorMeta | null,
  diag: DiagnosticsPayload | null,
  caseTab: 'worstMisses' | 'bestHits' | 'extremes',
  container: HTMLElement,
): void {
  if (!factor || !diag) {
    container.innerHTML = '<div class="empty-lab">尚未编译或导入 Alpha 因子。请在下方「Alpha 公式编辑器」运行模板，或从 Jupyter SDK 推送因子。</div>'
    return
  }

  const fs = diag.focusSummary
  const c = factor.causality
  const causalCls = c.passed ? 'ok' : 'fail'
  const causalIcon = c.passed ? '✓' : '⚠'
  const provLabel =
    factor.provenance === 'python_sdk' ? 'Jupyter SDK' : factor.provenance === 'sidecar_file' ? '外部文件侧载' : '因果沙盒'

  const horizonRows = diag.horizons
    .map((h) => {
      const active = h.horizonSec === diag.focusHorizonSec ? ' class="active"' : ''
      return `<tr${active}>
        <td>${h.horizonSec}s</td>
        <td class="${h.rankIc >= 0 ? 'bid' : 'ask'}">${h.rankIc.toFixed(3)}</td>
        <td class="${h.meanMidBps >= 0 ? 'bid' : 'ask'}">${h.meanMidBps >= 0 ? '+' : ''}${h.meanMidBps.toFixed(1)}</td>
        <td class="${h.meanExecBps >= 0 ? 'bid' : 'ask'}">${h.meanExecBps >= 0 ? '+' : ''}${h.meanExecBps.toFixed(1)}</td>
        <td>${h.hitRate.toFixed(0)}%</td>
      </tr>`
    })
    .join('')

  const maxLatAbs = Math.max(1, ...diag.latencyCurve.map((l) => Math.max(Math.abs(l.meanMidBps), Math.abs(l.meanExecBps))))
  const latRows = diag.latencyCurve
    .map((l) => {
      const sel = l.latencyMs === diag.latencyMs ? ' active' : ''
      const wPct = Math.min(100, (Math.abs(l.meanExecBps) / maxLatAbs) * 100)
      const cls = l.meanExecBps >= 0 ? 'pos' : 'neg'
      return `<button type="button" class="lat-row${sel}" data-latency="${l.latencyMs}">
        <span class="lat-lbl">+${l.latencyMs >= 1000 ? `${l.latencyMs / 1000}s` : `${l.latencyMs}ms`}</span>
        <span class="lat-bar-wrap"><span class="lat-bar ${cls}" style="width:${wPct.toFixed(1)}%"></span></span>
        <span class="lat-val ${l.meanExecBps >= 0 ? 'bid' : 'ask'}">${l.meanExecBps >= 0 ? '+' : ''}${l.meanExecBps.toFixed(1)}bp</span>
      </button>`
    })
    .join('')

  const maxQAbs = Math.max(1, ...diag.quantiles.map((q) => Math.abs(q.meanMidBps)))
  const qBars = diag.quantiles
    .map((q) => {
      const hPct = Math.min(100, (Math.abs(q.meanMidBps) / maxQAbs) * 100)
      const cls = q.meanMidBps >= 0 ? 'pos' : 'neg'
      return `<div class="q-col" title="${q.label}: [${q.lo}, ${q.hi}] · ${q.count}样本 · Mid ${q.meanMidBps}bp">
        <span class="q-val ${q.meanMidBps >= 0 ? 'bid' : 'ask'}">${q.meanMidBps >= 0 ? '+' : ''}${q.meanMidBps.toFixed(1)}</span>
        <div class="q-track"><div class="q-fill ${cls}" style="height:${Math.max(6, hPct).toFixed(0)}%"></div></div>
        <span class="q-lbl">${q.label}</span>
      </div>`
    })
    .join('')

  const cases: DiagnosticCase[] = diag.cases[caseTab] || []
  const caseRows = cases.length
    ? cases
        .map(
          (cs) => `<button type="button" class="case-row" data-jump-us="${cs.tsUs}" title="点击跳转至 ${cs.timeStr} 微观盘口现场">
          <span class="case-time">${cs.timeStr}</span>
          <span class="case-sig ${cs.signal > 0 ? 'bid' : cs.signal < 0 ? 'ask' : 'muted'}">${cs.signal > 0 ? '多' : cs.signal < 0 ? '空' : '极'}</span>
          <span class="case-fv">${cs.value.toFixed(2)}</span>
          <span class="case-ret ${cs.execBps >= 0 ? 'bid' : 'ask'}">${cs.execBps >= 0 ? '+' : ''}${cs.execBps.toFixed(1)}bp</span>
        </button>`,
        )
        .join('')
    : '<div class="empty-mini">当前阈值下无满足条件的触发案例</div>'

  container.innerHTML = `
    <div class="causal-banner ${causalCls}">
      <strong>${causalIcon} ${provLabel}</strong>
      <span>${escapeHtml(c.message)}</span>
    </div>
    <div class="lab-kpis">
      <div class="kpi"><small>RankIC (${diag.focusHorizonSec}s)</small><strong class="${(fs?.rankIc ?? 0) >= 0 ? 'bid' : 'ask'}">${(fs?.rankIc ?? 0).toFixed(4)}</strong></div>
      <div class="kpi"><small>Mid 均值</small><strong class="${(fs?.meanMidBps ?? 0) >= 0 ? 'bid' : 'ask'}">${(fs?.meanMidBps ?? 0) >= 0 ? '+' : ''}${(fs?.meanMidBps ?? 0).toFixed(1)} bp</strong></div>
      <div class="kpi"><small>扣点差 Exec</small><strong class="${(fs?.meanExecBps ?? 0) >= 0 ? 'bid' : 'ask'}">${(fs?.meanExecBps ?? 0) >= 0 ? '+' : ''}${(fs?.meanExecBps ?? 0).toFixed(1)} bp</strong></div>
      <div class="kpi"><small>触发 / 半衰期</small><strong>${fs?.signalCount ?? 0}次 · ${diag.distribution.halfLifeSec}s</strong></div>
    </div>
    <div class="lab-block">
      <h4>多视野收益对比（当前延迟 +${diag.latencyMs}ms）</h4>
      <table class="mini-table">
        <thead><tr><th>视野</th><th>RankIC</th><th>Mid(bp)</th><th>Exec(bp)</th><th>胜率</th></tr></thead>
        <tbody>${horizonRows}</tbody>
      </table>
    </div>
    <div class="lab-block">
      <h4>执行延迟衰减（${diag.focusHorizonSec}s 扣点差 Exec）</h4>
      <div class="lat-list">${latRows}</div>
    </div>
    <div class="lab-block">
      <h4>五分位分层 Mid 收益（Q1→Q5）</h4>
      <div class="q-grid">${qBars || '<div class="empty-mini">样本不足</div>'}</div>
    </div>
    <div class="lab-block">
      <div class="case-head">
        <h4>极值与盈亏案例导航（点选直达现场）</h4>
        <div class="case-tabs">
          <button type="button" data-case-tab="worstMisses" class="${caseTab === 'worstMisses' ? 'active' : ''}">打脸</button>
          <button type="button" data-case-tab="bestHits" class="${caseTab === 'bestHits' ? 'active' : ''}">命中</button>
          <button type="button" data-case-tab="extremes" class="${caseTab === 'extremes' ? 'active' : ''}">极值</button>
        </div>
      </div>
      <div class="case-list">${caseRows}</div>
    </div>
  `
}

export function renderTapeRows(data: EventsPagePayload, tbody: HTMLElement): void {
  if (!data.rows.length) {
    tbody.innerHTML = '<tr><td colspan="9" class="empty-td">当前视口与筛选条件下没有逐笔事件</td></tr>'
    return
  }
  tbody.innerHTML = data.rows
    .map((r) => {
      const tone = r.kind === 1 ? (r.aggressor > 0 ? 'bid' : r.aggressor < 0 ? 'ask' : 'warn') : r.side > 0 ? 'bid' : 'ask'
      const dirTxt =
        r.kind === 1
          ? r.aggressor > 0
            ? '主买'
            : r.aggressor < 0
              ? '主卖'
              : '竞价'
          : r.side > 0
            ? '买盘'
            : '卖盘'
      const glyph = r.kind === 0 ? (r.side > 0 ? '▲' : '▼') : r.kind === 1 ? '◆' : '×'
      const badge = r.isFarCancel ? '<span class="pill-far">&gt;10档</span>' : ''
      return `<tr data-ev-idx="${r.idx}" data-ev-ts="${r.tsUs}" data-oid="${r.orderId}">
        <td>${r.timeStr}</td>
        <td>${r.orderId}</td>
        <td><span class="${tone}">${glyph} ${r.kindLabel}</span> ${badge}</td>
        <td class="${tone}">${dirTxt}</td>
        <td class="${tone}">${r.price.toFixed(2)}</td>
        <td>${fmtNum(r.qty)}</td>
        <td>${fmtNum(r.left)}</td>
        <td>${fmtNum(r.levelQty)}</td>
        <td><button type="button" class="link-btn" data-inspect-oid="${r.orderId}">轨迹 ↗</button></td>
      </tr>`
    })
    .join('')
}

export function renderAuditPanel(caps: DataCapabilities, audit: DataAuditReport, sessionId: string, container: HTMLElement): void {
  const cards: [string, string][] = [
    ['交易所协议', `${caps.exchange} · ${caps.bookType}`],
    ['原始委托 / 成交行', `${fmtNum(audit.rawOrderRows)} / ${fmtNum(audit.rawTradeRows)}`],
    ['标准事件总数', fmtNum(audit.canonicalEvents)],
    ['开盘集合竞价事件', fmtNum(audit.openAuctionEvents)],
    ['连续竞价事件', fmtNum(audit.continuousEvents)],
    ['收盘集合竞价事件', fmtNum(audit.closeAuctionEvents)],
    ['主动方向推导笔数', fmtNum(audit.inferredAggressorFills)],
    ['SSE 缺失主动委托（正常）', fmtNum(audit.missingAggressorOrders)],
    ['未匹配被动成交', fmtNum(audit.unmatchedPassiveFills)],
    ['未匹配撤单', fmtNum(audit.unmatchedCancels)],
    ['价格自动缩放因子', `÷ ${audit.detectedPriceScale}`],
    ['剔除时段外记录', fmtNum(audit.droppedOutOfSession)],
  ]
  const warns = audit.warnings.length
    ? `<div class="audit-warns">${audit.warnings.map((w) => `<div>⚠ ${escapeHtml(w)}</div>`).join('')}</div>`
    : '<div class="audit-ok">✓ 数据质量校验通过，无结构性异常告警</div>'

  container.innerHTML = `
    <div class="audit-grid">
      ${cards.map(([k, v]) => `<div class="audit-card"><small>${k}</small><strong>${escapeHtml(v)}</strong></div>`).join('')}
    </div>
    ${warns}
    <div class="sdk-snippet">
      <div class="sdk-head">Jupyter / Python 实时联动当前会话 (Session: <code>${escapeHtml(sessionId)}</code>)</div>
      <pre>import tickatlas_bridge as ta
s = ta.connect("http://127.0.0.1:8765").attach("${escapeHtml(sessionId)}")
s.push_factor("my_alpha", timestamps=df["time"], values=df["score"], render="subchart")
s.push_fills([{"time": "09:48:15", "side": "S", "price": 25.37, "qty": 500, "label": "Entry"}])</pre>
    </div>
  `
}

export function renderOrderLifecycleModal(lc: OrderLifecyclePayload, container: HTMLElement): void {
  const tone = lc.side > 0 ? 'bid' : 'ask'
  const dirTxt = lc.side > 0 ? '买盘' : '卖盘'
  const rows = lc.events
    .slice(0, 300)
    .map(
      (ev) => `<button type="button" class="lc-row" data-go-us="${ev.tsUs}" data-go-idx="${ev.eventIdx}">
      <span>${ev.timeStr}</span>
      <span>${ev.kindLabel}</span>
      <span>${fmtNum(ev.qty)}</span>
      <span>${fmtNum(ev.left)}</span>
      <span>${ev.rank ? `${dirTxt[0]}${ev.rank}` : '>20'}</span>
    </button>`,
    )
    .join('')

  container.innerHTML = `
    <div class="lc-summary">
      <h3 class="${tone}">${dirTxt} ¥${lc.price.toFixed(2)} · 委托 #${lc.orderId}</h3>
      <p>初始 <b>${fmtNum(lc.initQty)}</b> 手 · 成交 <b>${fmtNum(lc.filledQty)}</b> · 撤单 <b>${fmtNum(lc.canceledQty)}</b> · 剩余 <b>${fmtNum(lc.remainingQty)}</b></p>
      <button type="button" class="primary-btn" data-trace-span="${lc.startUs}:${lc.endUs}" data-trace-oid="${lc.orderId}">在主图高亮完整生命周期 & 定位 ↗</button>
    </div>
    <div class="lc-head"><span>时间</span><span>事件</span><span>手数</span><span>剩余</span><span>实时档位</span></div>
    <div class="lc-list">${rows}</div>
    <p class="lc-hint">点击任一事件将视口收窄至 2 秒并固定该时刻的 L3 队列盘口。</p>
  `
}
