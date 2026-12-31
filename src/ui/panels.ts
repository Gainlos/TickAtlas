import type {
  BatchAlphaPayload,
  BookLevelRow,
  BookL3Payload,
  CatalogScanPayload,
  DataAuditReport,
  DataCapabilities,
  DiagnosticCase,
  DiagnosticsPayload,
  EventsPagePayload,
  FactorComparePayload,
  FactorMeta,
  LiveMonitorPayload,
  MarketCalendarInfo,
  OrderLifecyclePayload,
  Sensitivity2DPayload,
} from '../protocol/types.ts'

export const fmtNum = (n: number) => Math.round(n).toLocaleString('en-US')

export function pxScaleOf(calendar?: MarketCalendarInfo | null): number {
  return Math.max(100, calendar?.priceScale ?? 100)
}

export function pxDecimals(calendar?: MarketCalendarInfo | null): number {
  if (calendar?.priceDecimals !== undefined) return calendar.priceDecimals
  const ps = calendar?.priceScale ?? 100
  if (ps >= 10_000) return 4
  if (ps >= 1_000) return 3
  return 2
}

export const fmtPx = (p: number | null | undefined, calendar?: MarketCalendarInfo | null) =>
  p !== null && p !== undefined && p > 0 && Number.isFinite(p) ? p.toFixed(pxDecimals(calendar)) : '—'

export function isCryptoCal(calendar?: MarketCalendarInfo | null): boolean {
  return Boolean(calendar?.id?.startsWith('CRYPTO_'))
}

export function isCmeCal(calendar?: MarketCalendarInfo | null): boolean {
  return Boolean(calendar?.id?.startsWith('CME_'))
}

export function calUnit(calendar?: MarketCalendarInfo | null): string {
  if (calendar?.qtyUnit) return calendar.qtyUnit
  return calendar?.id?.startsWith('CME_') ? '手' : '股'
}

export function fmtQty(rawQty: number, calendar?: MarketCalendarInfo | null, signed = false): string {
  const scale = calendar?.qtyScale ?? 1
  if (scale <= 1) {
    const rounded = Math.round(rawQty)
    return `${signed && rounded >= 0 ? '+' : ''}${rounded.toLocaleString('en-US')}`
  }
  const v = rawQty / scale
  const abs = Math.abs(v)
  const sign = signed && v >= 0 ? '+' : ''
  if (abs === 0) return signed ? '+0' : '0'
  if (abs >= 1000) return `${sign}${v.toLocaleString('en-US', { minimumFractionDigits: 1, maximumFractionDigits: 1 })}`
  if (abs >= 10) return `${sign}${v.toFixed(2)}`
  if (abs >= 1) return `${sign}${v.toFixed(3)}`
  return `${sign}${v.toFixed(4)}`
}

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
  calendar?: MarketCalendarInfo | null,
): void {
  const cur = calendar?.currency ?? '¥'
  const dec = pxDecimals(calendar)
  const unit = calUnit(calendar)
  const scale = calendar?.qtyScale ?? 1
  const isCrypto = isCryptoCal(calendar)
  const isCme = isCmeCal(calendar)
  els.timestamp.textContent = book.timeStr.slice(0, 12)
  els.lastPx.textContent = book.mid ? `${cur}${book.mid.toFixed(dec)}` : '—'
  els.spread.textContent = book.spread !== null ? `${cur}${book.spread.toFixed(dec)}` : '—'
  const tot = Math.max(1, book.bidTotal + book.askTotal)
  const imb = ((book.bidTotal - book.askTotal) / tot) * 100
  els.imb.textContent = `${imb >= 0 ? '+' : ''}${imb.toFixed(0)}%`
  els.imb.className = `metric-val ${imb >= 0 ? 'bid' : 'ask'}`
  els.bidTotal.textContent = fmtQty(book.bidTotal, calendar)
  els.askTotal.textContent = fmtQty(book.askTotal, calendar)
  els.bidRatioBar.style.width = `${Math.round((book.bidTotal / tot) * 100)}%`

  // Far-depth overflow & Limit-Seal cancel radar alert banner
  const fAsk = Math.round(book.farCancelAsk)
  const fBid = Math.round(book.farCancelBid)
  const sealTot = Math.round((book.sealCancelBid ?? 0) + (book.sealCancelAsk ?? 0))
  const farHigh = isCrypto ? 20 * scale : isCme ? 150 : calendar?.id === 'US_NASDAQ' ? 1000 : 4000
  const farLow = isCrypto ? 2 * scale : isCme ? 25 : calendar?.id === 'US_NASDAQ' ? 200 : 500
  if (!isCrypto && !isCme && sealTot >= 2000) {
    els.deepAlert.className = 'deep-alert danger'
    els.deepTitle.textContent = '⚠ 涨跌停封单撤单加速'
    els.deepVal.textContent = `涨停封买撤:${fmtQty(book.sealCancelBid ?? 0, calendar)} | 跌停封卖撤:${fmtQty(book.sealCancelAsk ?? 0, calendar)}`
  } else if (fAsk >= farHigh && fBid >= farHigh) {
    els.deepAlert.className = 'deep-alert danger'
    els.deepTitle.textContent = '⚠ 流动性枯竭预警 · 跨档位同步撤离'
    els.deepVal.textContent = `>卖10 净撤 ${fmtQty(fAsk, calendar)} | <买10 净撤 ${fmtQty(fBid, calendar)}`
  } else if (fAsk > farLow || fBid > farLow) {
    els.deepAlert.className = 'deep-alert warn'
    els.deepTitle.textContent = '远端异常净撤单 (>10档)'
    els.deepVal.textContent = `卖:${fmtQty(fAsk, calendar)} | 买:${fmtQty(fBid, calendar)}`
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
        const pxBtn = `<button type="button" class="px-strip-btn ${cls}" data-strip-tick="${row.tick}" title="点击展开 ${cur}${row.price.toFixed(dec)} 单价位无损差分带 (+ADD/-FILL/-CANCEL)">${row.price.toFixed(dec)}</button>`
        if (domMode === 'l2') {
          const pct = Math.min(100, (row.qty / maxQty) * 100)
          const cntLbl = isCrypto ? 'L2' : `${row.orderCount}笔`
          return `<div class="dom-row-l2">
            <div class="dom-bar ${cls}" style="width:${pct.toFixed(1)}%"></div>
            <span class="lvl-lbl">${sideLabel}</span>
            ${pxBtn}
            <span class="ord-cnt">${cntLbl}</span>
            <span class="qty-col">${fmtQty(row.qty, calendar)}</span>
          </div>`
        }
        // Real L3 FIFO Queue Bricks + Dashed Previous-Frame Ghost Shadow + Exact Delta
        const prevPct = Math.min(100, (row.prevQty / maxQty) * 100)
        const ghostDrop = row.delta < -(scale > 1 ? Math.round(scale * 0.05) : isCme ? 10 : 50) ? 'drop' : ''
        const bricksHtml = row.bricks
          .map((bk) => {
            const wPct = Math.max(2.2, Math.min(98, (bk.qty / maxQty) * 100))
            const kindCls = bk.isAggregated ? 'tail' : bk.isBig ? `big ${cls}` : `small ${cls}`
            const title = bk.isAggregated
              ? `队尾合并 ${bk.orderCount} 笔 · 共 ${fmtQty(bk.qty, calendar)} ${unit}`
              : `委托 #${bk.orderId} · 第${bk.rank}位 · ${fmtQty(bk.qty, calendar)}${unit} · 入队 ${bk.enterTime}（点击查看轨迹）`
            const attr = bk.orderId > 0 ? `data-oid="${bk.orderId}"` : ''
            return `<button type="button" class="l3-brick ${kindCls}" ${attr} style="width:${wPct.toFixed(1)}%" title="${escapeHtml(title)}"></button>`
          })
          .join('')
        const dStr = row.delta === 0 ? '0' : fmtQty(row.delta, calendar, true)
        const dCls = row.delta > 0 ? 'bid' : row.delta < 0 ? 'ask' : 'muted'
        return `<div class="dom-row-l3">
          <span class="lvl-lbl">${sideLabel}</span>
          ${pxBtn}
          <div class="l3-track">
            <div class="l3-ghost ${ghostDrop}" style="width:${prevPct.toFixed(1)}%"></div>
            ${bricksHtml}
          </div>
          <span class="qty-col">${fmtQty(row.qty, calendar)}</span>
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
  allFactors: FactorMeta[],
  compareResult: FactorComparePayload | null,
  compareOtherId: string,
  sensitivity: Sensitivity2DPayload | null,
  container: HTMLElement,
  calendar?: MarketCalendarInfo | null,
): void {
  if (!factor || !diag) {
    container.innerHTML =
      '<div class="empty-lab">尚未编译或导入 Alpha 因子。请在下方「Alpha 公式编辑器」运行模板（支持 1s / 100ms / 500ms / 事件柱 / 成交量柱），或从 Jupyter SDK 推送因子。</div>'
    return
  }

  const fs = diag.focusSummary
  const c = factor.causality
  const causalCls = c.passed ? 'ok' : 'fail'
  const causalIcon = c.passed ? '✓' : '⚠'
  const provLabel =
    factor.provenance === 'python_sdk' ? 'Jupyter SDK' : factor.provenance === 'sidecar_file' ? '外部文件侧载' : '因果沙盒'
  const gridBadge = factor.grid || diag.grid || '1s'

  // v0.9 Native Rust L3 FIFO Maker v2 + Real Fees + Mutually Exclusive Outcomes + Maker-to-Maker Exit
  const isUs = calendar?.id === 'US_NASDAQ'
  const isCrypto = isCryptoCal(calendar)
  const isCme = isCmeCal(calendar)
  const mktLabel = isCme ? 'CME 期货实盘' : isCrypto ? 'Binance 实盘' : isUs ? 'NASDAQ 实盘' : 'A股实盘'
  const unit = calUnit(calendar)
  const mk = diag.maker
  let makerHtml = ''
  if (mk && mk.available) {
    const adv = mk.makerAdvantageAfterFeeBps ?? mk.makerAdvantageBps ?? 0
    const rtCost = mk.roundTripCostBps ?? 0
    const tkAfter = mk.takerAfterFeeBps ?? ((mk.takerExecBps ?? 0) - rtCost)
    const mkAfter = mk.makerAfterFeeBps ?? (mk.makerNetBps - rtCost)
    const expAfter = mk.expectedMakerAfterFeeBps ?? mkAfter
    const hybAfter = mk.hybridAfterFeeBps ?? mkAfter
    const pFill = mk.filledPassive ?? mk.filledCount
    const rFill = mk.filledCancelRace ?? 0
    const ptOnly = mk.filledPartialOnly ?? mk.filledPartial ?? 0
    const ptChase = mk.filledPartialChase ?? 0
    const chOnly = mk.filledChaseOnly ?? mk.filledChase ?? 0
    const uFill = mk.unfilledCount ?? Math.max(0, mk.simulatedSignals - mk.filledCount)
    const exSlip = mk.avgExitSlipBps ?? 0
    const isM2m = mk.exitModel === 'maker_passive_exit'
    const exitLbl = isM2m ? 'Maker被动出' : 'Taker扫单出'
    const m2mPassCnt = mk.makerExitPassiveCount ?? 0
    makerHtml = `
      <div class="lab-block maker-box">
        <div class="maker-head">
          <h4>${mktLabel} L3 Maker进+${exitLbl} (${diag.focusHorizonSec}s · 费 ${rtCost.toFixed(1)}bp)</h4>
          <span class="badge ${adv >= 0 ? 'emerald' : 'amber'}">Maker ${adv >= 0 ? '+' : ''}${adv.toFixed(1)}bp</span>
        </div>
        <div class="maker-grid">
          <div><small>Taker 费后净收益</small><strong class="${tkAfter >= 0 ? 'bid' : 'ask'}">${tkAfter >= 0 ? '+' : ''}${tkAfter.toFixed(1)} bp</strong></div>
          <div><small>Maker 成交费后</small><strong class="${mkAfter >= 0 ? 'bid' : 'ask'}">${mkAfter >= 0 ? '+' : ''}${mkAfter.toFixed(1)} bp</strong></div>
          <div><small>${mk.execConfig?.chaseOnTimeout ? '追单混合 费后' : '全信号期望费后'}</small><strong class="${(mk.execConfig?.chaseOnTimeout ? hybAfter : expAfter) >= 0 ? 'bid' : 'ask'}">${(mk.execConfig?.chaseOnTimeout ? hybAfter : expAfter) >= 0 ? '+' : ''}${(mk.execConfig?.chaseOnTimeout ? hybAfter : expAfter).toFixed(2)} bp</strong></div>
          <div><small>被动/总执行率</small><strong>${mk.fillRatePct.toFixed(0)}% / ${(mk.totalExecRatePct ?? mk.fillRatePct).toFixed(0)}%</strong></div>
          <div><small>均排队 / 队前</small><strong>${Math.round(mk.avgWaitMs)}ms · ${fmtQty(mk.avgQueueAhead, calendar)}${unit}</strong></div>
          <div><small>1s / 5s 逆向选择</small><strong class="${mk.adverseSel1sBps >= 0 ? 'bid' : 'ask'}">${mk.adverseSel1sBps >= 0 ? '+' : ''}${mk.adverseSel1sBps.toFixed(1)} / ${mk.adverseSel5sBps >= 0 ? '+' : ''}${mk.adverseSel5sBps.toFixed(1)}bp</strong></div>
        </div>
        <div class="maker-breakdown mono">
          全成 <b>${pFill}</b> · 竞态 <b class="${rFill > 0 ? 'warn' : ''}">${rFill}</b> · 纯部成 <b>${ptOnly}</b>${ptChase > 0 ? ` · 部成追 <b>${ptChase}</b>` : ''} · 纯追单 <b>${chOnly}</b> · 未成 <b>${uFill}</b>${isM2m ? ` · 被动平 <b>${m2mPassCnt}</b>` : ''}${exSlip > 0.01 ? ` · 冲击 ${exSlip.toFixed(2)}bp` : ''}
        </div>
      </div>`
  } else if (mk && !mk.available) {
    const rtCost = fs?.roundTripCostBps ?? 0
    const tkExec = fs?.meanExecBps ?? 0
    const tkAfter = fs?.takerAfterFeeBps ?? tkExec - rtCost
    const spBps = fs?.avgSpreadBps ?? 0
    makerHtml = `
      <div class="lab-block maker-box">
        <div class="maker-head">
          <h4>${mktLabel} 费后核算 (${diag.focusHorizonSec}s · 费率 ${rtCost.toFixed(1)}bp)</h4>
          <span class="badge sky">L2 Taker</span>
        </div>
        <div class="maker-grid">
          <div><small>Taker 扣点差毛收益</small><strong class="${tkExec >= 0 ? 'bid' : 'ask'}">${tkExec >= 0 ? '+' : ''}${tkExec.toFixed(2)} bp</strong></div>
          <div><small>Taker 费后净收益</small><strong class="${tkAfter >= 0 ? 'bid' : 'ask'}">${tkAfter >= 0 ? '+' : ''}${tkAfter.toFixed(2)} bp</strong></div>
          <div><small>平均买卖点差</small><strong>${spBps.toFixed(2)} bp</strong></div>
        </div>
        <div class="maker-breakdown muted">${escapeHtml(mk.reason || '当前数据源不含逐笔委托 OrderID，不模拟 L3 FIFO 排队')}</div>
      </div>`
  }

  // v0.9 Benchmark Excess-Return Neutralization card
  const bm = diag.benchmark
  const benchHtml = bm
    ? `<div class="lab-block">
        <div class="maker-head">
          <h4>基准收益中性化 (Benchmark: ${escapeHtml(bm.symbol)})</h4>
          <span class="badge sky">β = ${bm.beta.toFixed(2)}</span>
        </div>
        <div class="ab-metrics">
          <div><small>原始 RankIC</small><strong class="${bm.rawRankIc >= 0 ? 'bid' : 'ask'}">${bm.rawRankIc.toFixed(4)}</strong></div>
          <div><small>超额 (r-r_b) IC</small><strong class="${bm.excessRankIc >= 0 ? 'bid' : 'ask'}">${bm.excessRankIc.toFixed(4)}</strong></div>
          <div><small>因果 β 中性 IC</small><strong class="${bm.betaAdjRankIc >= 0 ? 'bid' : 'ask'}">${bm.betaAdjRankIc.toFixed(4)}</strong></div>
          <div><small>对齐样本</small><strong>${fmtNum(bm.samples)}</strong></div>
        </div>
      </div>`
    : ''

  // v0.9 Single-Sided Execution Alpha (Arrival / TWAP — zero stamp duty!)
  const ea = diag.executionAlpha
  const execAlphaHtml =
    ea && ea.available
      ? `<div class="lab-block">
          <div class="maker-head">
            <h4>Execution Alpha 单边拆单 (免印花税 · ${ea.slices ?? 24} 切片)</h4>
            <span class="badge ${(ea.vsTwapBps ?? 0) >= 0 ? 'emerald' : 'amber'}">vs TWAP ${(ea.vsTwapBps ?? 0) >= 0 ? '+' : ''}${(ea.vsTwapBps ?? 0).toFixed(2)}bp</span>
          </div>
          <div class="ab-metrics">
            <div><small>相对 TWAP 省滑</small><strong class="${(ea.vsTwapBps ?? 0) >= 0 ? 'bid' : 'ask'}">${(ea.vsTwapBps ?? 0) >= 0 ? '+' : ''}${(ea.vsTwapBps ?? 0).toFixed(2)} bp</strong></div>
            <div><small>相对 Arrival</small><strong class="${(ea.vsArrivalBps ?? 0) >= 0 ? 'bid' : 'ask'}">${(ea.vsArrivalBps ?? 0) >= 0 ? '+' : ''}${(ea.vsArrivalBps ?? 0).toFixed(2)} bp</strong></div>
            <div><small>买单 / 卖单 vsTWAP</small><strong>${(ea.buyVsTwapBps ?? 0) >= 0 ? '+' : ''}${(ea.buyVsTwapBps ?? 0).toFixed(1)} / ${(ea.sellVsTwapBps ?? 0) >= 0 ? '+' : ''}${(ea.sellVsTwapBps ?? 0).toFixed(1)}bp</strong></div>
            <div><small>被动占比 / 省费</small><strong>${(ea.passiveRatioPct ?? 0).toFixed(0)}% · +${(ea.feeSavedBps ?? 0).toFixed(2)}bp</strong></div>
          </div>
        </div>`
      : ''

  // v0.9 Stateful Intraday Portfolio & Inventory Simulator
  const pf = diag.portfolio
  let portHtml = ''
  if (pf && pf.available) {
    const modeLbl =
      pf.mode === 'cn_t0_inventory'
        ? `A股 T0 底仓 (${pf.baseInventoryLots ?? 3}手)`
        : pf.mode === 'cn_long_only'
          ? 'A股 纯多头'
          : '多空库存'
    const eqPts = pf.equityCurve ?? []
    let eqSvg = ''
    if (eqPts.length >= 2) {
      const vals = eqPts.map((p) => p.pnlBps)
      const minV = Math.min(0, ...vals)
      const maxV = Math.max(0, ...vals)
      const sp = Math.max(1, maxV - minV)
      const W = 310
      const H = 56
      const d = vals
        .map((v, i) => {
          const x = (i / Math.max(1, vals.length - 1)) * (W - 8) + 4
          const y = H - 6 - ((v - minV) / sp) * (H - 12)
          return `${i === 0 ? 'M' : 'L'}${x.toFixed(1)},${y.toFixed(1)}`
        })
        .join(' ')
      const zy = H - 6 - ((0 - minV) / sp) * (H - 12)
      const stroke = (pf.netPnlBps ?? 0) >= 0 ? '#ff627a' : '#26d4ae'
      eqSvg = `<svg class="batch-svg" viewBox="0 0 ${W} ${H}" width="100%" height="${H}" aria-label="日内有状态库存组合净值曲线">
        <line x1="4" y1="${zy.toFixed(1)}" x2="${W - 4}" y2="${zy.toFixed(1)}" stroke="rgba(148,163,184,0.3)" stroke-dasharray="3 3" />
        <path d="${d}" fill="none" stroke="${stroke}" stroke-width="1.7" />
      </svg>`
    }
    portHtml = `<div class="lab-block">
      <div class="maker-head">
        <h4>有状态日内组合回测 (${modeLbl})</h4>
        <span class="badge ${(pf.netPnlBps ?? 0) >= 0 ? 'emerald' : 'rose'}">Sharpe ${(pf.sharpe ?? 0).toFixed(2)}</span>
      </div>
      <div class="ab-metrics">
        <div><small>费后净 PnL</small><strong class="${(pf.netPnlBps ?? 0) >= 0 ? 'bid' : 'ask'}">${(pf.netPnlBps ?? 0) >= 0 ? '+' : ''}${(pf.netPnlBps ?? 0).toFixed(1)} bp</strong></div>
        <div><small>最大回撤 (MaxDD)</small><strong class="ask">-${(pf.maxDrawdownBps ?? 0).toFixed(1)} bp</strong></div>
        <div><small>闭环胜率 / 笔数</small><strong>${(pf.winRatePct ?? 0).toFixed(0)}% · ${pf.roundTrips ?? 0}次</strong></div>
        <div><small>最大持仓 / 利用率</small><strong>${pf.maxAbsPosition ?? 0}/${pf.maxPositionLots ?? 3} · ${(pf.avgCapitalUtilPct ?? 0).toFixed(0)}%</strong></div>
      </div>
      ${eqSvg}
    </div>`
  }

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

  // v0.7 Intraday Time-Regime & Volatility Attribution Table
  const regimes = diag.regimes ?? []
  const regimeHtml = regimes.length
    ? `<div class="lab-block">
        <h4>${isCme ? 'CME 期货时段' : isCrypto ? 'Crypto 切片时段' : isUs ? '美股日内时段' : 'A股日内时段'} &amp; 波动率归因 (${diag.focusHorizonSec}s)</h4>
        <table class="mini-table">
          <thead><tr><th>时段 / 波动环境</th><th>IC</th><th>Mid</th><th>Exec</th><th>次/胜率</th></tr></thead>
          <tbody>
            ${regimes
              .map(
                (rg) => `<tr class="${rg.kind === 'vol' ? 'vol-row' : ''}">
              <td>${escapeHtml(rg.label.replace(/\s*\([^)]*\)/, ''))}</td>
              <td class="${rg.rankIc >= 0 ? 'bid' : 'ask'}">${rg.rankIc.toFixed(3)}</td>
              <td class="${rg.meanMidBps >= 0 ? 'bid' : 'ask'}">${rg.meanMidBps >= 0 ? '+' : ''}${rg.meanMidBps.toFixed(1)}</td>
              <td class="${rg.meanExecBps >= 0 ? 'bid' : 'ask'}">${rg.meanExecBps >= 0 ? '+' : ''}${rg.meanExecBps.toFixed(1)}</td>
              <td>${rg.signalCount}/${rg.hitRate.toFixed(0)}%</td>
            </tr>`,
              )
              .join('')}
          </tbody>
        </table>
      </div>`
    : ''

  // v0.9 2D Parameter Sensitivity Anti-Overfitting Heatmap + Bonferroni / BH-FDR Multiple-Testing Guard
  let sensHtml = ''
  if (factor.provenance === 'sandbox' && factor.code) {
    let gridBody = '<div class="empty-mini" style="padding:8px">点击「扫描 5×5 参数网格」检验当前窗口/阈值是否落于费后期望高原并通过多重检验</div>'
    let verdictBadge = ''
    let mtBanner = ''
    if (sensitivity) {
      const vCls = sensitivity.verdict === 'robust' ? 'emerald' : sensitivity.verdict === 'overfit_spike' ? 'rose' : 'amber'
      verdictBadge = `<span class="badge ${vCls}">${escapeHtml(sensitivity.verdictLabel)} (${sensitivity.stabilityScore})</span>`
      const mt = sensitivity.multipleTesting
      if (mt) {
        const mtCls = mt.bhPassedCount > 0 ? 'muted' : 'ask'
        mtBanner = `<div class="sens-meta mono ${mtCls}">多重检验 (${mt.trials}组): Bonferroni |t|≥${mt.bonferroniThresholdT} 通过 ${mt.bonferroniPassedCount} · BH-FDR(5%) 通过 ${mt.bhPassedCount} · 最佳 IC-t=${mt.bestIcTStat.toFixed(2)}${mt.warning ? ` · ${escapeHtml(mt.warning)}` : ''}</div>`
      }
      const maxAbs = Math.max(
        2,
        ...sensitivity.cells.flatMap((row) =>
          row.map((cell) => Math.abs(cell.expectedAfterFeeBps ?? cell.makerAfterFeeBps ?? cell.takerAfterFeeBps)),
        ),
      )
      const thHeads = sensitivity.thresholds.map((t) => `<th>${t}</th>`).join('')
      const rowsHtml = sensitivity.cells
        .map((row, ri) => {
          const wVal = sensitivity.windows[ri]
          const tds = row
            .map((cell, ci) => {
              const v = cell.expectedAfterFeeBps ?? (cell.signalCount > 0 ? cell.makerAfterFeeBps : cell.takerAfterFeeBps)
              const alpha = Math.min(0.62, 0.1 + (Math.abs(v) / maxAbs) * 0.52)
              const bg = v >= 0 ? `rgba(255, 98, 122, ${alpha.toFixed(2)})` : `rgba(38, 212, 174, ${alpha.toFixed(2)})`
              const tip = `窗口=${cell.w}, 阈值=${cell.th} | IC=${cell.rankIc.toFixed(3)} (t=${(cell.icTStat ?? 0).toFixed(1)}) | 期望费后=${v >= 0 ? '+' : ''}${v.toFixed(2)}bp | Maker成交=${cell.filledCount ?? 0} (${cell.fillRatePct.toFixed(0)}%)${cell.usedFallback ? ' [L2 Taker口径]' : ''} (点击应用)`
              return `<td><button type="button" class="sens-cell${cell.isCurrent ? ' cur' : ''}" style="background:${bg}" data-apply-sens="${ri}:${ci}" title="${escapeHtml(tip)}">${v >= 0 ? '+' : ''}${v.toFixed(1)}<small>${cell.rankIc.toFixed(2)}</small></button></td>`
            })
            .join('')
          return `<tr><th>w=${wVal}</th>${tds}</tr>`
        })
        .join('')
      gridBody = `
        <div class="sens-meta mono muted">${escapeHtml(sensitivity.windowLabel)} × 阈值 · 期望费后正高原占比 ${sensitivity.positiveRatioPct}% · 点击格子一键应用</div>
        ${mtBanner}
        <table class="sens-table">
          <thead><tr><th>W\\Th</th>${thHeads}</tr></thead>
          <tbody>${rowsHtml}</tbody>
        </table>`
    }
    sensHtml = `
      <div class="lab-block sens-box">
        <div class="maker-head">
          <h4>2D 参数敏感性 &amp; 多重检验 (防过拟合)</h4>
          <button type="button" class="outline-btn" data-run-sensitivity="1">扫描 5×5 参数网格</button>
        </div>
        ${verdictBadge ? `<div style="margin:5px 0">${verdictBadge}</div>` : ''}
        ${gridBody}
      </div>`
  }

  // Factor A/B Orthogonalized Comparison Block
  const others = allFactors.filter((x) => x.id !== factor.id)
  let abHtml = ''
  if (others.length > 0) {
    const selB = others.some((x) => x.id === compareOtherId) ? compareOtherId : others[0].id
    const opts = others
      .map((x) => `<option value="${escapeHtml(x.id)}" ${x.id === selB ? 'selected' : ''}>${escapeHtml(x.name)} (${x.grid})</option>`)
      .join('')
    let resHtml = '<div class="empty-mini" style="padding:8px">点击「正交对比」计算因子相关度与残差增量 IC</div>'
    if (compareResult && !compareResult.error) {
      resHtml = `
        <div class="ab-metrics">
          <div><small>Spearman 相关</small><strong>${compareResult.spearmanCorr.toFixed(3)}</strong></div>
          <div><small>等权组合 RankIC</small><strong class="${compareResult.comboRankIc >= 0 ? 'bid' : 'ask'}">${compareResult.comboRankIc.toFixed(4)}</strong></div>
          <div><small>${escapeHtml(compareResult.factorA.name.slice(0, 7))} ⊥ B</small><strong class="${compareResult.factorA.orthRankIc >= 0 ? 'bid' : 'ask'}">${compareResult.factorA.orthRankIc.toFixed(4)}</strong></div>
          <div><small>${escapeHtml(compareResult.factorB.name.slice(0, 7))} ⊥ A</small><strong class="${compareResult.factorB.orthRankIc >= 0 ? 'bid' : 'ask'}">${compareResult.factorB.orthRankIc.toFixed(4)}</strong></div>
        </div>`
    } else if (compareResult?.error) {
      resHtml = `<div class="empty-mini">${escapeHtml(compareResult.error)}</div>`
    }
    abHtml = `
      <div class="lab-block ab-box">
        <h4>双因子 A/B 正交对比 (增量 Alpha 检验)</h4>
        <div class="ab-controls">
          <select id="compareFactorSelect" aria-label="对比因子 B">${opts}</select>
          <button type="button" class="outline-btn" data-run-compare="1">正交对比</button>
        </div>
        ${resHtml}
      </div>`
  }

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
      <div class="causal-top">
        <strong>${causalIcon} ${provLabel} · 网格 ${escapeHtml(gridBadge)}</strong>
        <div class="export-btns">
          <button type="button" class="mini-btn" data-export-factor="polars">导出 Polars</button>
          <button type="button" class="mini-btn" data-export-factor="numpy">NumPy</button>
        </div>
      </div>
      <span>${escapeHtml(c.message)}</span>
    </div>
    <div class="lab-kpis">
      <div class="kpi"><small>RankIC (${diag.focusHorizonSec}s · HAC t=${(fs?.icTStat ?? 0).toFixed(1)})</small><strong class="${(fs?.rankIc ?? 0) >= 0 ? 'bid' : 'ask'}">${(fs?.rankIc ?? 0).toFixed(4)}</strong></div>
      <div class="kpi"><small>Mid 均值 / 独立触发</small><strong class="${(fs?.meanMidBps ?? 0) >= 0 ? 'bid' : 'ask'}">${(fs?.meanMidBps ?? 0) >= 0 ? '+' : ''}${(fs?.meanMidBps ?? 0).toFixed(1)} / ${(fs?.nonOverlapMidBps ?? fs?.meanMidBps ?? 0).toFixed(1)} bp</strong></div>
      <div class="kpi"><small>Taker Exec (独立 t=${(fs?.nonOverlapExecTStat ?? 0).toFixed(1)})</small><strong class="${(fs?.meanExecBps ?? 0) >= 0 ? 'bid' : 'ask'}">${(fs?.meanExecBps ?? 0) >= 0 ? '+' : ''}${(fs?.meanExecBps ?? 0).toFixed(1)} bp</strong></div>
      <div class="kpi"><small>独立信号 / 半衰期</small><strong>${fs?.nonOverlapSignals ?? fs?.signalCount ?? 0}次 · ${diag.distribution.halfLifeSec}s</strong></div>
    </div>
    ${benchHtml}
    ${makerHtml}
    ${execAlphaHtml}
    ${portHtml}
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
    ${regimeHtml}
    ${sensHtml}
    ${abHtml}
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

export function renderBatchLab(batch: BatchAlphaPayload | null, container: HTMLElement): void {
  if (!batch) {
    container.innerHTML =
      '<div class="empty-lab">点击下方编辑器中的「跨日批量回测 (ICIR)」，将自动在所有已加载会话（含自动补齐的跨日/多股会话）上评估同一套因子，输出 ICIR、T-Stat、累计 Taker vs Maker 曲线及全局跨日打脸现场导航。</div>'
    return
  }

  const agg = batch.aggregate
  // Build crisp inline SVG cumulative Taker vs Maker curve
  const tk = agg.cumTakerCurve
  const mk = agg.cumMakerCurve
  const allPts = [0, ...tk, ...mk]
  const minY = Math.min(...allPts)
  const maxY = Math.max(...allPts)
  const ySpan = Math.max(1, maxY - minY)
  const svgW = 310
  const svgH = 74
  const toPath = (arr: number[]) => {
    if (!arr.length) return ''
    const pts = [0, ...arr]
    return pts
      .map((v, i) => {
        const x = (i / Math.max(1, pts.length - 1)) * (svgW - 12) + 6
        const y = svgH - 8 - ((v - minY) / ySpan) * (svgH - 16)
        return `${i === 0 ? 'M' : 'L'}${x.toFixed(1)},${y.toFixed(1)}`
      })
      .join(' ')
  }
  const zeroY = svgH - 8 - ((0 - minY) / ySpan) * (svgH - 16)

  const sessRows = batch.sessions
    .map(
      (r) => `<tr data-batch-session="${escapeHtml(r.sessionId)}" class="clickable-row" title="点击切换至该会话">
      <td>${escapeHtml(r.symbol)}</td>
      <td class="${r.rankIc >= 0 ? 'bid' : 'ask'}">${r.rankIc.toFixed(3)}</td>
      <td class="${r.takerExecBps >= 0 ? 'bid' : 'ask'}">${r.takerExecBps >= 0 ? '+' : ''}${r.takerExecBps.toFixed(1)}</td>
      <td class="${r.makerNetBps >= 0 ? 'bid' : 'ask'}">${r.makerNetBps >= 0 ? '+' : ''}${r.makerNetBps.toFixed(1)}</td>
      <td>${r.makerFillRatePct.toFixed(0)}%</td>
    </tr>`,
    )
    .join('')

  const renderCases = (list: DiagnosticCase[], emptyMsg: string) =>
    list.length
      ? list
          .map(
            (cs) => `<button type="button" class="case-row batch-case" data-batch-jump="${escapeHtml(cs.sessionId || '')}:${cs.tsUs}" title="点击自动切换会话并直达微观盘口现场">
          <span class="batch-sym">${escapeHtml((cs.symbol || '').slice(0, 9))}</span>
          <span class="case-time">${cs.timeStr}</span>
          <span class="case-sig ${cs.signal > 0 ? 'bid' : 'ask'}">${cs.signal > 0 ? '多' : '空'}</span>
          <span class="case-ret ${cs.execBps >= 0 ? 'bid' : 'ask'}">${cs.execBps >= 0 ? '+' : ''}${cs.execBps.toFixed(1)}bp</span>
        </button>`,
          )
          .join('')
      : `<div class="empty-mini">${emptyMsg}</div>`

  const cs = batch.crossSectional
  const csHtml = cs
    ? `<div class="lab-block">
        <div class="maker-head">
          <h4>真实截面 RankIC (Cross-Sectional)</h4>
          <span class="badge ${cs.available ? 'sky' : 'amber'}">${cs.available ? `CS-ICIR ${cs.csIcir.toFixed(2)}` : '单标的/无重叠日'}</span>
        </div>
        ${
          cs.available
            ? `<div class="ab-metrics">
                <div><small>截面均 RankIC</small><strong class="${cs.meanCsRankIc >= 0 ? 'bid' : 'ask'}">${cs.meanCsRankIc.toFixed(4)}</strong></div>
                <div><small>CS-ICIR / T-Stat</small><strong>${cs.csIcir.toFixed(2)} · t=${cs.csTStat.toFixed(1)}</strong></div>
                <div><small>截面组 / 标的</small><strong>${cs.groupCount}组 · ${cs.symbolCount}只</strong></div>
                <div><small>同步截面点</small><strong>${fmtNum(cs.timestampCount)}</strong></div>
              </div>`
            : `<div class="empty-mini">${escapeHtml(cs.note)}</div>`
        }
      </div>`
    : ''

  const io = batch.isOosSplit
  const ioHtml =
    io && io.available && io.is && io.oos
      ? `<div class="lab-block">
          <div class="maker-head">
            <h4>样本内 / 样本外切分 (IS vs OOS)</h4>
            <span class="badge ${(io.oos.meanRankIc ?? 0) > 0 ? 'emerald' : 'amber'}">IC留存 ${(io.icRetentionPct ?? 0).toFixed(0)}%</span>
          </div>
          <div class="sens-meta mono muted">${escapeHtml(io.splitRule || '')}</div>
          <table class="mini-table">
            <thead><tr><th>样本集</th><th>场次</th><th>RankIC</th><th>ICIR</th><th>Maker费后</th></tr></thead>
            <tbody>
              <tr><td>IS (样本内)</td><td>${io.is.sessionCount}</td><td class="${io.is.meanRankIc >= 0 ? 'bid' : 'ask'}">${io.is.meanRankIc.toFixed(4)}</td><td>${io.is.icir.toFixed(2)}</td><td class="${io.is.weightedMakerAfterFeeBps >= 0 ? 'bid' : 'ask'}">${io.is.weightedMakerAfterFeeBps >= 0 ? '+' : ''}${io.is.weightedMakerAfterFeeBps.toFixed(1)}bp</td></tr>
              <tr><td>OOS (样本外)</td><td>${io.oos.sessionCount}</td><td class="${io.oos.meanRankIc >= 0 ? 'bid' : 'ask'}">${io.oos.meanRankIc.toFixed(4)}</td><td>${io.oos.icir.toFixed(2)}</td><td class="${io.oos.weightedMakerAfterFeeBps >= 0 ? 'bid' : 'ask'}">${io.oos.weightedMakerAfterFeeBps >= 0 ? '+' : ''}${io.oos.weightedMakerAfterFeeBps.toFixed(1)}bp</td></tr>
            </tbody>
          </table>
        </div>`
      : ''

  container.innerHTML = `
    <div class="causal-banner ${batch.allCausalityPassed ? 'ok' : 'fail'}">
      <strong>${batch.allCausalityPassed ? '✓' : '⚠'} ${escapeHtml(batch.name)} · ${batch.sessionCount} 会话 (${batch.grid}${batch.source === 'offline_disk_cache' ? ' · 离线磁盘 Panel' : ''})</strong>
      <span>视野 ${batch.focusHorizonSec}s · 延迟 +${batch.latencyMs}ms · ${batch.scopeWarning ? escapeHtml(batch.scopeWarning) : `全会话未来函数检测${batch.allCausalityPassed ? '通过' : '存在告警'}`}</span>
    </div>
    <div class="lab-kpis">
      <div class="kpi"><small>时序均值 RankIC</small><strong class="${agg.meanRankIc >= 0 ? 'bid' : 'ask'}">${agg.meanRankIc.toFixed(4)}</strong></div>
      <div class="kpi"><small>TS-ICIR / T-Stat</small><strong class="${agg.icir >= 0 ? 'bid' : 'ask'}">${agg.icir.toFixed(2)} · t=${agg.tStat.toFixed(2)}</strong></div>
      <div class="kpi"><small>加权 Maker 费后 / Sharpe</small><strong class="${(agg.weightedMakerAfterFeeBps ?? agg.meanMakerNetBps) >= 0 ? 'bid' : 'ask'}">${(agg.weightedMakerAfterFeeBps ?? agg.meanMakerNetBps) >= 0 ? '+' : ''}${(agg.weightedMakerAfterFeeBps ?? agg.meanMakerNetBps).toFixed(1)}bp · ${(agg.sessionSharpeMaker ?? 0).toFixed(2)}</strong></div>
      <div class="kpi"><small>Maker 最大回撤 / 胜场率</small><strong>-${(agg.maxDrawdownMakerBps ?? 0).toFixed(0)}bp · ${(agg.winSessionRatePct ?? 0).toFixed(0)}%</strong></div>
    </div>
    ${csHtml}
    ${ioHtml}
    <div class="lab-block">
      <div class="curve-legend">
        <h4>笔数加权累计费后 PnL (bp)</h4>
        <span><i class="dot-c maker"></i>Maker 费后</span>
        <span><i class="dot-c taker"></i>Taker 费后</span>
      </div>
      <svg class="batch-svg" viewBox="0 0 ${svgW} ${svgH}" width="100%" height="${svgH}" aria-label="累计 Taker 与 Maker 收益曲线">
        <line x1="6" y1="${zeroY.toFixed(1)}" x2="${svgW - 6}" y2="${zeroY.toFixed(1)}" stroke="rgba(148,163,184,0.3)" stroke-dasharray="3 3" />
        <path d="${toPath(tk)}" fill="none" stroke="#60a5fa" stroke-width="1.8" />
        <path d="${toPath(mk)}" fill="none" stroke="#26d4ae" stroke-width="2" />
      </svg>
    </div>
    <div class="lab-block">
      <h4>逐会话回测明细（点击切换）</h4>
      <table class="mini-table">
        <thead><tr><th>标的</th><th>IC</th><th>Taker</th><th>Maker</th><th>成交率</th></tr></thead>
        <tbody>${sessRows}</tbody>
      </table>
    </div>
    <div class="lab-block">
      <h4>跨日全局最惨打脸案例（一键跳现场）</h4>
      <div class="case-list">${renderCases(batch.globalCases.worstMisses, '无全局打脸样本')}</div>
    </div>
    <div class="lab-block">
      <h4>跨日全局最佳命中案例</h4>
      <div class="case-list">${renderCases(batch.globalCases.bestHits, '无全局命中样本')}</div>
    </div>
  `
}

export function renderCatalogResults(cat: CatalogScanPayload, container: HTMLElement): void {
  const pairHtml = cat.pairs.length
    ? cat.pairs
        .map(
          (p, i) => `<div class="cat-item">
          <div>
            <strong>${escapeHtml(p.label)}</strong>
            <small class="mono muted">${escapeHtml(p.exchange)} 双表自动配对 · ${escapeHtml(p.symbols.join(', ') || '全部标的')}</small>
          </div>
          <button type="button" class="primary-btn" data-cat-pair="${i}">加载双表</button>
        </div>`,
        )
        .join('')
    : ''

  const fileHtml = cat.files.length
    ? cat.files
        .slice(0, 20)
        .map(
          (f) => `<div class="cat-item">
          <div>
            <strong class="mono">${escapeHtml(f.relPath)}</strong>
            <small class="muted">${escapeHtml(f.kind)} · ${(f.sizeBytes / 1024).toFixed(0)} KB ${f.symbols.length ? `· ${escapeHtml(f.symbols.slice(0, 3).join(','))}` : ''}</small>
          </div>
          <button type="button" class="outline-btn" data-cat-file="${escapeHtml(f.path)}" data-cat-kind="${escapeHtml(f.kind)}">加载</button>
        </div>`,
        )
        .join('')
    : '<div class="empty-mini">目录下未发现 CSV / Parquet 行情文件</div>'

  container.innerHTML = `
    <div class="cat-root mono muted">目录: ${escapeHtml(cat.root)} (${cat.files.length} 个文件 · ${cat.pairs.length} 组双表配对)</div>
    ${pairHtml ? `<div class="cat-group"><h4>自动配对的双表数据集</h4>${pairHtml}</div>` : ''}
    <div class="cat-group"><h4>单文件 / MBP 快照 / Parquet</h4>${fileHtml}</div>
  `
}

export function renderLiveMonitor(
  live: LiveMonitorPayload,
  cardsContainer: HTMLElement,
  alertsContainer: HTMLElement,
): void {
  cardsContainer.innerHTML = live.stocks
    .map((st) => {
      const up = st.change >= 0
      const tone = up ? 'bid' : 'ask'
      const spk = st.sparkline
      let pathD = ''
      if (spk.length >= 2) {
        const minP = Math.min(...spk)
        const maxP = Math.max(...spk)
        const sp = Math.max(0.01, maxP - minP)
        pathD = spk
          .map((p, i) => {
            const x = (i / (spk.length - 1)) * 220
            const y = 34 - ((p - minP) / sp) * 28
            return `${i === 0 ? 'M' : 'L'}${x.toFixed(1)},${y.toFixed(1)}`
          })
          .join(' ')
      }
      const maxQ = Math.max(
        100,
        ...st.bids.map((b) => b.qty),
        ...st.asks.map((a) => a.qty),
      )
      const dec = st.priceDecimals ?? 2
      const asksHtml = [...st.asks]
        .reverse()
        .map((a) => {
          const w = Math.min(100, (a.qty / maxQ) * 100)
          return `<div class="live-lvl"><span class="ask">${a.price.toFixed(dec)}</span><div class="live-bar-t"><i class="ask" style="width:${w.toFixed(0)}%"></i></div><span class="mono">${fmtNum(a.qty)}</span><small class="muted">${a.orders}笔</small></div>`
        })
        .join('')
      const bidsHtml = st.bids
        .map((b) => {
          const w = Math.min(100, (b.qty / maxQ) * 100)
          return `<div class="live-lvl"><span class="bid">${b.price.toFixed(dec)}</span><div class="live-bar-t"><i class="bid" style="width:${w.toFixed(0)}%"></i></div><span class="mono">${fmtNum(b.qty)}</span><small class="muted">${b.orders}笔</small></div>`
        })
        .join('')
      const cur = st.currency || (st.calendar === 'US_NASDAQ' ? '$' : '¥')
      const farWarn = st.farAsk5s > (st.calendar === 'US_NASDAQ' ? 1000 : 2500) || st.farBid5s > (st.calendar === 'US_NASDAQ' ? 1000 : 2500)
      const alphaBadge =
        st.alphaValue !== undefined && st.alphaValue !== null
          ? `<span class="badge ${st.alphaSignal ? 'amber' : 'violet'}">α ${st.alphaValue.toFixed(2)}</span>`
          : ''
      return `<article class="live-card${farWarn ? ' alert-ring' : ''}">
        <div class="live-card-head">
          <div>
            <strong>${escapeHtml(st.symbol)}</strong>
            <span class="muted">${escapeHtml(st.name)}</span>
            <span class="badge sky">${escapeHtml(st.exchange)}${st.datasetDate ? ` · ${escapeHtml(st.datasetDate)}` : ''}</span>
            ${alphaBadge}
          </div>
          <span class="mono muted">${escapeHtml(st.timeStr)}</span>
        </div>
        <div class="live-px-row">
          <div class="live-px ${tone}">${cur}${st.close.toFixed(dec)}</div>
          <div class="live-chg ${tone}">${st.change >= 0 ? '+' : ''}${st.change.toFixed(dec)} (${st.changePct >= 0 ? '+' : ''}${st.changePct.toFixed(2)}%)</div>
          <svg class="live-spark" viewBox="0 0 220 38" width="120" height="32" aria-hidden="true">
            <path d="${pathD}" fill="none" stroke="${up ? '#ff627a' : '#26d4ae'}" stroke-width="1.6" />
          </svg>
        </div>
        <div class="live-depth-grid">
          <div class="live-side">${asksHtml || '<div class="empty-mini">无卖盘</div>'}</div>
          <div class="live-side">${bidsHtml || '<div class="empty-mini">无买盘</div>'}</div>
        </div>
        <div class="live-card-foot">
          <span class="mono">CVD <b class="${st.cvd >= 0 ? 'bid' : 'ask'}">${st.cvd >= 0 ? '+' : ''}${fmtNum(st.cvd)}</b></span>
          <span class="mono">远端撤 <b class="${farWarn ? 'warn' : ''}">${fmtNum(st.farAsk5s + st.farBid5s)}</b></span>
          <span class="mono muted">${fmtNum(st.events)}笔</span>
          <button type="button" class="outline-btn" data-live-open="${escapeHtml(st.symbol)}">进入 L3 复盘 ↗</button>
        </div>
      </article>`
    })
    .join('')

  if (!live.alerts.length) {
    alertsContainer.innerHTML = '<div class="empty-mini">等待实时微观结构异动信号（冰山吸收 / 晃骗撤单 / 远端同步撤离 / 封单撤离）…</div>'
  } else {
    alertsContainer.innerHTML = live.alerts
      .slice(0, 40)
      .map((al) => {
        const cur = al.currency || (al.calendar === 'US_NASDAQ' ? '$' : '¥')
        const unit = al.calendar?.startsWith('CME_') ? '手' : '股'
        return `<button type="button" class="live-alert-row ${al.severity}" data-live-open="${escapeHtml(al.symbol)}">
        <div class="al-top">
          <strong>${escapeHtml(al.symbol)} · ${escapeHtml(al.title)}</strong>
          <span class="mono">${escapeHtml(al.timeStr)}</span>
        </div>
        <div class="al-bot mono">
          <span>${escapeHtml(al.code)}</span>
          <span>${cur}${al.price.toFixed(2)} × ${fmtNum(al.qty)}${unit}</span>
        </div>
      </button>`
      })
      .join('')
  }
}

export function renderTapeRows(
  data: EventsPagePayload,
  tbody: HTMLElement,
  calendar?: MarketCalendarInfo | null,
): void {
  if (!data.rows.length) {
    tbody.innerHTML = '<tr><td colspan="9" class="empty-td">当前视口与筛选条件下没有逐笔事件</td></tr>'
    return
  }
  const isCrypto = isCryptoCal(calendar)
  const dec = pxDecimals(calendar)
  tbody.innerHTML = data.rows
    .map((r) => {
      const tone = r.kind === 1 ? (r.aggressor > 0 ? 'bid' : r.aggressor < 0 ? 'ask' : 'warn') : r.side > 0 ? 'bid' : 'ask'
      const dirTxt =
        r.kind === 1
          ? r.orderId === 0 && r.buyId === 0 && r.sellId === 0
            ? isCrypto
              ? r.aggressor > 0
                ? '主买'
                : r.aggressor < 0
                  ? '主卖'
                  : '成交'
              : r.aggressor > 0
                ? '隐藏主买'
                : '隐藏主卖'
            : r.aggressor > 0
              ? '主买'
              : r.aggressor < 0
                ? '主卖'
                : '竞价'
          : r.side > 0
            ? '买盘'
            : '卖盘'
      const glyph = r.kind === 0 ? (r.side > 0 ? '▲' : '▼') : r.kind === 1 ? '◆' : '×'
      const badge = r.isFarCancel ? '<span class="pill-far">&gt;10档</span>' : ''
      const oidCell =
        r.orderId > 0
          ? String(r.orderId)
          : isCrypto
            ? '<span class="muted">L2</span>'
            : '<span class="muted">Hidden</span>'
      const actionCell =
        r.orderId > 0
          ? `<button type="button" class="link-btn" data-inspect-oid="${r.orderId}">轨迹 ↗</button>`
          : isCrypto
            ? '<span class="muted">L2 MBP</span>'
            : '<span class="muted">Type 5</span>'
      return `<tr data-ev-idx="${r.idx}" data-ev-ts="${r.tsUs}" data-oid="${r.orderId}">
        <td>${r.timeStr}</td>
        <td>${oidCell}</td>
        <td><span class="${tone}">${glyph} ${r.kindLabel}</span> ${badge}</td>
        <td class="${tone}">${dirTxt}</td>
        <td class="${tone}">${r.price.toFixed(dec)}</td>
        <td>${fmtQty(r.qty, calendar)}</td>
        <td>${fmtQty(r.left, calendar)}</td>
        <td>${fmtQty(r.levelQty, calendar)}</td>
        <td>${actionCell}</td>
      </tr>`
    })
    .join('')
}

export function renderAuditPanel(
  caps: DataCapabilities,
  audit: DataAuditReport,
  sessionId: string,
  container: HTMLElement,
  engineBackend?: string,
  fromCache?: boolean,
): void {
  const cards: [string, string][] = [
    ['真实数据源', caps.dataSource || `${caps.exchange} · ${caps.bookType}`],
    ['市场日历 / 币种', `${caps.calendar || 'CN_ASHARE'} (${caps.currency || '¥'})${caps.datasetDate ? ` · ${caps.datasetDate}` : ''}`],
    ['撮合引擎内核', `${engineBackend || 'Rust L3 Core'}${fromCache ? ' (mmap 缓存命中)' : ''}`],
    ['原始委托 / 成交行', `${fmtNum(audit.rawOrderRows)} / ${fmtNum(audit.rawTradeRows)}`],
    ['标准事件总数', fmtNum(audit.canonicalEvents)],
    ['连续竞价事件', fmtNum(audit.continuousEvents)],
    ['开/收盘集合竞价', `${fmtNum(audit.openAuctionEvents)} / ${fmtNum(audit.closeAuctionEvents)}`],
    ['主动方向推导笔数', fmtNum(audit.inferredAggressorFills)],
    ['未匹配被动成交', fmtNum(audit.unmatchedPassiveFills)],
    ['未匹配撤单', fmtNum(audit.unmatchedCancels)],
    ['价格自动缩放因子', `÷ ${audit.detectedPriceScale}`],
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

export function renderOrderLifecycleModal(
  lc: OrderLifecyclePayload,
  container: HTMLElement,
  calendar?: MarketCalendarInfo | null,
): void {
  const cur = calendar?.currency ?? '¥'
  const dec = pxDecimals(calendar)
  const unit = calUnit(calendar)
  const tone = lc.side > 0 ? 'bid' : 'ask'
  const dirTxt = lc.side > 0 ? '买盘' : '卖盘'
  const traj = lc.trajectory ?? []
  const initAhead = traj.length ? traj[0].queueAhead : 0
  const minRank = traj.length ? Math.min(...traj.map((p) => p.rank)) : 0
  const rows = lc.events
    .slice(0, 300)
    .map(
      (ev) => `<button type="button" class="lc-row" data-go-us="${ev.tsUs}" data-go-idx="${ev.eventIdx}">
      <span>${ev.timeStr}</span>
      <span>${ev.kindLabel}</span>
      <span>${fmtQty(ev.qty, calendar)}</span>
      <span>${fmtQty(ev.left, calendar)}</span>
      <span>${ev.rank ? `${dirTxt[0]}${ev.rank}` : '&gt;20'}</span>
    </button>`,
    )
    .join('')

  container.innerHTML = `
    <div class="lc-summary">
      <h3 class="${tone}">${dirTxt} ${cur}${lc.price.toFixed(dec)} · 委托 #${lc.orderId}</h3>
      <p>初始 <b>${fmtQty(lc.initQty, calendar)}</b> ${unit} · 成交 <b>${fmtQty(lc.filledQty, calendar)}</b> · 撤单 <b>${fmtQty(lc.canceledQty, calendar)}</b> · 剩余 <b>${fmtQty(lc.remainingQty, calendar)}</b>${traj.length ? ` · 入队排前 <b>${fmtQty(initAhead, calendar)}</b> ${unit} · 最高达 <b>${dirTxt[0]}${minRank}</b>` : ''}</p>
      <div class="lc-actions">
        <button type="button" class="primary-btn" data-trace-span="${lc.startUs}:${lc.endUs}" data-trace-oid="${lc.orderId}">在主图高亮轨迹 & 展开排队副轨 ↗</button>
      </div>
    </div>
    <div class="lc-head"><span>时间</span><span>事件</span><span>数量(${unit})</span><span>剩余</span><span>实时档位</span></div>
    <div class="lc-list">${rows}</div>
    <p class="lc-hint">点击任一事件将视口收窄至 2 秒并固定该时刻的 L3 队列盘口。</p>
  `
}
