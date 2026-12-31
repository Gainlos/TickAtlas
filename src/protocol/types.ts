export type ClockMode = 'physical' | 'event' | 'volume'
export type AggMode = 'tw_avg' | 'max' | 'last'
export type SubchartMode = 'cvd' | 'ofi' | 'alpha' | 'spread'
export type AlphaGrid = '1s' | '100ms' | '500ms' | 'event_bar' | 'volume_bar'
export type TapeFilter = 'all' | 'add' | 'fill' | 'cancel' | 'big_add' | 'big_cancel' | 'far_cancel'

export interface MarketCalendarInfo {
  id: 'CN_ASHARE' | 'US_NASDAQ' | string
  currency: string
  tz: string
  continuousStartUs: number
  closeAuctionStartUs: number
  tradingEndUs: number
  dayBufferEndS: number
  lunchFoldUs: number
  morningWallOffsetS: number
  afternoonWallOffsetS: number
  hasPriceLimits: boolean
  qtyScale?: number
  qtyUnit?: string
  tickSizeCents?: number
  priceScale?: number
  priceDecimals?: number
  lotSize?: number
  defaultMakerFeeBps?: number
  defaultTakerFeeBps?: number
  defaultStampDutyBps?: number
  defaultSimQty?: number
}

export interface DataCapabilities {
  exchange: string
  symbol: string
  bookType: string
  hasAggressor: boolean
  hasOrderLifecycle: boolean
  hasCallAuction: boolean
  maxDepth: number
  timeUnit: string
  sourceFiles: string[]
  calendar?: string
  currency?: string
  datasetDate?: string
  dataSource?: string
}

export interface LobsterDatasetEntry {
  symbol: string
  name: string
  date: string
  levels: number
  size_mb: number
  desc: string
  cached: boolean
}

export interface BinanceSliceEntry {
  label: string
  startHour: number
  endHour: number
}

export interface BinanceDatasetEntry {
  symbol: string
  base_asset: string
  name: string
  market: string
  tardis_exchange: string
  date: string
  l2_size_mb: number
  trades_size_mb: number
  qty_scale: number
  slices: BinanceSliceEntry[]
  desc: string
  cached: boolean
}

export interface CmeSliceEntry {
  label: string
  desc: string
  startMin: number
  endMin: number
}

export interface CmeDatasetEntry {
  symbol: string
  front_symbol: string
  name: string
  exchange: string
  date: string
  tick_size_cents: number
  size_mb: number
  default_start_min: number
  default_end_min: number
  slices: CmeSliceEntry[]
  desc: string
  cached: boolean
}

export interface DataAuditReport {
  rawOrderRows: number
  rawTradeRows: number
  canonicalEvents: number
  openAuctionEvents: number
  continuousEvents: number
  closeAuctionEvents: number
  inferredAggressorFills: number
  missingAggressorOrders: number
  unmatchedPassiveFills: number
  unmatchedCancels: number
  overReducedEvents: number
  marketOrBestOrders: number
  droppedOutOfSession: number
  detectedPriceScale: number
  warnings: string[]
}

export interface SessionStats {
  open: number
  close: number
  high: number
  low: number
  limitUp?: number
  limitDown?: number
  limitPct?: number
  totalVol: number
  buyVol: number
  sellVol: number
  cvd: number
  fills: number
  events: number
  bigAdds: number
  bigCancels: number
  farCancels: number
  maxLogQty: number
  engineBackend?: string
  qtyScale?: number
  qtyUnit?: string
}

export interface CausalityReport {
  checked: boolean
  passed: boolean
  firstLeakIdx?: number | null
  firstLeakTime?: string | null
  maxDiff?: number
  message: string
}

export interface HorizonMetric {
  horizonSec: number
  latencyMs: number
  samples: number
  effectiveSamples?: number
  ic: number
  rankIc: number
  excessRankIc?: number | null
  icTStat?: number
  signalCount: number
  nonOverlapSignals?: number
  meanMidBps: number
  meanExecBps: number
  nonOverlapMidBps?: number
  nonOverlapExecBps?: number
  nonOverlapExecTStat?: number
  nonOverlapTakerAfterFeeBps?: number
  execTStat?: number
  takerAfterFeeBps?: number
  roundTripCostBps?: number
  hitRate: number
  execHitRate?: number
  avgSpreadBps: number
}

export interface ExecConfig {
  feeBps: number
  makerFeeBps?: number
  takerFeeBps?: number
  stampDutyBps: number
  maxWaitMs: number
  cancelLatencyMs: number
  chaseOnTimeout: boolean
  exitMode?: 'taker_sweep' | 'maker_passive'
  exitMaxWaitMs?: number
  warmupExcludeS?: number
  simQty?: number
}

export interface LatencyPoint {
  latencyMs: number
  rankIc: number
  meanMidBps: number
  meanExecBps: number
  hitRate: number
}

export interface MakerSimPayload {
  available: boolean
  engine?: string
  exitModel?: string
  reason?: string
  simulatedSignals: number
  executedSignals?: number
  filledCount: number
  filledPassive?: number
  filledCancelRace?: number
  filledPartial?: number
  filledPartialOnly?: number
  filledPartialChase?: number
  filledChase?: number
  filledChaseOnly?: number
  unfilledCount?: number
  makerExitPassiveCount?: number
  fillRatePct: number
  avgFillRatioPct?: number
  totalFilledWeight?: number
  totalHybridWeight?: number
  totalExecRatePct?: number
  avgWaitMs: number
  avgQueueAhead: number
  makerMidBps: number
  makerNetBps: number
  makerAfterFeeBps?: number
  expectedMakerAfterFeeBps?: number
  hybridAfterFeeBps?: number
  roundTripCostBps?: number
  takerRoundTripCostBps?: number
  avgExitSlipBps?: number
  takerExecBps?: number
  takerAfterFeeBps?: number
  makerAdvantageBps?: number
  makerAdvantageAfterFeeBps?: number
  adverseSel1sBps: number
  adverseSel5sBps: number
  execConfig?: ExecConfig
}

export interface ExecutionAlphaPayload {
  available: boolean
  reason?: string
  stampDutyExcluded?: boolean
  slices?: number
  vsTwapBps?: number
  priceVsTwapBps?: number
  feeSavedBps?: number
  vsArrivalBps?: number
  passiveRatioPct?: number
  avgWaitMs?: number
  buyVsTwapBps?: number
  sellVsTwapBps?: number
}

export interface PortfolioSimPayload {
  available: boolean
  reason?: string
  mode: 'cn_t0_inventory' | 'cn_long_only' | 'long_short' | string
  allowShort?: boolean
  baseInventoryLots?: number
  maxPositionLots?: number
  netPnlBps?: number
  grossPnlBps?: number
  totalCostBps?: number
  maxDrawdownBps?: number
  sharpe?: number
  winRatePct?: number
  tradeCount?: number
  roundTrips?: number
  turnoverLots?: number
  maxAbsPosition?: number
  avgCapitalUtilPct?: number
  equityCurve?: { tsUs: number; timeStr: string; pnlBps: number; pos: number }[]
}

export interface BenchmarkSummaryPayload {
  symbol: string
  samples: number
  rawRankIc: number
  excessRankIc: number
  betaAdjRankIc: number
  beta: number
}

export interface RegimeBreakdownRow {
  key: string
  label: string
  kind: 'time' | 'vol'
  samples: number
  signalCount: number
  rankIc: number
  meanMidBps: number
  meanExecBps: number
  hitRate: number
  inSampleWarning?: string
}

export interface SensitivityCell {
  w: number
  th: number
  code: string
  rankIc: number
  icTStat?: number
  nonOverlapExecTStat?: number
  meanMidBps: number
  takerExecBps: number
  takerAfterFeeBps: number
  makerNetBps: number
  makerAfterFeeBps: number
  expectedAfterFeeBps?: number
  fillRatePct: number
  filledCount?: number
  usedFallback?: boolean
  signalCount: number
  nonOverlapSignals?: number
  isCurrent: boolean
}

export interface Sensitivity2DPayload {
  grid: string
  focusHorizonSec: number
  latencyMs: number
  windowLabel: string
  windowMode: string
  baseWindow: number
  baseThreshold: number
  windows: number[]
  thresholds: number[]
  cells: SensitivityCell[][]
  positiveRatioPct: number
  stabilityScore: number
  verdict: 'robust' | 'moderate' | 'overfit_spike'
  verdictLabel: string
  multipleTesting?: {
    trials: number
    bonferroniAlpha: number
    bonferroniThresholdT: number
    bestExecTStat: number
    bestIcTStat: number
    bonferroniPassedCount: number
    bhPassedCount: number
    warning: string
  }
}

export interface QuantileBin {
  label: string
  lo: number
  hi: number
  count: number
  meanMidBps: number
  meanExecLongBps: number
  meanExecShortBps: number
}

export interface DiagnosticCase {
  barIdx: number
  tsUs: number
  timeStr: string
  value: number
  signal: number
  entryMid: number
  exitMid: number
  midBps: number
  execBps: number
  spreadBps: number
  sessionId?: string
  label?: string
  symbol?: string
}

export interface DiagnosticsPayload {
  grid?: string
  focusHorizonSec: number
  latencyMs: number
  direction: number
  warmupExcludeS?: number
  focusSummary: HorizonMetric | null
  benchmark?: BenchmarkSummaryPayload | null
  horizons: HorizonMetric[]
  latencyCurve: LatencyPoint[]
  maker?: MakerSimPayload
  executionAlpha?: ExecutionAlphaPayload
  portfolio?: PortfolioSimPayload
  regimes?: RegimeBreakdownRow[]
  quantiles: QuantileBin[]
  distribution: {
    finiteCount: number
    finitePct: number
    mean: number
    std: number
    p05: number
    p50: number
    p95: number
    autocorr1: number
    halfLifeSec: number
    histogram: { counts: number[]; edges: number[] }
  }
  cases: {
    bestHits: DiagnosticCase[]
    worstMisses: DiagnosticCase[]
    extremes: DiagnosticCase[]
  }
}

export interface FactorMeta {
  id: string
  name: string
  grid: AlphaGrid
  render: 'marker' | 'subchart'
  threshold: number
  signalMode: 'upper' | 'symmetric'
  direction: number
  provenance: string
  code: string
  compileMs: number
  causality: CausalityReport
  triggerCount: number
  diagnostics: DiagnosticsPayload
}

export interface FactorComparePayload {
  error?: string
  focusHorizonSec: number
  latencyMs: number
  samples: number
  pearsonCorr: number
  spearmanCorr: number
  comboRankIc: number
  factorA: {
    id: string
    name: string
    grid: string
    rankIc: number
    orthRankIc: number
    summary: HorizonMetric | null
    maker?: MakerSimPayload
  }
  factorB: {
    id: string
    name: string
    grid: string
    rankIc: number
    orthRankIc: number
    summary: HorizonMetric | null
    maker?: MakerSimPayload
  }
}

export interface BatchAlphaPayload {
  name: string
  source?: string
  grid: string
  focusHorizonSec: number
  latencyMs: number
  sessionCount: number
  uniqueDates?: string[]
  scope?: string
  scopeWarning?: string
  allCausalityPassed: boolean
  aggregate: {
    meanRankIc: number
    stdRankIc: number
    icir: number
    tStat: number
    meanMidBps: number
    meanTakerExecBps: number
    meanMakerNetBps: number
    weightedTakerAfterFeeBps?: number
    weightedMakerAfterFeeBps?: number
    totalNonOverlapSignals?: number
    totalMakerFills?: number
    totalMakerFilledWeight?: number
    sessionSharpeTaker?: number
    sessionSharpeMaker?: number
    maxDrawdownTakerBps?: number
    maxDrawdownMakerBps?: number
    winSessionRatePct?: number
    cumTakerCurve: number[]
    cumMakerCurve: number[]
  }
  crossSectional?: {
    available: boolean
    groupCount: number
    symbolCount: number
    timestampCount: number
    meanCsRankIc: number
    stdCsRankIc: number
    csIcir: number
    csTStat: number
    note: string
  }
  isOosSplit?: {
    available: boolean
    splitRule?: string
    icRetentionPct?: number
    is?: {
      sessionCount: number
      meanRankIc: number
      icir: number
      weightedTakerAfterFeeBps: number
      weightedMakerAfterFeeBps: number
    }
    oos?: {
      sessionCount: number
      meanRankIc: number
      icir: number
      weightedTakerAfterFeeBps: number
      weightedMakerAfterFeeBps: number
    }
  }
  sessions: {
    sessionId: string
    label: string
    symbol: string
    exchange: string
    datasetDate?: string
    causalityPassed: boolean
    rankIc: number
    meanMidBps: number
    takerExecBps: number
    takerAfterFeeBps?: number
    makerNetBps: number
    makerAfterFeeBps?: number
    makerFillRatePct: number
    signalCount: number
    nonOverlapSignals?: number
    filledMakerCount?: number
    hitRate: number
  }[]
  globalCases: {
    worstMisses: DiagnosticCase[]
    bestHits: DiagnosticCase[]
  }
}

export interface ExecutionFill {
  tsUs: number
  timeStr: string
  side: number
  price: number
  qty: number
  label: string
  midRef: number
  slippageBps: number
}

export interface SessionSummary {
  sessionId: string
  label: string
  symbol: string
  exchange: string
  calendar?: MarketCalendarInfo
  loadMs: number
  fromCache?: boolean
  stats: SessionStats
  capabilities: DataCapabilities
  audit: DataAuditReport
  regimes: Record<string, string>
  overview: { prices: number[]; volumes: number[]; farCancels: number[]; stepSec: number }
  factors: FactorMeta[]
  activeFactorId: string | null
  fillsCount: number
  fills: ExecutionFill[]
}

export interface FrameMarker {
  idx: number
  x: number
  tsUs: number
  timeStr: string
  tick: number
  price: number
  qty: number
  kind: number
  side: number
  aggressor: number
  orderId: number
  left: number
  tag: string
}

export interface FrameColMeta {
  tStart: string
  tEnd: string
  events: number
  addQty?: number
  fillQty?: number
  cancelQty?: number
  firstIdx?: number
  stopIdx: number
}

export interface FramePayload {
  empty: boolean
  clock: ClockMode
  agg: AggMode
  calendar?: MarketCalendarInfo
  range: { start: number; end: number; domainMin: number; domainMax: number }
  eventRange: { first: number; stop: number; visible: number }
  priceBounds: {
    lowTick: number
    highTick: number
    low: number
    high: number
    limitUp?: number
    limitDown?: number
  }
  heatmap: { width: number; height: number; encoding: string; logCap: number; priceBinTicks?: number; data: string }
  columns: {
    starts: number[]
    ends: number[]
    endIdxs: number[]
    m4Open: number[]
    m4High: number[]
    m4Low: number[]
    m4Close: number[]
    mid: number[]
    vwap: number[]
    twap: number[]
    bestBid: number[]
    bestAsk: number[]
    cvd: number[]
    buyVol: number[]
    sellVol: number[]
    cancelVol: number[]
    ofi: number[]
    spread: number[]
    farCancelAsk: number[]
    farCancelBid: number[]
    meta: FrameColMeta[]
  }
  markers: FrameMarker[]
  alpha: {
    id: string
    name: string
    grid?: string
    render: 'marker' | 'subchart'
    threshold: number
    values: (number | null)[]
    signals: number[]
  } | null
  trust: {
    isLossless: boolean
    clock: ClockMode
    aggMode: string
    stepLabel: string
    timeStandard: string
    hasAggressor: boolean
    visibleEvents: number
    colCount: number
  }
}

export interface L3Brick {
  orderId: number
  qty: number
  rank: number
  enterTime: string
  isBig: boolean
  isAggregated: boolean
  orderCount?: number
}

export interface BookLevelRow {
  level: number
  tick: number
  price: number
  qty: number
  prevQty: number
  delta: number
  orderCount: number
  bricks: L3Brick[]
}

export interface BookL3Payload {
  eventIdx: number
  tsUs: number
  timeStr: string
  phase: number
  bids: BookLevelRow[]
  asks: BookLevelRow[]
  bidTotal: number
  askTotal: number
  spread: number | null
  mid: number | null
  farCancelAsk: number
  farCancelBid: number
  sealCancelBid?: number
  sealCancelAsk?: number
  alphaReadout: { name: string; grid?: string; value: number | null; signal: number } | null
}

export interface OrderTrajectoryPoint {
  tsUs: number
  eventIdx: number
  rank: number
  queueAhead: number
  remQty: number
  levelQty: number
}

export interface OrderLifecycleEvent {
  eventIdx: number
  tsUs: number
  timeStr: string
  kind: number
  kindLabel: string
  side: number
  price: number
  qty: number
  left: number
  levelQty: number
  rank: number | null
  aggressor: number
}

export interface OrderLifecyclePayload {
  orderId: number
  side: number
  price: number
  tick: number
  initQty: number
  filledQty: number
  canceledQty: number
  remainingQty: number
  startIdx: number
  endIdx: number
  startUs: number
  endUs: number
  events: OrderLifecycleEvent[]
  trajectory?: OrderTrajectoryPoint[]
}

export interface PriceStripBar {
  tsUs: number
  timeStr: string
  eventIdx: number
  orderId: number
  addQty: number
  fillQty: number
  cancelQty: number
  levelQty: number
  side: number
}

export interface PriceStripPayload {
  tick: number
  price: number
  startUs: number
  endUs: number
  isLossless: boolean
  totalEvents: number
  bars: PriceStripBar[]
}

export interface EventsPagePayload {
  total: number
  page: number
  pageSize: number
  rows: {
    idx: number
    tsUs: number
    timeStr: string
    orderId: number
    buyId: number
    sellId: number
    kind: number
    kindLabel: string
    side: number
    aggressor: number
    price: number
    qty: number
    left: number
    levelQty: number
    isFarCancel: boolean
  }[]
}

export interface AlphaTemplate {
  id: string
  name: string
  grid?: AlphaGrid
  render: 'marker' | 'subchart'
  threshold: number
  signalMode: 'upper' | 'symmetric'
  direction: number
  description: string
  code: string
}

export interface AlphaTemplatesPayload {
  templates: Record<string, AlphaTemplate>
  grids: AlphaGrid[]
  columns: string[]
  ops: string[]
}

export interface CatalogScanPayload {
  root: string
  files: { name: string; path: string; relPath: string; sizeBytes: number; kind: string; columns: string[]; symbols: string[] }[]
  pairs: { exchange: string; orderCsv: string; tradeCsv: string; symbols: string[]; label: string }[]
}

export interface LiveAlert {
  symbol: string
  name: string
  exchange: string
  calendar?: string
  currency?: string
  code: string
  title: string
  severity: 'warn' | 'danger'
  tsUs: number
  timeStr: string
  price: number
  qty: number
}

export interface LiveStockCard {
  symbol: string
  name: string
  exchange: string
  calendar?: string
  currency?: string
  priceDecimals?: number
  datasetDate?: string
  hasRecordedFiles: boolean
  timeStr: string
  tsUs: number
  open: number
  close: number
  change: number
  changePct: number
  limitPct: number
  bestBid: number
  bestAsk: number
  spread: number
  totalVol: number
  cvd: number
  events: number
  farAsk5s: number
  farBid5s: number
  sparkline: number[]
  alphaValue?: number | null
  alphaSignal?: number
  bids: { price: number; qty: number; orders: number }[]
  asks: { price: number; qty: number; orders: number }[]
}

export interface LiveMonitorPayload {
  running: boolean
  speed: number
  engine: string
  dataSource?: string
  attachedAlpha?: { name: string; threshold: number; signalMode: string; direction: number } | null
  stocks: LiveStockCard[]
  alerts: LiveAlert[]
  newAlerts?: LiveAlert[]
}
