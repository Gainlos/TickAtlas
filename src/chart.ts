import { DAY, SECOND, HALF, clamp, stamp, type WindowRange } from './engine/clock.ts'
import { BID, ADD, FILL, twap, type Tape } from './engine/tape.ts'
import { frame, type Frame } from './engine/frame.ts'

export const $ = <T extends HTMLElement = HTMLElement>(id: string) => document.getElementById(id) as T
export const money = (p: number) => (p > 0 && isFinite(p) ? (p / 100).toFixed(2) : '—')
export const num = (n: number) => n.toLocaleString('en-US')
export const action = ['新增', '成交', '撤单']
export const glyphs = ['▲', '◆', '×']
export const tone = (side: number) => (side === BID ? 'bid' : 'ask')
export const direction = (side: number) => (side === BID ? '买' : '卖')
export const layers: Record<string, boolean> = { bid: true, ask: true, avg: true, dots: true }
const buy = '#ff627a',
  sell = '#26d4ae',
  yellow = '#f4c568'
const fonts = 'ui-monospace, "SFMono-Regular", Consolas, monospace'
const main = $<HTMLCanvasElement>('depth'),
  overlay = $<HTMLCanvasElement>('pointer'),
  mini = $<HTMLCanvasElement>('overview')
const tip = $('tip')
const hot = [
  [45, 190, 161],
  [250, 80, 108],
].map((rgb) =>
  Array.from(
    { length: 64 },
    (_, i) => 'rgba(' + rgb.join(',') + ',' + (0.075 + 0.83 * (i / 63) ** 1.2) + ')',
  ),
)
export let view: Frame
let W = 0,
  H = 0,
  R = 0,
  B = 0,
  top = 0,
  volumeY = 0,
  px = 0
const L = 5
export const fraction = (x: number) => clamp((x - L) / (R - L), 0, 1)
export const xAt = (time: number) =>
  L + ((time - view.range.start) / (view.range.end - view.range.start)) * (R - L)
export const plotWidth = () => R - L
export const timeAt = (x: number, range = view.range) =>
  clamp(Math.floor(range.start + fraction(x) * (range.end - range.start)), range.start, range.end - 1)
const yAt = (tick: number) => top + (view.high - tick) * px
const tickAt = (y: number) => Math.round(view.high - (y - top) / px)
const markers: { x: number; y: number; index: number; r: number }[] = []
const guide = '#233042'

function context(canvas: HTMLCanvasElement) {
  const { width, height } = canvas.getBoundingClientRect()
  const ratio = Math.min(window.devicePixelRatio || 1, 2.5)
  canvas.width = Math.round(width * ratio)
  canvas.height = Math.round(height * ratio)
  const c = canvas.getContext('2d')!
  c.scale(ratio, ratio)
  return c
}
function line(c: CanvasRenderingContext2D, x: number, y: number, toX: number, toY: number) {
  c.beginPath()
  c.moveTo(x, y)
  c.lineTo(toX, toY)
  c.stroke()
}
function text(
  c: CanvasRenderingContext2D,
  value: string,
  x: number,
  y: number,
  color = '#8999af',
  align: CanvasTextAlign = 'left',
) {
  c.textAlign = align
  c.fillStyle = color
  c.fillText(value, x, y)
}

export function drawOverview(t: Tape) {
  const c = context(mini)
  const w = mini.clientWidth,
    h = mini.clientHeight
  let min = Infinity,
    max = -Infinity
  for (const q of t.lastFill)
    if (q) {
      min = Math.min(min, q)
      max = Math.max(max, q)
    }
  const series = (s: number) => t.lastFill[s] || t.depth[s * 40] || t.depth[s * 40 + 20]
  if (!Number.isFinite(min)) {
    for (let i = 0; i < t.lastFill.length; i++) {
      const p = series(i)
      if (p) {
        min = Math.min(min, p)
        max = Math.max(max, p)
      }
    }
  }
  c.beginPath()
  for (let i = 0; i <= w; i++) {
    const p = series(Math.min(14399, Math.floor((i / w) * 14400)))
    const v = p && max > min ? (p - min) / (max - min) : 0.5
    c.lineTo(i, h - 5 - v * (h - 10))
  }
  c.lineWidth = 1.25
  c.strokeStyle = '#5c96ea'
  c.stroke()
  c.lineTo(w, h)
  c.lineTo(0, h)
  c.closePath()
  c.fillStyle = '#417aee30'
  c.fill()
  c.strokeStyle = '#8bb8ff55'
  c.setLineDash([2, 3])
  line(c, w / 2, 0, w / 2, h)
}

function axis(c: CanvasRenderingContext2D, range: WindowRange) {
  const span = range.end - range.start
  const units = [0.02, 0.05, 0.1, 0.2, 0.5, 1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200]
  const step = units.find((s) => span / SECOND / s < (R - L) / (span < SECOND * 3 ? 108 : 80)) ?? 7200
  const dec = step >= 1 ? 0 : step >= 0.1 ? 1 : 2
  c.strokeStyle = guide
  c.lineWidth = 0.75
  let last = -100
  for (let t = Math.ceil(range.start / (step * SECOND)) * step * SECOND; t <= range.end; t += step * SECOND) {
    const x = Math.round(xAt(t)) + 0.5
    const noon = t === HALF && range.start < HALF && range.end > HALF
    if (noon) {
      c.setLineDash([3, 4])
      c.strokeStyle = '#7588a2'
    }
    line(c, x, top, x, volumeY)
    if (noon) {
      c.setLineDash([])
      c.strokeStyle = guide
    }
    const s =
      noon && step >= 60 ? '11:30 / 13:00' : stamp(t, dec, t === range.end).slice(0, step >= 60 ? 5 : 13)
    const tw = c.measureText(s).width
    const lx = clamp(x - tw / 2, L, W - tw - 1)
    if (lx - last > 5) {
      text(c, s, lx, H - 7, noon ? '#aebfd7' : '#91a1b8')
      last = lx + tw
    }
  }
  const size = Math.max(1, Math.ceil(34 / px))
  const mag = 10 ** Math.floor(Math.log10(size))
  const dy = ([1, 2, 3, 5, 10].find((n) => n * mag >= size) ?? 10) * mag
  for (let p = Math.ceil(view.low / dy) * dy; p <= view.high; p += dy) {
    const y = Math.round(yAt(p)) + 0.5
    line(c, L, y, R, y)
    text(c, money(p), W - 4, y + 3, undefined, 'right')
  }
  line(c, L, B + 5, R, B + 5)
  line(c, L, volumeY + 0.5, R, volumeY + 0.5)
}

function heat(c: CanvasRenderingContext2D, t: Tape, focus: number) {
  const cols = view.slices
  let base = 0,
    count = 0
  for (const s of cols)
    for (const levels of [s.book.asks, s.book.bids])
      for (const [, q] of levels) {
        base += q
        count++
      }
  const norm = 1 / Math.max(1, (base / Math.max(1, count)) * 2.4)
  for (const s of cols) {
    const x = xAt(s.start),
      w = xAt(s.end) - x
    const h = view.maxVolume ? Math.pow(s.volume / view.maxVolume, 0.75) * (volumeY - B - 15) : 0
    if (h) {
      c.fillStyle = '#5986bf9c'
      c.fillRect(x, volumeY - h, Math.max(0.7, w * 0.79), h)
    }
    for (const dir of [0, 1]) {
      if (!(dir ? layers.bid : layers.ask)) continue
      for (const [p, q] of dir ? s.book.bids : s.book.asks) {
        c.fillStyle = hot[dir][Math.min(63, Math.floor(63 * Math.sqrt(q * norm)))]
        c.fillRect(x, yAt(p) - px / 2, w + 0.3, Math.max(1, px - (px > 8 ? 0.65 : 0)))
      }
    }
  }
  c.save()
  c.beginPath()
  c.rect(L, top - 2, R - L, B - top + 4)
  c.clip()
  for (const [key, color] of [
    ['bids', buy],
    ['asks', sell],
    ['avg', yellow],
  ] as const) {
    if (key === 'avg' ? !layers.avg : key === 'bids' ? !layers.bid : !layers.ask) continue
    c.beginPath()
    c.strokeStyle = color
    c.lineWidth = key === 'avg' ? 1.7 : 1.05
    let gap = true
    for (const s of cols) {
      const val = key === 'avg' ? s.avg : s.book[key][0]?.[0]
      if (!val) {
        gap = true
        continue
      }
      const y = yAt(val) + (key === 'avg' ? 0 : ((key === 'bids' ? -1 : 1) * px) / 2)
      if (gap) c.moveTo(xAt(s.start), y)
      else if (key !== 'avg') c.lineTo(xAt(s.start), y)
      c.lineTo(xAt(s.end), y)
      gap = false
    }
    c.stroke()
  }
  markers.length = 0
  if (layers.dots) {
    for (const i of view.events) {
      const wide = view.step !== 0 && (focus < 0 || t.root[i] !== t.root[focus])
      const bid = t.side[i] === BID
      if (!(bid ? layers.bid : layers.ask)) continue
      const x = xAt(t.time[i]),
        y = yAt(t.tick[i])
      const r = wide
        ? clamp(2.2 + (t.qty[i] - 10000) / 4700, 2.2, 5) * (W < 500 ? 0.67 : 1)
        : clamp(2 + Math.sqrt(t.qty[i]) * 0.15, 2, 7)
      const sign = bid ? 1 : -1
      c.fillStyle = wide ? '#96c2ff' : bid ? buy : sell
      c.lineWidth = 1
      c.strokeStyle = '#0b1424'
      c.beginPath()
      if (wide) c.arc(x, y, r, 0, Math.PI * 2)
      else if (t.kind[i] === ADD) {
        c.moveTo(x, y - sign * r)
        c.lineTo(x + r, y + sign * r * 0.8)
        c.lineTo(x - r, y + sign * r * 0.8)
      } else if (t.kind[i] === FILL) {
        c.moveTo(x, y - r)
        c.lineTo(x + r, y)
        c.lineTo(x, y + r)
        c.lineTo(x - r, y)
      } else {
        c.moveTo(x - r, y - r)
        c.lineTo(x + r, y + r)
        c.moveTo(x - r, y + r)
        c.lineTo(x + r, y - r)
        c.lineWidth = 3
        c.stroke()
        c.strokeStyle = bid ? '#ffbdc5' : '#afffed'
        c.lineWidth = 1.5
        c.stroke()
      }
      if (wide || t.kind[i] !== 2) {
        c.closePath()
        c.fill()
        c.stroke()
      }
      markers.push({ x, y, index: i, r })
    }
  }
  if (focus >= 0 && layers.dots) {
    // Link all visible events of the selected order without changing the book underneath it.
    const linked = markers.filter((m) => t.root[m.index] === t.root[focus])
    c.lineWidth = 1.6
    c.strokeStyle = '#fff2a8'
    const a = linked[0],
      b = linked.at(-1)
    if (a && b) {
      c.setLineDash([4, 3])
      line(c, a.x, a.y, b.x, b.y)
      c.setLineDash([])
      for (const m of linked) {
        c.beginPath()
        c.arc(m.x, m.y, m.r + 3, 0, Math.PI * 2)
        c.stroke()
      }
    }
  }
  c.restore()
}

let overlayCtx: CanvasRenderingContext2D
export function paint(t: Tape, range: WindowRange, focus: number) {
  const c = context(main)
  overlayCtx = context(overlay)
  W = main.clientWidth
  H = main.clientHeight
  R = W - (W < 500 ? 48 : 59)
  top = 12
  volumeY = H - 27
  B = volumeY - Math.max(46, H * 0.15)
  view = frame(t, range, focus)
  px = (B - top) / (view.high - view.low)
  const span = range.end - range.start
  c.font = (W < 500 ? '10' : '11') + 'px ' + fonts
  axis(c, range)
  heat(c, t, focus)
  text(c, '成交量', W - 4, B + 21, '#8e9fb6', 'right')
  const finalAvg = twap(t, range.end)
  $('avgLabel').textContent = money(finalAvg)
  $('avgLabel').title =
    finalAvg > view.high || finalAvg < view.low ? '窗口末的 TWAP 超出当前价格范围' : '窗口末的 TWAP'
  const ms = view.step / 1000
  $('granularity').textContent = ms ? (ms >= 1000 ? ms / 1000 + ' 秒' : ms + ' ms') + ' / 列' : '逐笔模式'
  $('dotToggle').querySelector('span')!.textContent = ms ? '大单' : '逐笔'
  $('dotToggle').title = ms ? '新增量 ≥ 10,000 手；极密集时每个时间列仅标首笔' : '▲ / ▼ 新增　◆ 成交　× 撤单'
  $('rangeLabel').textContent =
    stamp(range.start, span <= 10 * SECOND ? 3 : 0) +
    ' → ' +
    stamp(range.end, span <= 10 * SECOND ? 3 : 0, true)
  $('selection').style.left = (range.start / DAY) * 100 + '%'
  $('selection').style.width = (span / DAY) * 100 + '%'
  $('empty').hidden = view.slices.some((x) => x.book.bids.length || x.book.asks.length) || !!markers.length
  document.querySelectorAll<HTMLButtonElement>('[data-span]').forEach((b) => {
    const selected = Number(b.dataset.span) * SECOND === span
    b.classList.toggle('active', selected)
    b.setAttribute('aria-pressed', String(selected))
  })
  ;($('out') as HTMLButtonElement).disabled = span >= DAY
  ;($('in') as HTMLButtonElement).disabled = span <= SECOND / 5
}

export function markerAt(x: number, y: number) {
  let d = Infinity,
    result = -1
  for (const m of markers) {
    const dist = (m.x - x) ** 2 + (m.y - y) ** 2
    if (dist < d && dist < (m.r + 4) ** 2) {
      result = m.index
      d = dist
    }
  }
  return result
}
export function clearHover(selected: number | null) {
  overlayCtx.clearRect(0, 0, W, H)
  tip.hidden = true
  if (selected !== null && selected >= view.range.start && selected < view.range.end) {
    const x = xAt(selected)
    overlayCtx.strokeStyle = '#72a9ff'
    overlayCtx.lineWidth = 1.25
    line(overlayCtx, x, top, x, volumeY)
    overlayCtx.fillStyle = '#72a9ff'
    overlayCtx.fillRect(x - 3, top, 6, 6)
  }
}

export function hover(t: Tape, x: number, y: number, book: BookInfo) {
  clearHover(null)
  const marker = markerAt(x, y)
  const time = marker < 0 ? timeAt(x) : t.time[marker]
  const c = overlayCtx
  x = xAt(time)
  c.setLineDash([4, 3])
  c.strokeStyle = '#9bb5dfaa'
  c.lineWidth = 1
  line(c, x, top, x, volumeY)
  if (y < B && y >= top) line(c, L, y, R, y)
  c.setLineDash([])
  const i = marker
  const rows: string[][] = []
  if (marker >= 0) {
    rows.push(
      [direction(t.side[i]) + '盘 · ' + action[t.kind[i]], '#' + t.id[i]],
      ['价格 × 手数', money(t.tick[i]) + ' × ' + num(t.qty[i])],
      ['剩余', num(t.left[i]) + ' 手'],
    )
  } else {
    const price = tickAt(y)
    const level = book.bids.concat(book.asks).find((l) => l[0] === price)
    if (level) rows.push([money(price) + ' 挂单', num(level[1]) + ' 手'])
    rows.push(
      ['卖一', money(book.asks[0]?.[0])],
      ['买一', money(book.bids[0]?.[0])],
      ['TWAP', money(twap(t, time))],
    )
  }
  tip.innerHTML =
    '<strong>' +
    stamp(time, marker >= 0 ? 6 : 3) +
    '</strong>' +
    rows.map((r) => '<div>' + r[0] + '<b>' + r[1] + '</b></div>').join('') +
    '<em>' +
    (marker < 0 ? '单击定位 · 双击放大' : '单击查看委托轨迹') +
    '</em>'
  tip.hidden = false
  tip.style.left =
    clamp(x + tip.offsetWidth + 23 < W ? x + 15 : x - 15 - tip.offsetWidth, 0, W - tip.offsetWidth) + 'px'
  tip.style.top = clamp(y - tip.offsetHeight / 2, 1, H - tip.offsetHeight - 1) + 'px'
}
type BookInfo = Frame['slices'][number]['book']
