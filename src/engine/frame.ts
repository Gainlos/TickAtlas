import { SECOND, type WindowRange } from './clock.ts'
import { after, before, bookAt, secondBook, lower, twap, type Book, type Tape } from './tape.ts'

export const BUDGET = 960
const steps = [
  0.0005, 0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1, 2, 5, 10, 15, 30, 60, 120, 300, 600,
].map((s) => s * SECOND)
export type Slice = { start: number; end: number; book: Book; avg: number; volume: number }
export type Frame = {
  range: WindowRange
  first: number
  stop: number
  step: number
  slices: Slice[]
  events: number[]
  low: number
  high: number
  maxVolume: number
}

// Every interval is [start, end). Coarse bins show the closing book, not a sum of queues.
// A raw bin spans the lifetime between two successive event timestamps.
export function frame(t: Tape, range: WindowRange, focus = -1): Frame {
  const { start, end } = range
  const first = before(t, start) + 1,
    stop = before(t, end) + 1,
    span = end - start
  const raw = stop - first < BUDGET && span <= 12 * SECOND
  const step = raw ? 0 : steps.find((x) => span / x <= BUDGET)!
  let low = Infinity,
    high = -Infinity,
    maxVolume = 0
  const events: number[] = [],
    slices: Slice[] = []
  function push(l: number, r: number, from: number, until: number) {
    if (l >= r) return
    const book = r % SECOND === 0 ? secondBook(t, r / SECOND - 1) : bookAt(t, until - 1)
    for (const levels of [book.bids, book.asks])
      for (const [p] of levels) {
        low = Math.min(low, p)
        high = Math.max(high, p)
      }
    const volume = t.traded[until] - t.traded[from]
    maxVolume = Math.max(maxVolume, volume)
    slices.push({ start: l, end: r, book, avg: twap(t, r), volume })
  }
  if (raw) {
    let l = start,
      i = first
    if (i < stop && t.time[i] > start) {
      push(l, t.time[i], i, i)
      l = t.time[i]
    }
    while (l < end) {
      const j = Math.min(after(t, l), stop)
      const r = j < stop ? t.time[j] : end
      push(l, r, i, j)
      l = r
      i = j
    }
    for (let j = first; j < stop; j++) events.push(j)
  } else {
    let l = start,
      i = first
    while (l < end) {
      const r = Math.min(end, (Math.floor(l / step) + 1) * step)
      const j = before(t, r) + 1
      push(l, r, i, j)
      l = r
      i = j
    }
    // Preserve rare large adds. Bound pathological imports to one marker per time bin.
    const to = lower(t.big, stop),
      from = lower(t.big, first)
    for (let k = from; k < to; ) {
      const i = t.big[k]
      events.push(i)
      if (to - from <= BUDGET) k++
      else k = lower(t.big, before(t, (Math.floor(t.time[i] / step) + 1) * step) + 1)
    }
    // The selected order can span minutes or hours. Keep its actions visible even
    // when the ordinary layer is restricted to large adds. Bound long chains by bin.
    if (focus >= 0) {
      const selected = new Set(events)
      let lastBin = -1,
        lastIndex = -1
      for (let j = t.root[focus]; j >= 0 && j < stop; j = t.next[j]) {
        if (j < first) continue
        const bin = Math.floor(t.time[j] / step)
        if (bin !== lastBin || j === focus) selected.add(j)
        lastBin = bin
        lastIndex = j
      }
      if (lastIndex >= 0) selected.add(lastIndex)
      events.length = 0
      events.push(...selected)
      events.sort((a, b) => a - b)
    }
  }
  for (const i of events) {
    low = Math.min(low, t.tick[i])
    high = Math.max(high, t.tick[i])
  }
  if (!Number.isFinite(low)) {
    low = 0
    high = 1
  }
  const margin = Math.max(1, Math.ceil((high - low) * 0.065))
  return { range, first, stop, step, slices, events, low: low - margin, high: high + margin, maxVolume }
}

export type Filter = 'all' | 'big' | 'add' | 'fill' | 'cancel'
export function matching(t: Tape, filter: Filter) {
  if (filter === 'all') return null
  if (filter === 'big') return t.big
  const kind = { add: 0, fill: 1, cancel: 2 }[filter]
  const matched = new Uint32Array(t.n)
  let count = 0
  for (let i = 0; i < t.n; i++) if (t.kind[i] === kind) matched[count++] = i
  return matched.subarray(0, count)
}
