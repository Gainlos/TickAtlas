import { DAY, SECOND } from './clock.ts'

export const ADD = 0,
  FILL = 1,
  CANCEL = 2
export const BID = 1,
  ASK = -1
export const DEPTH = 10,
  BIG = 10000,
  MAX_ROWS = 2_000_000
const STRIDE = 256
export type Side = 1 | -1
export type Level = [number, number] // price in ticks, size in lots
export interface Book {
  bids: Level[]
  asks: Level[]
}

function arrays(n: number) {
  return {
    time: new Float64Array(n),
    id: new Uint32Array(n),
    side: new Int8Array(n),
    kind: new Uint8Array(n),
    tick: new Int32Array(n),
    qty: new Uint32Array(n),
    left: new Uint32Array(n),
    level: new Uint32Array(n),
    next: new Int32Array(n).fill(-1),
    root: new Uint32Array(n),
    mid: new Float64Array(n),
    traded: new Float64Array(n + 1),
    area: new Float64Array(n),
    covered: new Float64Array(n),
  }
}
type Columns = ReturnType<typeof arrays>

export type Tape = Columns & {
  n: number
  checkpoints: Int32Array[]
  big: Uint32Array
  depth: Int32Array
  lastFill: Int32Array
  stats: { open: number; close: number; high: number; low: number; total: number; fills: number }
}

export function lower(a: ArrayLike<number>, key: number, end = a.length) {
  let l = 0,
    r = end
  while (l < r) {
    const m = (l + r) >>> 1
    if (a[m] < key) l = m + 1
    else r = m
  }
  return l
}

export const before = (tape: Tape, exclusiveTime: number) => lower(tape.time, exclusiveTime, tape.n) - 1
export const after = (tape: Tape, time: number) => lower(tape.time, Math.floor(time) + 1, tape.n)
export function twap(tape: Tape, t: number) {
  const i = before(tape, t)
  if (i < 0) return NaN
  const elapsed = tape.mid[i] ? t - tape.time[i] : 0
  return (tape.area[i] + tape.mid[i] * elapsed) / (tape.covered[i] + elapsed)
}

class Ladder {
  levels = new Map<number, number>()
  prices: number[] = []
  sign: Side
  constructor(sign: Side) {
    this.sign = sign
  }
  set(p: number, q: number) {
    if (!q) {
      if (this.levels.delete(p)) this.prices.splice(this.prices.indexOf(p), 1)
      return
    }
    if (!this.levels.has(p)) {
      let i = 0
      while (i < this.prices.length && this.sign * (this.prices[i] - p) > 0) i++
      this.prices.splice(i, 0, p)
    }
    this.levels.set(p, q)
  }
  top(): Level[] {
    return this.prices.slice(0, DEPTH).map((p) => [p, this.levels.get(p)!])
  }
}

export class Builder {
  a: Columns
  n = 0
  private checks: Int32Array[] = []
  private big: number[] = []
  private orders = new Map<number, number>()
  private bids = new Ladder(BID)
  private asks = new Ladder(ASK)
  private seconds = 0
  private depth = new Int32Array((DAY / SECOND) * 4 * DEPTH)
  private lastFill = new Int32Array(DAY / SECOND)
  private stats = { open: 0, close: 0, low: 0, high: 0, total: 0, fills: 0 }
  constructor(capacity: number) {
    if (capacity < 1 || capacity > MAX_ROWS) throw Error('事件数需在 1 到 2,000,000 之间')
    this.a = arrays(capacity)
  }

  private flush(stop: number) {
    while (this.seconds < stop) {
      this.lastFill[this.seconds] = this.stats.close
      let offset = this.seconds++ * DEPTH * 4
      for (const ladder of [this.bids, this.asks]) {
        for (let j = 0; j < DEPTH; j++) {
          const price = ladder.prices[j]
          if (price) {
            this.depth[offset] = price
            this.depth[offset + 1] = ladder.levels.get(price)!
          }
          offset += 2
        }
      }
    }
  }

  // Each checkpoint is the full price ladder immediately BEFORE event k*STRIDE.
  private checkpoint() {
    const snapshot: number[] = []
    for (const book of [this.bids, this.asks]) {
      for (const [p, q] of book.levels) snapshot.push(p * book.sign, q)
    }
    this.checks.push(Int32Array.from(snapshot))
  }

  append(time: number, id: number, kind: number, side: Side, p: number, qty: number) {
    const i = this.n,
      a = this.a
    if (i >= a.id.length) throw Error('事件数超过预分配容量')
    if (!Number.isSafeInteger(time) || time < 0 || time >= DAY || (i && time < a.time[i - 1]))
      throw Error('事件时间无效或乱序')
    if (!Number.isInteger(id) || id <= 0 || id > 4294967295) throw Error('委托编号需为正 32 位整数')
    if (!Number.isInteger(p) || p <= 0 || p > 1000000 || !Number.isInteger(qty) || qty <= 0 || qty > 1e9)
      throw Error('价格或手数无效')
    if ((side !== BID && side !== ASK) || ![ADD, FILL, CANCEL].includes(kind))
      throw Error('方向或事件类型无效')
    const book = side === BID ? this.bids : this.asks
    const prev = this.orders.get(id)
    const current = book.levels.get(p) ?? 0
    if (kind === ADD) {
      if (prev !== undefined) throw Error('委托编号重复')
      if (current + qty > 2147483647) throw Error('档位手数过大')
      if (!current && book.prices.length >= 256) throw Error('单侧同时最多支持 256 个有效价位')
    } else {
      if (prev === undefined || !a.left[prev]) throw Error('委托不存在或已结束')
      if (side !== a.side[prev] || p !== a.tick[prev]) throw Error('方向或价格与原委托不一致')
      if (qty > a.left[prev]) throw Error('操作手数超过委托剩余量')
    }
    const s = Math.floor(time / SECOND)
    this.flush(s)
    if (i % STRIDE === 0) this.checkpoint()
    a.time[i] = time
    a.id[i] = id
    a.side[i] = side
    a.kind[i] = kind
    a.tick[i] = p
    a.qty[i] = qty
    a.root[i] = prev === undefined ? i : a.root[prev]
    if (prev !== undefined) a.next[prev] = i
    a.left[i] = prev === undefined ? qty : a.left[prev] - qty
    this.orders.set(id, i)
    a.level[i] = current + (kind === ADD ? qty : -qty)
    book.set(p, a.level[i])
    if (kind === ADD && qty >= BIG) this.big.push(i)
    if (kind === FILL) {
      const st = this.stats
      st.open ||= p
      st.close = p
      st.total += qty
      st.fills++
      st.low = Math.min(st.low || p, p)
      st.high = Math.max(st.high, p)
    }
    a.traded[i + 1] = this.stats.total
    const bid = this.bids.prices[0],
      ask = this.asks.prices[0]
    a.mid[i] = bid && ask ? (bid + ask) / 2 : 0
    if (i > 0) {
      const dt = a.mid[i - 1] ? time - a.time[i - 1] : 0
      a.area[i] = a.area[i - 1] + dt * a.mid[i - 1]
      a.covered[i] = a.covered[i - 1] + dt
    }
    this.n++
  }

  finish(): Tape {
    if (!this.n) throw Error('文件不包含事件')
    this.flush(DAY / SECOND)
    return {
      ...this.a,
      n: this.n,
      checkpoints: this.checks,
      big: Uint32Array.from(this.big),
      depth: this.depth,
      lastFill: this.lastFill,
      stats: this.stats,
    }
  }
}

export function bookAt(t: Tape, i: number): Book {
  if (i < 0) return { bids: [], asks: [] }
  if (i >= t.n) throw RangeError('事件越界')
  const k = Math.floor(i / STRIDE),
    snap = t.checkpoints[k]
  const bids = new Ladder(BID),
    asks = new Ladder(ASK)
  for (let j = 0; j < snap.length; j += 2) {
    const p = snap[j]
    ;(p > 0 ? bids : asks).set(Math.abs(p), snap[j + 1])
  }
  for (let j = k * STRIDE; j <= i; j++) {
    const book = t.side[j] === BID ? bids : asks
    book.set(t.tick[j], t.level[j])
  }
  return { bids: bids.top(), asks: asks.top() }
}

export function secondBook(t: Tape, sec: number): Book {
  const bids: Level[] = [],
    asks: Level[] = []
  let k = sec * 4 * DEPTH
  for (const target of [bids, asks]) {
    for (let j = 0; j < DEPTH; j++, k += 2) if (t.depth[k]) target.push([t.depth[k], t.depth[k + 1]])
  }
  return { bids, asks }
}
export function lifecycle(t: Tape, index: number) {
  const chain: number[] = []
  for (let i = t.root[index]; i >= 0; i = t.next[i]) chain.push(i)
  return chain
}
