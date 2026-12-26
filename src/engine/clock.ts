// Integer microseconds since the start of the session. The 90-minute break has no width.
export const SECOND = 1_000_000
export const MINIMUM = SECOND / 5
export const HALF = 7200 * SECOND
export const DAY = 2 * HALF
export type WindowRange = { start: number; end: number }

export function stamp(t: number, decimals = 0, closing = false) {
  const offset = t < HALF || (t === HALF && closing) ? 34200 : 39600
  const s = Math.floor(t / SECOND) + offset
  const pad = (n: number) => String(n).padStart(2, '0')
  const hms = [Math.floor(s / 3600), Math.floor(s / 60) % 60, s % 60].map(pad).join(':')
  return decimals
    ? hms +
        '.' +
        String(Math.floor(t % SECOND))
          .padStart(6, '0')
          .slice(0, decimals)
    : hms
}

export function parseStamp(value: string) {
  const m = /^(\d\d):([0-5]\d):([0-5]\d)(?:\.(\d{1,6}))?$/.exec(value)
  if (!m) throw Error('时间应为 HH:MM:SS 或带 1 至 6 位小数')
  const clock = (+m[1] * 3600 + +m[2] * 60 + +m[3]) * SECOND + +(m[4] ?? '').padEnd(6, '0')
  if (clock >= 34200 * SECOND && clock < 41400 * SECOND) return clock - 34200 * SECOND
  if (clock >= 46800 * SECOND && clock < 54000 * SECOND) return clock - 39600 * SECOND
  throw Error('时间超出交易时段 09:30–11:30、13:00–15:00（左闭右开）')
}

export const clamp = (v: number, lo: number, hi: number) => Math.min(hi, Math.max(lo, v))

export function viewport(start: number, size: number): WindowRange {
  size = clamp(Math.round(size), MINIMUM, DAY)
  start = clamp(Math.round(start), 0, DAY - size)
  return { start, end: start + size }
}

export function zoomAt(r: WindowRange, focus: number, size: number) {
  const fraction = clamp((focus - r.start) / (r.end - r.start), 0, 1)
  return viewport(focus - fraction * clamp(size, MINIMUM, DAY), size)
}
