import { Builder, BID, ASK, ADD, FILL, CANCEL, type Tape } from './tape.ts'
import { parseStamp, stamp } from './clock.ts'
export const HEADER = 'time,order_id,action,side,price,qty'
const actions = ['ADD', 'FILL', 'CANCEL']

// This is a deliberately narrow event schema. Never infer cancellations from snapshots.
export function importTape(text: string) {
  text = text.replace(/^\uFEFF/, '').trimEnd()
  const nl = text.indexOf('\n')
  if (nl < 0 || text.slice(0, nl).trim() !== HEADER) throw Error('首行应为 ' + HEADER)
  let count = 0
  for (let j = nl; j < text.length; j++) if (text.charCodeAt(j) === 10) count++
  const b = new Builder(count)
  let start = nl + 1
  while (start < text.length) {
    const pos = text.indexOf('\n', start)
    const end = pos < 0 ? text.length : pos
    try {
      const fields = text.slice(start, end).trim().split(',')
      const [time, id, action, side, price, qty] = fields
      if (fields.length !== 6 || !/^\d+$/.test(id) || !/^\d+$/.test(qty) || !/^\d+(\.\d{1,2})?$/.test(price))
        throw Error('需要六列，价格最多两位小数，编号和手数为正整数')
      if (side !== 'B' && side !== 'S') throw Error('side 只允许 B 或 S')
      b.append(
        parseStamp(time),
        +id,
        actions.indexOf(action),
        side === 'B' ? BID : ASK,
        Math.round(+price * 100),
        +qty,
      )
    } catch (e) {
      throw Error('第 ' + (b.n + 2) + ' 行 · ' + (e as Error).message)
    }
    start = end + 1
  }
  return b.finish()
}

export function record(t: Tape, i: number) {
  return [
    stamp(t.time[i], 6),
    t.id[i],
    actions[t.kind[i]],
    t.side[i] === BID ? 'B' : 'S',
    (t.tick[i] / 100).toFixed(2),
    t.qty[i],
  ].join(',')
}
export function sampleCsv() {
  return (
    HEADER +
    '\n' +
    [
      ['09:30:00', 1, ADD, 'B', '25.32', 300],
      ['09:30:00', 2, ADD, 'S', '25.33', 450],
      ['09:30:00.023', 1, FILL, 'B', '25.32', 100],
      ['09:30:00.080', 2, CANCEL, 'S', '25.33', 50],
      ['09:30:00.188', 1, CANCEL, 'B', '25.32', 200],
    ]
      .map(([time, id, k, ...args]) => [time, id, actions[+k], ...args].join(','))
      .join('\n') +
    '\n'
  )
}
