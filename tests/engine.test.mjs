import { test } from 'node:test'
import assert from 'node:assert/strict'
import {
  BID,
  ASK,
  ADD,
  FILL,
  CANCEL,
  Builder,
  bookAt,
  secondBook,
  before,
  after,
  twap,
  lifecycle,
} from '../src/engine/tape.ts'
import { parseStamp as us, DAY, HALF, MINIMUM, SECOND, stamp, viewport, zoomAt } from '../src/engine/clock.ts'
import { BUDGET, frame, matching } from '../src/engine/frame.ts'
import { sampleCsv, importTape, HEADER, record } from '../src/engine/csv.ts'
import { simulate } from '../src/engine/demo.ts'

test('integer session axis excludes lunch, round-trips the final microsecond', () => {
  for (const val of ['09:30:00.000000', '11:29:59.999999', '13:00:00.000000', '14:59:59.999999'])
    assert.equal(stamp(us(val), 6), val)
  assert.equal(us('13:00:00') - us('11:29:59.999999'), 1)
  assert.equal(stamp(HALF, 3, true), '11:30:00.000')
  assert.equal(stamp(DAY), '15:00:00')
  for (const invalid of ['09:29:00', '11:30:00', '12:00:00', '15:00:00', '11:60:00', '14:10:00.0000001'])
    assert.throws(() => us(invalid))
})

test('zoom anchors to cursor; clipping keeps the requested duration at edges', () => {
  const r = viewport(0, DAY)
  const next = zoomAt(r, DAY / 4, SECOND)
  assert.equal(next.start + SECOND / 4, DAY / 4)
  assert.deepEqual(viewport(DAY, 1), { start: DAY - MINIMUM, end: DAY })
  assert.deepEqual(viewport(-500, DAY * 2), r)
})

test('event identity is row order even with matching timestamps', () => {
  const t = importTape(sampleCsv())
  assert.equal(before(t, 0), -1)
  assert.equal(after(t, 0), 2)
  assert.deepEqual(bookAt(t, 0), { bids: [[2532, 300]], asks: [] })
  assert.deepEqual(bookAt(t, 1), { bids: [[2532, 300]], asks: [[2533, 450]] })
  assert.deepEqual(lifecycle(t, 2), [0, 2, 4])
  assert.deepEqual(bookAt(t, 4), { bids: [], asks: [[2533, 400]] })
  assert.deepEqual([t.qty[0], t.left[2], t.left[4]], [300, 200, 0])
  assert.deepEqual(t.stats, { open: 2532, low: 2532, high: 2532, close: 2532, total: 100, fills: 1 })
  assert.deepEqual([...matching(t, 'fill')], [2])
  assert.deepEqual([...matching(t, 'cancel')], [3, 4])
})

test('CSV round trip and actionable errors on bad streams', () => {
  const t = importTape('\uFEFF' + sampleCsv().replaceAll('\n', '\r\n'))
  assert.equal(
    HEADER + '\n' + Array.from({ length: t.n }, (_, i) => record(t, i)).join('\n'),
    sampleCsv()
      .trim()
      .replaceAll('09:30:00,', '09:30:00.000000,')
      .replace(/(\.\d{3}),/g, '$1000,'),
  )
  const line = '09:30:01,7,ADD,B,4.00,20'
  for (const invalid of [
    line,
    '09:30:00,8,ADD,B,4,4',
    '09:30:02,7,FILL,B,4,21',
    '09:30:02,7,FILL,S,4,1',
    '09:30:02,7,FILL,B,4.01,1',
    '09:30:02,9,CANCEL,B,4,1',
    '09:30:02,9,ADD,B,1.321,3',
    '09:30:02,9,ADD,BUY,4,3',
    '09:30:02,9,ADD,S,4,0',
  ])
    assert.throws(() => importTape([HEADER, line, invalid].join('\n')), /第 3 行/)
  assert.throws(() => importTape('garbage'))
})

test('TWAP integrates quote duration only while both sides exist', () => {
  const b = new Builder(5)
  b.append(0, 1, ADD, BID, 100, 5)
  b.append(10, 2, ADD, ASK, 104, 5)
  b.append(20, 3, ADD, BID, 102, 5)
  b.append(50, 2, CANCEL, ASK, 104, 5)
  b.append(80, 4, ADD, ASK, 106, 5)
  const t = b.finish()
  assert.ok(Number.isNaN(twap(t, 10)))
  assert.equal(twap(t, 50), 102.75)
  assert.equal(twap(t, 80), 102.75)
  assert.equal(twap(t, 100), (10 * 102 + 30 * 103 + 20 * 104) / 60)
})

test('window edges never leak future updates; closing snapshot and traded size are distinct', () => {
  const b = new Builder(6)
  b.append(0, 1, ADD, BID, 100, 10000)
  b.append(0, 2, ADD, ASK, 101, 800)
  b.append(SECOND - 1, 1, FILL, BID, 100, 25)
  b.append(SECOND, 1, FILL, BID, 100, 65)
  b.append(SECOND, 3, ADD, BID, 100, 3)
  b.append(SECOND + 4, 2, CANCEL, ASK, 101, 800)
  const t = b.finish()
  assert.deepEqual(secondBook(t, 0), bookAt(t, 2))
  assert.deepEqual(secondBook(t, 1), bookAt(t, 5))
  const f = frame(t, { start: 0, end: SECOND })
  assert.equal(
    f.slices.reduce((s, r) => s + r.volume, 0),
    25,
  )
  assert.deepEqual(f.events, [0, 1, 2])
  assert.deepEqual(frame(t, { start: SECOND, end: SECOND * 2 }).slices[0].book.bids, [[100, 9913]])
  assert.deepEqual([...matching(t, 'big')], [0])
})

test('full depth checkpoint restores levels that were outside top ten', () => {
  const b = new Builder(258)
  for (let i = 0; i < 256; i++) b.append(i, i + 1, ADD, BID, 100 + i, 2)
  b.append(300, 256, CANCEL, BID, 355, 2)
  b.append(301, 255, CANCEL, BID, 354, 2)
  const t = b.finish()
  assert.deepEqual(bookAt(t, 257).bids.at(-1), [344, 2])
})

test('checkpoint replay and each cached second match a direct independent replay', () => {
  const t = simulate(741, 120)
  const orders = new Map(),
    bids = new Map(),
    asks = new Map()
  const expected = () => ({
    bids: [...bids].sort((a, b) => b[0] - a[0]).slice(0, 10),
    asks: [...asks].sort((a, b) => a[0] - b[0]).slice(0, 10),
  })
  for (let i = 0; i < t.n; i++) {
    const id = t.id[i],
      p = t.tick[i],
      side = t.side[i]
    const q = (t.kind[i] === ADD ? 1 : -1) * t.qty[i]
    orders.set(id, (orders.get(id) ?? 0) + q)
    const levels = side === BID ? bids : asks
    const total = (levels.get(p) ?? 0) + q
    if (total) levels.set(p, total)
    else levels.delete(p)
    assert.equal(t.left[i], orders.get(id))
    assert.equal(t.level[i], total)
    if (i % 71 === 0 || i % 256 === 0) assert.deepEqual(bookAt(t, i), expected())
    const sec = Math.floor(t.time[i] / SECOND)
    if (i === t.n - 1 || t.time[i + 1] >= (sec + 1) * SECOND) assert.deepEqual(secondBook(t, sec), expected())
  }
})

test('1M+ event day keeps depth reads bounded and volume invariant across scales', () => {
  const t = simulate()
  assert.equal(t.n, 1094400)
  assert.ok(t.big.length > 0)
  const full = frame(t, viewport(0, DAY))
  assert.equal(
    full.slices.reduce((s, r) => s + r.volume, 0),
    t.stats.total,
  )
  for (const span of [DAY, 3600e6, 900e6, 300e6, 60e6, 10e6, 1e6, MINIMUM]) {
    const r = viewport(HALF - 1234567, span)
    const f = frame(t, r)
    assert.ok(f.slices.length <= BUDGET + 1)
    assert.equal(
      f.slices.reduce((s, c) => s + c.volume, 0),
      t.traded[f.stop] - t.traded[f.first],
    )
    for (let j = 0; j < f.slices.length; j += 17) {
      const s = f.slices[j]
      assert.deepEqual(s.book, bookAt(t, before(t, s.end)))
    }
    if (span === MINIMUM) assert.equal(f.events.length, f.stop - f.first)
  }
})

test('a burst of co-timestamped large orders samples only markers, never raw order history', () => {
  const b = new Builder(3000)
  for (let i = 0; i < 3000; i++) b.append(500, i + 1, ADD, BID, 1234, 10000)
  const t = b.finish()
  const f = frame(t, viewport(0, MINIMUM))
  assert.equal(f.events.length, 1)
  assert.equal(f.stop, 3000)
  assert.deepEqual(f.slices[0].book.bids, [])
  assert.equal(f.slices[1].book.bids[0][1], 30000000)
})

test('a selected small order remains visible across a long trading window', () => {
  const t = importTape(
    [
      HEADER,
      '09:30:00,12,ADD,B,4.00,100',
      '10:30:00,12,CANCEL,B,4.00,30',
      '13:30:00,12,FILL,B,4.00,70',
      '13:30:05,13,ADD,S,4.01,40',
    ].join('\n'),
  )
  const day = viewport(0, DAY)
  assert.deepEqual(frame(t, day).events, [])
  assert.deepEqual(frame(t, day, 1).events, [0, 1, 2])
  assert.deepEqual(frame(t, { start: HALF, end: DAY }, 2).events, [2])
})

test('the walkthrough order reconciles down to the final lot', () => {
  const t = simulate(741, 1100)
  const ids = lifecycle(t, t.id.indexOf(46293))
  assert.deepEqual(
    ids.map((i) => record(t, i)),
    [
      '09:48:03.175016,46293,ADD,S,25.32,11579',
      '09:48:03.428760,46293,CANCEL,S,25.32,3264',
      '09:48:04.492543,46293,FILL,S,25.32,8315',
    ],
  )
  assert.deepEqual(
    ids.map((i) => t.left[i]),
    [11579, 8315, 0],
  )
})
