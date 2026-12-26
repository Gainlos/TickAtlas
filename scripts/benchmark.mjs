import { performance } from 'node:perf_hooks'
import { simulate } from '../src/engine/demo.ts'
import { frame } from '../src/engine/frame.ts'
import { bookAt } from '../src/engine/tape.ts'
import { DAY, SECOND, viewport } from '../src/engine/clock.ts'

const start = performance.now()
const tape = simulate()
const duration = performance.now() - start
const bytes = [...Object.values(tape), ...tape.checkpoints]
  .filter(ArrayBuffer.isView)
  .reduce((sum, v) => sum + v.byteLength, 0)
console.log(process.version, process.platform, process.arch)
console.log(
  tape.n.toLocaleString('en-US'),
  'events;',
  duration.toFixed(1),
  'ms generated + indexed;',
  (bytes / 2 ** 20).toFixed(2),
  'MiB typed buffers',
)
function bench(name, fn, iterations) {
  for (let i = 0; i < 10; i++) fn(i)
  const ms = []
  for (let i = 0; i < iterations; i++) {
    const start = performance.now()
    fn(i)
    ms.push(performance.now() - start)
  }
  ms.sort((x, y) => x - y)
  console.log(
    name,
    'p50',
    ms[Math.floor(iterations * 0.5)].toFixed(3),
    'ms',
    'p95',
    ms[Math.floor(iterations * 0.95)].toFixed(3),
    'ms',
  )
}
bench('Exact book', (i) => bookAt(tape, (i * 73487) % tape.n), 2000)
for (const span of [14400, 900, 60, 1, 0.2]) {
  const size = SECOND * span
  bench(span + ' s frame', (i) => frame(tape, viewport((i * 243971891) % (DAY - size + 1), size)), 100)
}
