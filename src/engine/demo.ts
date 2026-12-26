import { ADD, ASK, BID, Builder, CANCEL, FILL, type Side } from './tape.ts'
import { DAY, SECOND } from './clock.ts'

function generator(seed: number) {
  let state = seed | 0
  return () => {
    state ^= state << 13
    state ^= state >>> 17
    state ^= state << 5
    return (state >>> 0) / 4294967296
  }
}

// 64 updates/s plus bursts during the first and last 15 minutes of each half.
// Each FILL reduces one resting order. It does not imply a separate aggressor record.
export function simulate(seed = 741, seconds = DAY / SECOND) {
  const rng = generator(seed)
  const rate = (sec: number) => (sec % 7200 < 900 || sec % 7200 >= 6300 ? 112 : 64)
  let total = 0
  for (let sec = 0; sec < seconds; sec++) total += rate(sec)
  const tape = new Builder(total)
  let id = 0,
    best = [2536, 8671, 4130][seed % 3]
  const rows = new Map<number, number[]>()
  let clock = 0,
    slot = 0,
    seq = 0,
    step = 0
  function at() {
    return clock + Math.floor((slot++ + 0.84 * rng()) * step)
  }
  function add(p: number, side: Side, initial = false) {
    const size =
      !initial && rng() < 0.00026 ? 10000 + Math.floor(rng() * 9000) : 2 + Math.floor(1000 * rng() ** 3)
    const list = rows.get(p) ?? []
    list.push(tape.n)
    rows.set(p, list)
    tape.append(initial ? 0 : at(), ++id, ADD, side, p, size)
  }
  function reduce(p: number, trade: boolean, whole = false) {
    const list = rows.get(p)!
    const idx = trade ? 0 : Math.floor(rng() * list.length)
    const last = list[idx],
      left = tape.a.left[last]
    const amount = whole || left === 1 || rng() < 0.68 ? left : 1 + Math.floor(rng() * (left - 1))
    if (left === amount) list.splice(idx, 1)
    else list[idx] = tape.n
    tape.append(at(), tape.a.id[last], trade ? FILL : CANCEL, tape.a.side[last] as Side, p, amount)
  }
  for (let sec = 0; sec < seconds; sec++) {
    const count = rate(sec)
    seq += count
    clock = sec * SECOND
    slot = 0
    step = SECOND / count
    if (sec === 0) {
      for (let n = 0; n < 10; n++) {
        add(best - n, BID, true)
        add(best + 1 + n, ASK, true)
      }
    } else if (rng() < 0.121) {
      // Retire the inside queue and the far edge before advancing the 10-tick ladder.
      const up = rng() < 0.5
      const inside = up ? best + 1 : best,
        far = up ? best - 9 : best + 10
      for (const price of [inside, far]) {
        while (rows.get(price)!.length) reduce(price, price === inside, true)
        rows.delete(price)
      }
      best += up ? 1 : -1
      add(up ? best : best - 9, BID)
      add(up ? best + 10 : best + 1, ASK)
    }
    while (tape.n < seq) {
      const side = rng() < 0.5 ? BID : ASK
      const depth = rng() < 0.41 ? 0 : Math.floor(rng() * 10)
      const p = (side === BID ? best : best + 1) - side * depth
      const len = rows.get(p)!.length
      if (len < 2 || (len < 11 && rng() < 0.435 - (len - 6) * 0.046)) add(p, side)
      else reduce(p, depth === 0 && rng() < 0.7)
    }
  }
  return tape.finish()
}
