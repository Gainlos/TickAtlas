/// <reference types="vite/client" />
import DataWorker from './worker.ts?worker&inline'
import {
  $,
  action,
  clearHover,
  direction,
  drawOverview,
  glyphs,
  hover,
  layers,
  markerAt,
  money,
  num,
  paint,
  plotWidth,
  timeAt,
  tone,
  view,
} from './chart.ts'
import {
  clamp,
  DAY,
  MINIMUM,
  SECOND,
  parseStamp,
  stamp,
  viewport,
  zoomAt,
  type WindowRange,
} from './engine/clock.ts'
import { sampleCsv } from './engine/csv.ts'
import { matching, type Filter } from './engine/frame.ts'
import { after, bookAt, lifecycle, lower, CANCEL, FILL, type Book, type Tape } from './engine/tape.ts'

const button = (id: string) => $<HTMLButtonElement>(id)
const dialog = (id: string) => $<HTMLDialogElement>(id)
const priceChange = (n: number) => (n > 0 ? 'bid' : n < 0 ? 'ask' : '')
const label = (id: string, text: string) => ($(id).textContent = text)
const svg = (id: string) => '<svg aria-hidden="true"><use href="#' + id + '"/></svg>'
const canvas = $('pointer'),
  mini = $('overview')
const PAGE = 12
let tape: Tape
let range = viewport(0, DAY),
  selected: number | null = null,
  focusIndex = -1
let filter: Filter = 'all',
  matches: Uint32Array | null = null,
  first = 0,
  last = 0,
  page = 0
let loader: Worker | undefined,
  noticeTimer = 0,
  raf = 0,
  hoverRaf = 0

function notice(message: string) {
  label('notice', message)
  $('notice').hidden = false
  clearTimeout(noticeTimer)
  noticeTimer = window.setTimeout(() => ($('notice').hidden = true), 4400)
}
function load(seed: number, file?: File) {
  loader?.terminate()
  $('loading').hidden = false
  const w = new DataWorker()
  loader = w
  function done() {
    $('loading').hidden = true
    w.terminate()
  }
  w.onerror = () => {
    done()
    notice('加载失败，请缩小文件后重试')
  }
  w.onmessage = ({ data }) => {
    if (w !== loader) return
    done()
    if (data.error) {
      notice(data.error)
      return
    }
    tape = data.tape
    selected = null
    focusIndex = -1
    range = viewport(0, DAY)
    filter = 'all'
    matches = null
    const example = document.querySelector('[data-seed="' + seed + '"]')
    label('asset', file ? file.name.replace(/\.csv$/i, '') : example!.firstChild!.textContent!)
    label('symbol', file ? 'CSV' : example!.querySelector('small')!.textContent!)
    label('origin', file ? '本地导入' : '模拟数据')
    const walk = button('walkthrough')
    const exampleRow = file
      ? undefined
      : tape.big.find((i) => {
          const cancel = tape.next[i],
            fill = tape.next[cancel]
          const duration = tape.time[fill] - tape.time[i]
          return (
            tape.kind[cancel] === CANCEL &&
            tape.kind[fill] === FILL &&
            !tape.left[fill] &&
            tape.next[fill] < 0 &&
            duration > SECOND &&
            duration < 8 * SECOND
          )
        })
    walk.hidden = exampleRow === undefined
    if (exampleRow !== undefined) {
      const id = tape.id[exampleRow]
      walk.innerHTML = '试一试 · 查看大单 #' + id + ' 部分撤单后的成交轨迹 ' + svg('next')
      walk.onclick = () => {
        dialog('guide').close()
        $<HTMLInputElement>('order').value = String(id)
        inspect(exampleRow)
      }
    } else walk.onclick = null
    label('provenance', file ? '本地 CSV · 数据未上传' : '合成盘口，仅供技术演示')
    const st = tape.stats,
      change = st.close - st.open
    label('closePrice', money(st.close))
    label('openPrice', money(st.open))
    label(
      'change',
      st.open
        ? (change >= 0 ? '+' : '') +
            (change / 100).toFixed(2) +
            '  (' +
            ((change / st.open) * 100).toFixed(2) +
            '%)'
        : '无成交',
    )
    $('closePrice').parentElement!.className = 'price ' + priceChange(change)
    label('high', money(st.high))
    label('low', money(st.low))
    label('volume', num(st.total))
    label('count', num(tape.n))
    button('switch').setAttribute('aria-expanded', 'false')
    $('choices').hidden = true
    ;($('order') as HTMLInputElement).value = ''
    if (file) {
      const start = tape.time[0],
        length = tape.time[tape.n - 1] - start
      if (length < 60 * SECOND)
        range = viewport(start - MINIMUM / 20, Math.max(MINIMUM, length + MINIMUM / 10))
    }
    setFilter('all', false)
    dialog('trail').close()
    drawOverview(tape)
    draw()
  }
  w.postMessage({ seed, file })
}

function center() {
  if (selected !== null) return selected
  // The mathematical center of a full day is the lunch break.
  if (tape && range.end - range.start === DAY) return tape.time[tape.n - 1]
  return Math.floor((range.start + range.end) / 2)
}
function draw() {
  if (!tape) return
  cancelAnimationFrame(raf)
  cancelAnimationFrame(hoverRaf)
  raf = 0
  paint(tape, range, focusIndex)
  label(
    'gestures',
    selected === null
      ? '滚轮缩放 · 拖动平移 · 双击下钻'
      : (focusIndex >= 0 ? '#' + tape.id[focusIndex] + ' · ' : '') + stamp(selected, 6) + ' · Esc 取消定位',
  )
  clearHover(selected)
  const idx = selected === null ? view.stop - 1 : focusIndex
  showBook(idx, selected ?? range.end - 1)
  first = matches ? lower(matches, view.first) : view.first
  last = matches ? lower(matches, view.stop) : view.stop
  const anchor = matches ? lower(matches, idx + 1) : idx + 1
  page = clamp(Math.floor((last - anchor) / PAGE), 0, maxPage())
  renderPage()
}

function setRange(r: WindowRange) {
  range = r
  if (selected !== null && (selected < r.start || selected >= r.end)) {
    selected = null
    focusIndex = -1
  }
  if (!raf) raf = requestAnimationFrame(draw)
}

function zoom(size: number, at = center()) {
  const n = clamp(Math.round(size), MINIMUM, DAY)
  setRange(viewport(at - n / 2, n))
}

function pin(i: number, time: number, span?: number) {
  selected = time
  focusIndex = i
  const n = span ?? range.end - range.start
  if (span || time < range.start || time >= range.end) range = viewport(time - n / 2, n)
  draw()
}

function bookLines(book: Book) {
  const max = Math.max(1, ...book.bids.concat(book.asks).map((x) => x[1]))
  for (const side of ['bids', 'asks'] as const) {
    const isBid = side === 'bids'
    const rows = Array.from({ length: 10 }, (_, idx) => {
      const [p, q] = book[side][idx] ?? [0, 0]
      return (
        '<div class="level"><span>' +
        (isBid ? '买' : '卖') +
        (idx + 1) +
        '</span><span class="' +
        (isBid ? 'bid' : 'ask') +
        '">' +
        money(p) +
        '</span><span style="--size:' +
        (q / max) * 100 +
        '%">' +
        (q ? num(q) : '—') +
        '</span></div>'
      )
    })
    $(side).innerHTML = (isBid ? rows : rows.reverse()).join('')
  }
  const spread = book.asks[0]?.[0] - book.bids[0]?.[0]
  label('spread', Number.isFinite(spread) ? (spread / 100).toFixed(2) : '—')
}
let lastBook = -2,
  bookTape: Tape,
  book: Book
function showBook(i: number, time: number) {
  if (bookTape !== tape || lastBook !== i) {
    book = bookAt(tape, i)
    bookLines(book)
    bookTape = tape
    lastBook = i
  }
  label('bookTime', stamp(time, 3))
  return book
}

function maxPage() {
  return Math.max(0, Math.ceil((last - first) / PAGE) - 1)
}
function renderPage() {
  const stop = last - page * PAGE,
    start = Math.max(first, stop - PAGE)
  let html = ''
  for (let j = stop - 1; j >= start; j--) {
    const i = matches ? matches[j] : j
    const k = tape.kind[i],
      s = tape.side[i],
      styled = tone(s)
    const mark = k === 0 && s === -1 ? '▼' : glyphs[k]
    html +=
      '<tr data-index="' +
      i +
      '" class="' +
      (focusIndex === i ? 'active' : '') +
      '"><td>' +
      stamp(tape.time[i], 6) +
      '</td><td>' +
      tape.id[i] +
      '</td><td><span class="kind"><i class="' +
      styled +
      '">' +
      mark +
      '</i>' +
      action[k] +
      '</span></td><td class="' +
      styled +
      '">' +
      direction(s) +
      '盘</td><td class="' +
      styled +
      '">' +
      money(tape.tick[i]) +
      '</td><td>' +
      num(tape.qty[i]) +
      '</td><td>' +
      num(tape.left[i]) +
      '</td><td>' +
      num(tape.level[i]) +
      '</td><td><button aria-label="查看委托 ' +
      tape.id[i] +
      ' 轨迹">查看' +
      svg('next') +
      '</button></td></tr>'
  }
  $('events').innerHTML =
    html || '<tr><td colspan="9" class="empty">当前时间范围内没有符合条件的事件</td></tr>'
  label(
    'matches',
    last === first
      ? '0 条事件'
      : num(last - first) + ' 条事件 · 第 ' + num(page + 1) + ' / ' + num(maxPage() + 1) + ' 页',
  )
  button('prev').disabled = !page
  button('nextPage').disabled = page >= maxPage()
}
function setFilter(name: Filter, render = true) {
  filter = name
  matches = matching(tape, name)
  document.querySelectorAll<HTMLButtonElement>('[data-filter]').forEach((btn) => {
    const yes = btn.dataset.filter === filter
    btn.classList.toggle('active', yes)
    btn.setAttribute('aria-pressed', String(yes))
  })
  if (render) draw()
}

function inspect(i: number) {
  const ids = lifecycle(tape, i)
  const last = ids.at(-1)!
  const start = ids[0]
  let filled = 0,
    canceled = 0
  for (const id of ids) {
    if (tape.kind[id] === 1) filled += tape.qty[id]
    if (tape.kind[id] === 2) canceled += tape.qty[id]
  }
  const offset = clamp(ids.indexOf(i) - 250, 0, Math.max(0, ids.length - 500))
  const rows = ids
    .slice(offset, offset + 500)
    .map(
      (id) =>
        '<button class="event ' +
        (id === i ? 'current' : '') +
        '" data-go="' +
        id +
        '"><span>' +
        stamp(tape.time[id], 6) +
        '</span><span>' +
        action[tape.kind[id]] +
        '</span><span>' +
        num(tape.qty[id]) +
        '</span><span>' +
        num(tape.left[id]) +
        '</span>' +
        svg('next') +
        '</button>',
    )
    .join('')
  $('history').innerHTML =
    '<h3><span class="' +
    tone(tape.side[i]) +
    '">' +
    direction(tape.side[i]) +
    '盘 ' +
    money(tape.tick[i]) +
    '</span>　#' +
    tape.id[i] +
    '</h3><p>委托 ' +
    num(tape.qty[start]) +
    ' 手 · 成交 ' +
    num(filled) +
    ' · 撤单 ' +
    num(canceled) +
    ' · 剩余 ' +
    num(tape.left[last]) +
    '</p><button class="trace-btn" data-order="' +
    start +
    '" data-last="' +
    last +
    '">定位完整轨迹 ' +
    svg('next') +
    '</button><div class="event head"><span>时间</span><span>事件</span><span>手数</span><span>剩余</span></div>' +
    rows +
    '<p class="hint">点击事件，在 200 ms 窗口内定位。' +
    (ids.length > 500 ? '显示所选事件附近 500 笔。' : '') +
    '</p>'
  dialog('trail').showModal()
  dialog('trail').scrollTop = 0
}
$('history').onclick = (e) => {
  const b = (e.target as HTMLElement).closest<HTMLButtonElement>('[data-go],[data-order]')
  if (!b) return
  dialog('trail').close()
  setFilter('all', false)
  if (b.dataset.order !== undefined) {
    const i = Number(b.dataset.order),
      last = Number(b.dataset.last)
    const duration = tape.time[last] - tape.time[i]
    const pad = Math.max(10000, Math.ceil(duration * 0.1))
    const size = Math.max(MINIMUM, duration + 2 * pad)
    range = viewport(tape.time[i] - (size - duration) / 2, size)
    pin(i, tape.time[i])
  } else {
    const i = Number(b.dataset.go)
    pin(i, tape.time[i], MINIMUM)
  }
  canvas.focus({ preventScroll: true })
  $('chart').scrollIntoView({ block: 'nearest' })
}
$('searchOrder').onsubmit = (e) => {
  e.preventDefault()
  if (!tape) return
  const token = ($('order') as HTMLInputElement).value.trim()
  if (token.includes(':')) {
    try {
      const us = parseStamp(token)
      setFilter('all', false)
      pin(after(tape, us) - 1, us, SECOND)
      canvas.focus({ preventScroll: true })
      $('chart').scrollIntoView({ block: 'nearest' })
    } catch (error) {
      notice((error as Error).message)
    }
    return
  }
  const id = Number(token)
  const i = tape.id.indexOf(id)
  if (!/^\d+$/.test(token) || !id || i < 0 || i >= tape.n) notice('未找到该委托号')
  else inspect(i)
}
$('events').onclick = (e) => {
  const row = (e.target as HTMLElement).closest<HTMLElement>('[data-index]')
  if (!row) return
  const i = Number(row.dataset.index)
  pin(i, tape.time[i])
  inspect(i)
}
button('prev').onclick = () => {
  if (!tape || page === 0) return
  page--
  renderPage()
}
button('nextPage').onclick = () => {
  if (!tape || page >= maxPage()) return
  page++
  renderPage()
}
document.querySelectorAll<HTMLButtonElement>('[data-filter]').forEach((btn) => {
  btn.onclick = () => {
    if (tape) setFilter(btn.dataset.filter as Filter)
  }
})
document.querySelectorAll<HTMLButtonElement>('[data-layer]').forEach((btn) => {
  const key = btn.dataset.layer!
  btn.setAttribute('aria-pressed', 'true')
  btn.onclick = () => {
    layers[key] = !layers[key]
    btn.setAttribute('aria-pressed', String(layers[key]))
    draw()
  }
})
document.querySelectorAll<HTMLButtonElement>('[data-span]').forEach((btn) => {
  btn.onclick = () => {
    if (tape) zoom(Number(btn.dataset.span) * SECOND)
  }
})
function reset() {
  selected = null
  focusIndex = -1
  setRange(viewport(0, DAY))
}
function toggleSize() {
  const expanded = $('workspace').classList.toggle('expanded')
  const key = expanded ? 'exit' : 'full'
  const b = button('maximize')
  b.innerHTML = svg(key)
  b.title = expanded ? '退出放大 (Esc)' : '放大图表'
  b.setAttribute('aria-label', b.title)
}
button('resetView').onclick = reset
button('in').onclick = () => zoom((range.end - range.start) / 2)
button('out').onclick = () => zoom((range.end - range.start) * 2)
button('maximize').onclick = toggleSize
button('switch').onclick = () => {
  $('choices').hidden = !$('choices').hidden
  button('switch').setAttribute('aria-expanded', String(!$('choices').hidden))
}
document.addEventListener('click', (e) => {
  if (!(e.target as HTMLElement).closest('.identity')) {
    $('choices').hidden = true
    button('switch').setAttribute('aria-expanded', 'false')
  }
})
document.querySelectorAll<HTMLButtonElement>('[data-seed]').forEach((btn) => {
  btn.onclick = () => {
    button('switch').click()
    load(Number(btn.dataset.seed))
  }
})
button('guideBtn').setAttribute('aria-label', '使用指南')
button('guideBtn').onclick = () => dialog('guide').showModal()
button('importBtn').onclick = () => dialog('importer').showModal()
button('pickFile').onclick = () => $('file').click()
button('sample').onclick = () => {
  const a = document.createElement('a')
  const url = URL.createObjectURL(new Blob([sampleCsv()], { type: 'text/csv' }))
  a.href = url
  a.download = 'tickatlas-sample.csv'
  a.click()
  setTimeout(() => URL.revokeObjectURL(url), 1000)
}
$('file').onchange = (e) => {
  const el = e.target as HTMLInputElement
  if (el.files?.length) {
    dialog('importer').close()
    load(0, el.files[0])
    el.value = ''
  }
}
document
  .querySelectorAll<HTMLButtonElement>('[data-close]')
  .forEach((btn) => (btn.onclick = () => btn.closest('dialog')!.close()))

function unhover() {
  cancelAnimationFrame(hoverRaf)
  if (!tape) return
  clearHover(selected)
  showBook(selected === null ? view.stop - 1 : focusIndex, selected ?? range.end - 1)
}
let pan: { x: number; r: WindowRange; moved: boolean } | null = null
canvas.addEventListener(
  'wheel',
  (e) => {
    if (!tape || e.deltaY === 0) return
    e.preventDefault()
    unhover()
    const x = e.clientX - canvas.getBoundingClientRect().left
    const ratio = Math.exp(clamp(e.deltaY * (e.deltaMode ? 0.05 : 0.006), -0.85, 0.85))
    setRange(zoomAt(range, timeAt(x, range), (range.end - range.start) * ratio))
  },
  { passive: false },
)
canvas.onpointerdown = (e) => {
  if (!tape || e.button !== 0 || !e.isPrimary) return
  canvas.setPointerCapture(e.pointerId)
  pan = { x: e.clientX, r: range, moved: false }
  unhover()
}
canvas.onpointermove = (e) => {
  if (!tape || !e.isPrimary) return
  if (pan) {
    const diff = pan.x - e.clientX
    if (!pan.moved && Math.abs(diff) < 4) return
    pan.moved = true
    const r = pan.r,
      span = r.end - r.start
    setRange(viewport(r.start + (span * diff) / plotWidth(), span))
    return
  }
  cancelAnimationFrame(hoverRaf)
  hoverRaf = requestAnimationFrame(() => {
    const { left, top } = canvas.getBoundingClientRect(),
      x = e.clientX - left,
      y = e.clientY - top
    const hit = markerAt(x, y)
    const time = hit < 0 ? timeAt(x) : tape.time[hit]
    const i = hit < 0 ? after(tape, time) - 1 : hit
    hover(tape, x, y, showBook(i, time))
  })
}
canvas.onpointerleave = unhover
canvas.onpointercancel = () => {
  pan = null
  unhover()
}
canvas.onpointerup = (e) => {
  if (!pan || !e.isPrimary) return
  const click = !pan.moved
  pan = null
  if (!click) return
  const { left, top } = canvas.getBoundingClientRect(),
    x = e.clientX - left,
    y = e.clientY - top
  const hit = markerAt(x, y)
  const time = hit < 0 ? timeAt(x) : tape.time[hit]
  pin(hit < 0 ? after(tape, time) - 1 : hit, time)
  if (hit >= 0) inspect(hit)
}
canvas.ondblclick = (e) => {
  if (tape && !dialog('trail').open)
    zoom((range.end - range.start) / 8, timeAt(e.clientX - canvas.getBoundingClientRect().left))
}

let brush: { mode: string; x: number; r: WindowRange } | null = null
const brushTime = (x: number) =>
  clamp(((x - mini.getBoundingClientRect().left) / mini.clientWidth) * DAY, 0, DAY)
mini.onpointerdown = (e) => {
  if (!tape || !e.isPrimary || e.button !== 0) return
  mini.setPointerCapture(e.pointerId)
  const x = brushTime(e.clientX),
    eps = (9 * DAY) / mini.clientWidth
  const l = range.start,
    r = range.end
  const mode =
    Math.abs(l - x) < eps && x <= (l + r) / 2
      ? 'left'
      : Math.abs(r - x) < eps && x > (l + r) / 2
        ? 'right'
        : x > l && x < r && r - l < DAY
          ? 'pan'
          : 'box'
  brush = { x, mode, r: range }
}
mini.onpointermove = (e) => {
  const x = brushTime(e.clientX)
  if (!brush) {
    const edge = Math.min(Math.abs(range.start - x), Math.abs(range.end - x)) < (9 * DAY) / mini.clientWidth
    mini.style.cursor = edge
      ? 'ew-resize'
      : range.end - range.start < DAY && range.start < x && x < range.end
        ? 'grab'
        : 'crosshair'
    return
  }
  const { r, mode, x: anchor } = brush
  if (mode === 'pan') setRange(viewport(r.start + x - anchor, r.end - r.start))
  else if (mode === 'box') setRange(viewport(Math.min(x, anchor), Math.abs(anchor - x)))
  else if (mode === 'left') setRange(viewport(Math.min(x, r.end - MINIMUM), r.end - x))
  else setRange(viewport(r.start, x - r.start))
}
mini.onpointerup = (e) => {
  if (!brush) return
  const x = brushTime(e.clientX)
  if (Math.abs(x - brush.x) < (3 * DAY) / mini.clientWidth && brush.mode === 'box') {
    zoom(Math.min(brush.r.end - brush.r.start, DAY / 8), x)
  }
  brush = null
}
mini.onpointercancel = () => {
  brush = null
}

document.addEventListener('keydown', (e) => {
  if (
    !tape ||
    e.ctrlKey ||
    e.metaKey ||
    e.altKey ||
    e.target instanceof HTMLInputElement ||
    document.querySelector('dialog[open]')
  )
    return
  if (e.key === 'Escape') {
    if (!$('choices').hidden) button('switch').click()
    else if ($('workspace').classList.contains('expanded')) toggleSize()
    else {
      selected = null
      focusIndex = -1
      draw()
    }
  }
  if (e.key === '0') reset()
  if (e.key === '-' || e.key === '_') button('out').click()
  if (e.key === '+' || e.key === '=') button('in').click()
  if (e.key === 'ArrowLeft' || e.key === 'ArrowRight') {
    e.preventDefault()
    const current = selected === null ? view.stop - 1 : focusIndex
    const i = clamp(current + (e.key === 'ArrowLeft' ? -1 : 1), 0, tape.n - 1)
    if (filter !== 'all') setFilter('all', false)
    pin(i, tape.time[i])
  }
})
new ResizeObserver(() => {
  if (tape) {
    drawOverview(tape)
    draw()
  }
}).observe($('canvasBox'))
load(741)
