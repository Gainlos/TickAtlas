// Inline only assets emitted by this build. The worker uses Vite's ?worker&inline.
import { readFile, writeFile } from 'node:fs/promises'
import { basename } from 'node:path'

const read = (name) => readFile('dist/' + name, 'utf8')
const index = await read('index.html')
const js = /^\s*<script type="module" crossorigin src="([^"]+)"><\/script>/m.exec(index)
const css = /^\s*<link rel="stylesheet" crossorigin href="([^"]+)">/m.exec(index)
if (!css || !js) throw Error('Vite entry point missing')
const source = await read('assets/' + basename(js[1]))
const style = await read('assets/' + basename(css[1]))
const icon = 'data:image/svg+xml;base64,' + Buffer.from(await read('mark.svg')).toString('base64')
const result = index
  .replaceAll('./mark.svg', icon)
  .replace(js[0], '')
  .replace(css[0], () => '<style>' + style + '</style>')
  .replace(
    '</body>',
    () => '<script type="module">' + source.replaceAll('</script', '<\\/script') + '</script></body>',
  )
if (/(?:src|href)="(?!#|data:)/.test(result)) throw Error('Offline build still contains linked assets')
await writeFile('dist/TickAtlas.html', result)
console.log('Standalone: dist/TickAtlas.html')
