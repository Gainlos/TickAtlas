// Launch Python/DuckDB Bridge (127.0.0.1:8765) and Vite Workbench (127.0.0.1:5186) together.
import { spawn } from 'node:child_process'
import { resolve } from 'node:path'

const root = resolve(import.meta.dirname, '..')
const bridge = spawn('uv', ['run', 'tickatlas-bridge'], {
  cwd: resolve(root, 'bridge'),
  stdio: 'inherit',
})
const web = spawn('npx', ['vite', '--host', '127.0.0.1', '--port', '5186'], {
  cwd: root,
  stdio: 'inherit',
})

function shutdown() {
  bridge.kill('SIGTERM')
  web.kill('SIGTERM')
  process.exit(0)
}
process.on('SIGINT', shutdown)
process.on('SIGTERM', shutdown)
bridge.on('exit', (code) => {
  if (code && code !== 0) {
    console.error(`[tickatlas] bridge exited with code ${code}`)
    web.kill('SIGTERM')
    process.exit(code)
  }
})
web.on('exit', (code) => {
  bridge.kill('SIGTERM')
  process.exit(code ?? 0)
})
