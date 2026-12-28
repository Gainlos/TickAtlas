// Launch Python/DuckDB + Rust L3 Bridge (127.0.0.1:8765) and Vite Workbench (127.0.0.1:5186) together.
import { spawn, spawnSync } from 'node:child_process'
import { existsSync } from 'node:fs'
import { resolve } from 'node:path'

const root = resolve(import.meta.dirname, '..')
const rustDir = resolve(root, 'bridge/rust_core')
const libName =
  process.platform === 'darwin'
    ? 'libtickatlas_core.dylib'
    : process.platform === 'win32'
      ? 'tickatlas_core.dll'
      : 'libtickatlas_core.so'
const libPath = resolve(rustDir, 'target/release', libName)

if (!existsSync(libPath) && existsSync(resolve(rustDir, 'Cargo.toml'))) {
  console.log('[tickatlas] Building native Rust L3 core library (release)...')
  const build = spawnSync('cargo', ['build', '--release'], { cwd: rustDir, stdio: 'inherit' })
  if (build.status !== 0) {
    console.warn('[tickatlas] Rust build skipped or failed; bridge will fall back to Python engine.')
  }
}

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
