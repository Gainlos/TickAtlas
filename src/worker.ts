import { importTape } from './engine/csv.ts'
import { simulate } from './engine/demo.ts'

self.onmessage = async ({ data }: { data: { seed: number; file?: File } }) => {
  try {
    if (data.file && data.file.size > 128 * 1024 * 1024) throw Error('文件不能超过 128 MiB')
    const tape = data.file ? importTape(await data.file.text()) : simulate(data.seed)
    const transfers = [...Object.values(tape), ...tape.checkpoints].flatMap((v) =>
      ArrayBuffer.isView(v) ? [v.buffer as ArrayBuffer] : [],
    )
    self.postMessage({ tape }, { transfer: transfers })
  } catch (e) {
    self.postMessage({ error: (e as Error).message })
  }
}
