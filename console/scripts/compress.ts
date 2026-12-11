import { readdirSync, readFileSync, statSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { brotliCompressSync, constants, gzipSync } from 'node:zlib'

const dist = join(import.meta.dirname, '..', 'dist')
const COMPRESSIBLE = /\.(js|css|html|svg|json|md)$/

function* files(dir: string): Generator<string> {
  for (const name of readdirSync(dir)) {
    const path = join(dir, name)
    if (statSync(path).isDirectory()) yield* files(path)
    else if (COMPRESSIBLE.test(name)) yield path
  }
}

let raw = 0
let br = 0
for (const path of files(dist)) {
  const data = readFileSync(path)
  const b = brotliCompressSync(data, { params: { [constants.BROTLI_PARAM_QUALITY]: 11, [constants.BROTLI_PARAM_SIZE_HINT]: data.length } })
  const g = gzipSync(data, { level: 9 })
  if (b.length < data.length) writeFileSync(path + '.br', b)
  if (g.length < data.length) writeFileSync(path + '.gz', g)
  raw += data.length
  br += Math.min(b.length, data.length)
}
console.log(`compressed ${(raw / 1024).toFixed(0)} KiB to ${(br / 1024).toFixed(0)} KiB with brotli`)
