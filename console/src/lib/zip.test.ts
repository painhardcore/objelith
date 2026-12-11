import { expect, test } from 'bun:test'
import { tmpdir } from 'node:os'
import { crc32, zip } from './zip'

test('crc32 matches the standard check value', () => {
  expect(crc32(new TextEncoder().encode('123456789'))).toBe(0xcbf43926)
})

test('zip archives unzip with their names, contents and dates', async () => {
  const files = [
    { name: 'a.txt', data: new TextEncoder().encode('hello'), modified: new Date(2026, 11, 10, 16, 30, 20) },
    { name: 'docs/снимок.bin', data: new Uint8Array([0, 1, 2, 255]), modified: new Date(2026, 0, 2) },
  ]
  const path = `${tmpdir()}/objelith-zip-test-${process.pid}.zip`
  await Bun.write(path, zip(files))
  const check = Bun.spawnSync(['python3', '-I', '-c', 'import sys, zipfile, json; z = zipfile.ZipFile(sys.argv[1]); assert z.testzip() is None; print(json.dumps([[i.filename, list(z.read(i)), list(i.date_time)] for i in z.infolist()]))', path])
  await Bun.file(path).delete()
  expect(check.exitCode).toBe(0)
  expect(JSON.parse(check.stdout.toString())).toEqual([
    ['a.txt', [104, 101, 108, 108, 111], [2026, 12, 10, 16, 30, 20]],
    ['docs/снимок.bin', [0, 1, 2, 255], [2026, 1, 2, 0, 0, 0]],
  ])
})
