import { expect, test } from 'bun:test'
import { ApiError, type Client } from './api'
import { cancel, cancelAll, enqueue, retry } from './uploads'

const tick = () => new Promise((r) => setTimeout(r, 1))
const jobs = (n: number) => Array.from({ length: n }, (_, i) => ({ file: new File(['x'], `f${i}`), key: `f${i}` }))
// Ids count up over the whole file, so each test finds its own from the first.
let first = 1

test('an upload cancelled while waiting and then retried is sent once', async () => {
  const sent: string[] = []
  const waiting: (() => void)[] = []
  const client = { upload: (_: string, key: string) => (sent.push(key), new Promise<void>((r) => waiting.push(r))) } as unknown as Client
  const all = enqueue(client, 'b', jobs(5), async () => false, () => {})
  const last = first + 4
  first += 5
  cancel(last)
  retry(last)
  while (sent.length < 5 || waiting.length) {
    waiting.splice(0).forEach((done) => done())
    await tick()
  }
  await all
  expect(sent.toSorted()).toEqual(['f0', 'f1', 'f2', 'f3', 'f4'])
})

test('cancelling withdraws the question whether to replace', async () => {
  const tries: boolean[] = []
  const client = { upload: async (_b: string, _k: string, _f: File, _p: unknown, replace: boolean) => (tries.push(replace), Promise.reject(new ApiError(412, 'PreconditionFailed', 'exists'))) } as unknown as Client
  let signal: AbortSignal | undefined
  const all = enqueue(client, 'b', jobs(1), (_, s) => new Promise((resolve) => ((signal = s), s.addEventListener('abort', () => resolve(false)))), () => {})
  first++
  await tick()
  cancelAll()
  await all
  expect(signal?.aborted).toBe(true)
  expect(tries).toEqual([false])
})

test('a send that finishes after its retry started leaves the retry running', async () => {
  const sends: { signal: AbortSignal; done: () => void }[] = []
  // As a request past the point of being cut off: aborting the signal does not stop it.
  const client = { upload: (_b: string, _k: string, _f: File, _p: unknown, _r: boolean, signal: AbortSignal) => new Promise<void>((done) => sends.push({ signal, done })) } as unknown as Client
  const all = enqueue(client, 'b', jobs(1), async () => false, () => {})
  const id = first++
  await tick()
  cancel(id)
  retry(id)
  await tick()
  sends[0]!.done()
  await all
  // Only an upload still shown as running can be cancelled.
  cancelAll()
  expect(sends[1]!.signal.aborted).toBe(true)
  sends[1]!.done()
})
