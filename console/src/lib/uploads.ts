import { useSyncExternalStore } from 'react'
import { ApiError, type Client } from './api'
import { explain } from './errors'

export type Upload = {
  id: number
  bucket: string
  key: string
  size: number
  sent: number
  state: 'queued' | 'sending' | 'done' | 'failed' | 'kept' | 'cancelled'
  error?: string
}

type Job = { file: File; key: string }

const PARALLEL = 4
let items: Upload[] = []
let nextId = 1
const listeners = new Set<() => void>()

function update(id: number, change: Partial<Upload>) {
  items = items.map((u) => (u.id === id ? { ...u, ...change } : u))
  for (const l of listeners) l()
}

function subscribe(l: () => void) {
  listeners.add(l)
  return () => listeners.delete(l)
}

export const useUploads = () => useSyncExternalStore(subscribe, () => items)

export function clearFinished() {
  items = items.filter(pending)
  for (const id of controls.keys()) if (!items.some((u) => u.id === id)) controls.delete(id)
  for (const l of listeners) l()
}

// What it takes to stop each upload, or send it again.
const controls = new Map<number, { stop: AbortController; retry: () => void }>()

const pending = (u: Upload) => u.state === 'queued' || u.state === 'sending'

export function cancel(id: number) {
  controls.get(id)?.stop.abort()
  if (items.some((u) => u.id === id && pending(u))) update(id, { state: 'cancelled' })
}

export const cancelAll = () => items.filter(pending).forEach((u) => cancel(u.id))

export const retry = (id: number) => controls.get(id)?.retry()

// Closing or reloading the tab would cut uploads off without a word.
if (typeof addEventListener === 'function') addEventListener('beforeunload', (e) => items.some(pending) && e.preventDefault())

export async function enqueue(client: Client, bucket: string, jobs: Job[], replace: (key: string, signal: AbortSignal) => Promise<boolean>, done: () => void) {
  const queue = jobs.map((job) => ({ job, id: nextId++ }))
  items = [...items, ...queue.map(({ job, id }) => ({ id, bucket, key: job.key, size: job.file.size, sent: 0, state: 'queued' as const }))]
  for (const l of listeners) l()

  const send = async ({ job, id }: (typeof queue)[number]) => {
    // A retry takes its upload out of turn, so a worker may come to one already sent or cancelled.
    if (items.find((u) => u.id === id)?.state !== 'queued') return
    const { signal } = controls.get(id)!.stop
    update(id, { state: 'sending', sent: 0, error: undefined })
    const progress = (sent: number) => update(id, { sent })
    try {
      try {
        await client.upload(bucket, job.key, job.file, progress, false, signal)
      } catch (e) {
        if (!(e instanceof ApiError && e.code === 'PreconditionFailed')) throw e
        signal.throwIfAborted()
        const ok = await replace(job.key, signal)
        signal.throwIfAborted()
        if (!ok) return update(id, { state: 'kept' })
        await client.upload(bucket, job.key, job.file, progress, true, signal)
      }
      // Cancelled too late to stop, then retried: the retry speaks for this upload now.
      if (controls.get(id)?.stop.signal !== signal) return
      update(id, { state: 'done', sent: job.file.size })
    } catch (e) {
      if (signal.aborted) return
      const { title, detail } = explain(e)
      update(id, { state: 'failed', error: detail ? `${title} ${detail}` : title })
    }
  }

  for (const next of queue) {
    const again = () => {
      controls.set(next.id, { stop: new AbortController(), retry: again })
      update(next.id, { state: 'queued', sent: 0 })
      send(next).then(done)
    }
    controls.set(next.id, { stop: new AbortController(), retry: again })
  }

  const workers = Array.from({ length: Math.min(PARALLEL, queue.length) }, async () => {
    for (let next = queue.shift(); next; next = queue.shift()) await send(next)
  })
  await Promise.all(workers)
  done()
}

export async function filesFromDrop(items: DataTransferItemList): Promise<Job[]> {
  const entries = [...items].map((i) => i.webkitGetAsEntry?.()).filter((e): e is FileSystemEntry => e != null)
  const out: Job[] = []
  const walk = async (entry: FileSystemEntry, path: string): Promise<void> => {
    if (entry.isFile) {
      const file = await new Promise<File>((resolve, reject) => (entry as FileSystemFileEntry).file(resolve, reject))
      out.push({ file, key: path + file.name })
      return
    }
    const reader = (entry as FileSystemDirectoryEntry).createReader()
    for (;;) {
      const batch = await new Promise<FileSystemEntry[]>((resolve, reject) => reader.readEntries(resolve, reject))
      if (!batch.length) break
      for (const e of batch) await walk(e, `${path}${entry.name}/`)
    }
  }
  for (const e of entries) await walk(e, '')
  return out
}

export const filesFromPicker = (files: FileList) => [...files].map((file) => ({ file, key: file.webkitRelativePath || file.name }))
