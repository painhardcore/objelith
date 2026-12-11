import { useSyncExternalStore } from 'react'
import { ApiError, type Client } from './api'
import { explain } from './errors'

export type Upload = {
  id: number
  bucket: string
  key: string
  size: number
  sent: number
  state: 'queued' | 'sending' | 'done' | 'failed' | 'kept'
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
  items = items.filter((u) => u.state === 'queued' || u.state === 'sending')
  for (const l of listeners) l()
}

export async function enqueue(client: Client, bucket: string, jobs: Job[], replace: (key: string) => Promise<boolean>, done: () => void) {
  const queue = jobs.map((job) => ({ job, id: nextId++ }))
  items = [...items, ...queue.map(({ job, id }) => ({ id, bucket, key: job.key, size: job.file.size, sent: 0, state: 'queued' as const }))]
  for (const l of listeners) l()

  const send = async ({ job, id }: (typeof queue)[number]) => {
    update(id, { state: 'sending' })
    const progress = (sent: number) => update(id, { sent })
    try {
      try {
        await client.upload(bucket, job.key, job.file, progress)
      } catch (e) {
        if (!(e instanceof ApiError && e.code === 'PreconditionFailed')) throw e
        if (!(await replace(job.key))) return update(id, { state: 'kept' })
        await client.upload(bucket, job.key, job.file, progress, true)
      }
      update(id, { state: 'done', sent: job.file.size })
    } catch (e) {
      const { title, detail } = explain(e)
      update(id, { state: 'failed', error: `${title} ${detail}` })
    }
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
