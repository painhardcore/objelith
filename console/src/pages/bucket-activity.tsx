import { useMemo, useState } from 'react'
import { Link } from 'wouter'
import { PauseIcon, PlayIcon, Trash2Icon } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Empty, EmptyDescription, EmptyHeader, EmptyTitle } from '@/components/ui/empty'
import { Problem } from '@/components/problem'
import { Search } from '@/components/search'
import { bytes, count } from '@/lib/format'
import { bucketHref } from '@/lib/paths'
import { useStream } from '@/lib/stream'
import { cn } from '@/lib/utils'

type Change = {
  time: string
  bucket: string
  key: string
  event: string
  versionId: string | null
  size?: number
  user?: string
  sourceIP?: string | null
}

const KEEP = 1000

const CREATED: Record<string, string> = {
  's3:ObjectCreated:Put': 'Uploaded',
  's3:ObjectCreated:Post': 'Uploaded by form',
  's3:ObjectCreated:Copy': 'Copied in',
  's3:ObjectCreated:CompleteMultipartUpload': 'Uploaded in parts',
}

const removal = (event: string) => !event.startsWith('s3:ObjectCreated')

function what(event: string) {
  const lifecycle = event.startsWith('s3:LifecycleExpiration') ? ' by lifecycle' : ''
  if (event.endsWith(':DeleteMarkerCreated')) return { label: `Delete marker added${lifecycle}`, tone: 'text-warn' }
  if (removal(event)) return { label: lifecycle ? 'Expired by lifecycle' : 'Deleted', tone: 'text-destructive' }
  return { label: CREATED[event] ?? 'Written', tone: 'text-ok' }
}

const folderOf = (key: string) => key.slice(0, key.lastIndexOf('/') + 1)

/** Changes to one bucket, or to every bucket when `bucket` is left out. */
export default function Activity({ bucket }: { bucket?: string }) {
  const [paused, setPaused] = useState(false)
  const [filter, setFilter] = useState('')
  const { records, skipped, error, clear } = useStream<Change>(bucket ? `/_admin/v1/watch/${encodeURIComponent(bucket)}` : '/_admin/v1/watch', paused, KEEP)
  const shown = useMemo(() => {
    const needle = filter.toLowerCase()
    return needle ? records.filter((r) => `${r.bucket} ${r.key} ${what(r.event).label} ${r.user ?? ''}`.toLowerCase().includes(needle)) : records
  }, [records, filter])
  const removed = records.filter((r) => removal(r.event)).length

  return (
    <section aria-label="Activity" className="flex flex-col gap-4">
      <div className="flex flex-wrap items-center gap-3">
        <div className="min-w-64 flex-1">
          <Search value={filter} onChange={setFilter} label={bucket ? 'Filter by key, change or user' : 'Filter by bucket, key, change or user'} />
        </div>
        <p className="text-sm text-muted-foreground" aria-live="polite">
          {count(records.length - removed)} written, {count(removed)} removed
          {skipped > 0 && `, ${count(skipped)} missed while the console fell behind`}
          {paused && ', paused'}
        </p>
        <Button variant="outline" onClick={() => setPaused((p) => !p)}>
          {paused ? <PlayIcon data-icon="inline-start" /> : <PauseIcon data-icon="inline-start" />}
          {paused ? 'Resume' : 'Pause'}
        </Button>
        <Button variant="outline" onClick={clear}>
          <Trash2Icon data-icon="inline-start" />
          Clear
        </Button>
      </div>
      {error != null && <Problem error={error} />}
      {shown.length === 0 ? (
        <Empty className="border border-dashed">
          <EmptyHeader>
            <EmptyTitle>{records.length ? 'Nothing matches' : 'Waiting for changes'}</EmptyTitle>
            <EmptyDescription>
              {records.length ? 'Change the filter to see more.' : `Uploads, copies, deletes and lifecycle expiries in ${bucket ?? 'every bucket'} appear here the moment they are stored, whichever node took them.`}
            </EmptyDescription>
          </EmptyHeader>
        </Empty>
      ) : (
        <div className="overflow-x-auto rounded-lg border bg-card">
          <table className="w-full text-sm">
            <thead className="border-b text-left text-muted-foreground">
              <tr className="h-9 [&>th]:px-3 [&>th]:font-medium">
                <th>Time</th>
                <th>Change</th>
                {!bucket && <th>Bucket</th>}
                <th>Key</th>
                <th className="text-right">Size</th>
                <th>Version</th>
                <th>By</th>
              </tr>
            </thead>
            <tbody>
              {shown.map((r, i) => {
                const w = what(r.event)
                return (
                  <tr key={`${r.time}-${r.key}-${r.versionId ?? i}`} className="h-9 border-b last:border-0 hover:bg-muted/60 [&>td]:px-3 [&>td]:whitespace-nowrap">
                    <td className="font-mono text-xs text-muted-foreground">{r.time.slice(11, 23)}</td>
                    <td className={cn('font-medium', w.tone)}>{w.label}</td>
                    {!bucket && (
                      <td>
                        <Link href={bucketHref(r.bucket)} className="hover:underline">
                          {r.bucket}
                        </Link>
                      </td>
                    )}
                    <td className="max-w-md truncate" title={r.key}>
                      <Link href={bucketHref(r.bucket, folderOf(r.key))} className="hover:underline">
                        {r.key}
                      </Link>
                    </td>
                    <td className="text-right text-muted-foreground">{r.size != null ? bytes(r.size) : ''}</td>
                    <td className="font-mono text-xs text-muted-foreground">{r.versionId ?? ''}</td>
                    <td className="text-muted-foreground">{r.user === undefined ? '' : r.user || 'anonymous'}</td>
                  </tr>
                )
              })}
            </tbody>
          </table>
        </div>
      )}
    </section>
  )
}
