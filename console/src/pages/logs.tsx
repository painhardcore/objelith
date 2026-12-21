import { useMemo, useState } from 'react'
import { DownloadIcon, PauseIcon, PlayIcon } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Empty, EmptyDescription, EmptyHeader, EmptyTitle } from '@/components/ui/empty'
import { NativeSelect } from '@/components/kit'
import { Page, PageHeader } from '@/components/page'
import { Problem } from '@/components/problem'
import { Search } from '@/components/search'
import { count, host } from '@/lib/format'
import { useStream } from '@/lib/stream'
import { cn } from '@/lib/utils'

type Line = { time: string; level: 'info' | 'warning'; text: string; node?: string }

const KEEP = 2000


const when = new Intl.DateTimeFormat(undefined, { dateStyle: 'medium', timeStyle: 'medium' })

export default function Logs() {
  const [paused, setPaused] = useState(false)
  const [filter, setFilter] = useState('')
  const [only, setOnly] = useState<'all' | 'problems'>('all')
  const [node, setNode] = useState<string | null>(null)
  const { records, skipped, error } = useStream<Line>('/_admin/v1/logs', paused, KEEP, { clearOnReopen: true })

  const nodes = useMemo(() => [...new Set(records.map((r) => r.node ?? ''))].sort(), [records])
  // Nodes send their kept lines at once, so lines arrive out of order: newest first by time.
  const shown = useMemo(() => {
    const needle = filter.toLowerCase()
    return records
      .filter((r) => (only === 'all' || r.level === 'warning') && (node === null || (r.node ?? '') === node) && (!needle || r.text.toLowerCase().includes(needle)))
      .sort((a, b) => b.time.localeCompare(a.time))
  }, [records, filter, only, node])

  const download = () => {
    const a = document.createElement('a')
    a.href = URL.createObjectURL(new Blob([[...shown].reverse().map((r) => `${r.time} ${r.node ?? 'this-node'} ${r.level} ${r.text}\n`).join('')], { type: 'text/plain' }))
    a.download = `objelith-${location.hostname}-${new Date().toISOString().slice(0, 19).replaceAll(':', '')}.log`
    a.click()
    setTimeout(URL.revokeObjectURL, 60_000, a.href)
  }

  return (
    <Page wide>
      <PageHeader
        title="Logs"
        lead="Every node's messages: the last 1,000 each keeps, then new ones as they come."
        actions={
          <>
            <Button variant="outline" onClick={() => setPaused((p) => !p)}>
              {paused ? <PlayIcon data-icon="inline-start" /> : <PauseIcon data-icon="inline-start" />}
              {paused ? 'Resume' : 'Pause'}
            </Button>
            <Button variant="outline" disabled={!shown.length} onClick={download}>
              <DownloadIcon data-icon="inline-start" />
              Download
            </Button>
          </>
        }
      />
      {error != null && <Problem error={error} />}
      <div className="flex flex-wrap items-center gap-3">
        <div className="min-w-64 flex-1">
          <Search value={filter} onChange={setFilter} label="Filter messages" />
        </div>
        <NativeSelect aria-label="Show" value={only} onChange={(e) => setOnly(e.target.value as typeof only)}>
          <option value="all">All messages</option>
          <option value="problems">Problems only</option>
        </NativeSelect>
        {nodes.length > 1 && (
          <NativeSelect aria-label="Node" value={node ?? '*'} onChange={(e) => setNode(e.target.value === '*' ? null : e.target.value)}>
            <option value="*">All nodes</option>
            {nodes.map((n) => (
              <option key={n} value={n}>
                {n ? host(n) : 'This node'}
              </option>
            ))}
          </NativeSelect>
        )}
        <p className="text-sm text-muted-foreground" aria-live="polite">
          {count(records.length)} kept
          {skipped > 0 && `, ${count(skipped)} missed while the console fell behind`}
          {paused && ', paused'}
        </p>
      </div>
      {shown.length === 0 ? (
        <Empty className="border border-dashed">
          <EmptyHeader>
            <EmptyTitle>{records.length ? 'Nothing matches' : 'No messages yet'}</EmptyTitle>
            <EmptyDescription>{records.length ? 'Change the filter to see more.' : 'The node logs startup, disk and node changes, healing and delivery problems here.'}</EmptyDescription>
          </EmptyHeader>
        </Empty>
      ) : (
        <ol className="divide-y overflow-x-auto rounded-lg border bg-card font-mono text-xs" aria-label="Messages">
          {shown.map((r, i) => (
            <li key={i} className="flex gap-4 px-3 py-1.5 hover:bg-muted/60">
              <time dateTime={r.time} className="shrink-0 text-muted-foreground">
                {when.format(new Date(r.time))}
              </time>
              {nodes.length > 1 && <span className="w-36 shrink-0 truncate text-muted-foreground">{r.node ? host(r.node) : 'This node'}</span>}
              <span className={cn('break-words whitespace-pre-wrap', r.level === 'warning' && 'text-warn')}>{r.text}</span>
            </li>
          ))}
        </ol>
      )}
    </Page>
  )
}
