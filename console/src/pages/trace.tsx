import { useMemo, useState } from 'react'
import { PauseIcon, PlayIcon, Trash2Icon } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Empty, EmptyDescription, EmptyHeader, EmptyTitle } from '@/components/ui/empty'
import { NativeSelect } from '@/components/kit'
import { Page, PageHeader } from '@/components/page'
import { Problem } from '@/components/problem'
import { RequestTable } from '@/components/requests'
import { Search } from '@/components/search'
import { count } from '@/lib/format'
import { matching, type Only, type RequestRecord } from '@/lib/requests'
import { useStream } from '@/lib/stream'

const KEEP = 2000
const SHOWN = 400

const notAdmin = (r: RequestRecord) => r.api !== 'Admin'

export default function Trace() {
  const [paused, setPaused] = useState(false)
  const [filter, setFilter] = useState('')
  const [only, setOnly] = useState<Only>('all')
  const { records, skipped, error, clear } = useStream<RequestRecord>('/_admin/v1/trace', paused, KEEP, notAdmin)

  const shown = useMemo(() => matching(records, filter, only), [records, filter, only])

  const errors = records.filter((r) => r.status >= 400).length
  const sorted = records.map((r) => r.timeToResponseMs).sort((a, b) => a - b)
  const p99 = sorted[Math.floor(sorted.length * 0.99)] ?? 0

  return (
    <Page wide>
      <PageHeader
        title="Trace"
        lead="Every S3 request this node answers, as it happens. Admin calls are left out."
        actions={
          <>
            <Button variant="outline" onClick={() => setPaused((p) => !p)}>
              {paused ? <PlayIcon data-icon="inline-start" /> : <PauseIcon data-icon="inline-start" />}
              {paused ? 'Resume' : 'Pause'}
            </Button>
            <Button variant="outline" onClick={clear}>
              <Trash2Icon data-icon="inline-start" />
              Clear
            </Button>
          </>
        }
      />
      {error != null && <Problem error={error} />}
      <div className="flex flex-wrap items-center gap-3">
        <div className="min-w-80 flex-1">
          <Search value={filter} onChange={setFilter} label="Filter by API, bucket, key, user or status" />
        </div>
        <NativeSelect aria-label="Show" value={only} onChange={(e) => setOnly(e.target.value as typeof only)}>
          <option value="all">All requests</option>
          <option value="errors">Errors only</option>
          <option value="slow">Slower than 100 ms</option>
        </NativeSelect>
        <p className="text-sm text-muted-foreground" aria-live="polite">
          {count(records.length)} kept, {count(errors)} failed, 99% answered within {p99.toFixed(1)} ms
          {skipped > 0 && `, ${count(skipped)} missed while the console fell behind`}
          {paused && ', paused'}
        </p>
      </div>
      {shown.length === 0 ? (
        <Empty className="border border-dashed">
          <EmptyHeader>
            <EmptyTitle>{records.length ? 'Nothing matches' : 'Waiting for requests'}</EmptyTitle>
            <EmptyDescription>{records.length ? 'Change the filter to see more.' : 'Requests appear here the moment the server answers them.'}</EmptyDescription>
          </EmptyHeader>
        </Empty>
      ) : (
        <RequestTable records={shown.slice(0, SHOWN)} time={(t) => t.slice(11, 23)} />
      )}
    </Page>
  )
}
