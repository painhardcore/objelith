import { useMemo, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { Link } from 'wouter'
import { DownloadIcon, RefreshCwIcon } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Empty, EmptyDescription, EmptyHeader, EmptyTitle } from '@/components/ui/empty'
import { Skeleton } from '@/components/ui/skeleton'
import { NativeSelect } from '@/components/kit'
import { Page, PageHeader } from '@/components/page'
import { Problem } from '@/components/problem'
import { RequestTable } from '@/components/requests'
import { Search } from '@/components/search'
import type { Client } from '@/lib/api'
import { useServerConfig } from '@/lib/bucket'
import { count } from '@/lib/format'
import { bucketHref } from '@/lib/paths'
import { matching, type Only, type RequestRecord } from '@/lib/requests'
import { useSession } from '@/lib/session'

const RANGES: [number, string][] = [
  [15 * 60, 'Last 15 minutes'],
  [3600, 'Last hour'],
  [6 * 3600, 'Last 6 hours'],
  [86400, 'Last 24 hours'],
  [7 * 86400, 'Last 7 days'],
]
const LIMIT = 20000
const SHOWN = 500
const NONE: RequestRecord[] = []

const when = new Intl.DateTimeFormat(undefined, { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23' })

/** The hourly folders, newest first, that can hold records from `from` on: objects are dated when their first record came, so the hour before too. */
function hours(from: number, to: number) {
  const out: string[] = []
  for (let t = to; t >= from - 3600_000; t -= 3600_000) {
    const d = new Date(t).toISOString()
    out.push(`${d.slice(0, 4)}/${d.slice(5, 7)}/${d.slice(8, 10)}/${d.slice(11, 13)}/`)
  }
  return out
}

async function load(client: Client, bucket: string, secs: number) {
  const to = Date.now()
  const from = to - secs * 1000
  const keys: string[] = []
  for (const prefix of hours(from, to)) {
    let token: string | null = null
    do {
      const page = await client.list(bucket, prefix, token)
      keys.push(...page.objects.map((o) => o.key))
      token = page.next
    } while (token)
  }
  keys.sort().reverse()
  const records: RequestRecord[] = []
  let read = 0
  // Newest objects first, a few at a time, until enough records came.
  while (read < keys.length && records.length < LIMIT) {
    const texts = await Promise.all(keys.slice(read, read + 6).map(async (k) => new TextDecoder().decode(await client.read(bucket, k, 8 << 20))))
    read += texts.length
    for (const line of texts.join('\n').split('\n')) {
      if (!line) continue
      const r: RequestRecord = JSON.parse(line)
      if (Date.parse(r.time) >= from) records.push(r)
    }
  }
  records.sort((a, b) => b.time.localeCompare(a.time))
  return { records, cut: read < keys.length || records.length > LIMIT }
}

export default function Audit() {
  const { client } = useSession()
  const cfg = useServerConfig()
  const bucket = cfg.data?.settings.find((s) => s.name === 'OBJELITH_AUDIT_BUCKET')?.value
  const [secs, setSecs] = useState(3600)
  const [filter, setFilter] = useState('')
  const [only, setOnly] = useState<Only>('all')
  const q = useQuery({ queryKey: ['audit', bucket, secs], queryFn: () => load(client, bucket!, secs), enabled: !!bucket })
  const records = q.data?.records ?? NONE
  const shown = useMemo(() => matching(records, filter, only), [records, filter, only])

  const download = () => {
    const a = document.createElement('a')
    a.href = URL.createObjectURL(new Blob([shown.map((r) => JSON.stringify(r) + '\n').join('')], { type: 'application/x-ndjson' }))
    a.download = `objelith-audit-${new Date().toISOString().slice(0, 19).replaceAll(':', '')}.ndjson`
    a.click()
    setTimeout(URL.revokeObjectURL, 60_000, a.href)
  }

  if (cfg.data && !bucket)
    return (
      <Page>
        <PageHeader title="Audit" lead="Who did what, request by request, kept as long as you choose." />
        <Empty className="border border-dashed">
          <EmptyHeader>
            <EmptyTitle>The audit log is not kept in a bucket</EmptyTitle>
            <EmptyDescription>
              Create a bucket for it, then start every node with <code>OBJELITH_AUDIT_BUCKET</code> set to its name. Each node writes its records there every minute; give the bucket a lifecycle rule to set how long
              they stay, and object lock to keep them from being changed.
            </EmptyDescription>
          </EmptyHeader>
        </Empty>
      </Page>
    )

  return (
    <Page wide>
      <PageHeader
        title="Audit"
        lead={
          <>
            Every S3 request, kept in{' '}
            {bucket ? (
              <Link className="text-data underline-offset-4 hover:underline" href={bucketHref(bucket, '')}>
                {bucket}
              </Link>
            ) : (
              'its bucket'
            )}
            . Records arrive there within a minute of the request.
          </>
        }
        actions={
          <>
            <Button variant="outline" disabled={q.isFetching} onClick={() => q.refetch()}>
              <RefreshCwIcon data-icon="inline-start" />
              Refresh
            </Button>
            <Button variant="outline" disabled={!shown.length} onClick={download}>
              <DownloadIcon data-icon="inline-start" />
              Download
            </Button>
          </>
        }
      />
      {q.error != null && <Problem error={q.error} retry={() => q.refetch()} />}
      <div className="flex flex-wrap items-center gap-3">
        <div className="min-w-80 flex-1">
          <Search value={filter} onChange={setFilter} label="Filter by API, bucket, key, user or status" />
        </div>
        <NativeSelect aria-label="Time range" value={secs} onChange={(e) => setSecs(Number(e.target.value))}>
          {RANGES.map(([s, l]) => (
            <option key={s} value={s}>
              {l}
            </option>
          ))}
        </NativeSelect>
        <NativeSelect aria-label="Show" value={only} onChange={(e) => setOnly(e.target.value as Only)}>
          <option value="all">All requests</option>
          <option value="errors">Errors only</option>
          <option value="slow">Slower than 100 ms</option>
        </NativeSelect>
        {q.data && (
          <p className="text-sm text-muted-foreground" aria-live="polite">
            {count(shown.length)} of {count(records.length)} requests
            {q.data.cut && `, the newest ${count(LIMIT)} only: choose a shorter range for older ones`}
            {shown.length > SHOWN && `; the first ${count(SHOWN)} shown, download them all`}
          </p>
        )}
      </div>
      {q.isPending ? (
        <Skeleton className="h-64 w-full" />
      ) : shown.length === 0 ? (
        <Empty className="border border-dashed">
          <EmptyHeader>
            <EmptyTitle>{records.length ? 'Nothing matches' : 'No requests in this range'}</EmptyTitle>
            <EmptyDescription>{records.length ? 'Change the filter to see more.' : 'Choose a longer range, or wait a minute for the latest records.'}</EmptyDescription>
          </EmptyHeader>
        </Empty>
      ) : (
        <RequestTable records={shown.slice(0, SHOWN)} time={(t) => when.format(new Date(t))} />
      )}
    </Page>
  )
}
