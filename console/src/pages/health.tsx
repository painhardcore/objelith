import { useEffect, useState } from 'react'
import { Link } from 'wouter'
import { ChevronRightIcon, CircleCheckIcon, DownloadIcon, ExternalLinkIcon, TriangleAlertIcon } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Progress } from '@/components/ui/progress'
import { Skeleton } from '@/components/ui/skeleton'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table'
import { NativeSelect, Section } from '@/components/kit'
import { Page, PageHeader } from '@/components/page'
import { Problem } from '@/components/problem'
import { Status } from '@/components/status'
import { useAction } from '@/lib/feedback'
import { useChecks, type Check } from '@/lib/health'
import { useSession } from '@/lib/session'
import { cn } from '@/lib/utils'

const LABEL = { ok: 'Healthy', warn: 'Needs attention', fault: 'Failing' }

function Row({ check }: { check: Check }) {
  const Icon = check.level === 'ok' ? CircleCheckIcon : TriangleAlertIcon
  const body = (
    <>
      <Icon className={cn('mt-0.5 size-4 shrink-0', { ok: 'text-ok', warn: 'text-warn', fault: 'text-destructive' }[check.level])} />
      <span className="flex flex-1 flex-col gap-0.5">
        <span className="font-medium">{check.title}</span>
        <span className="text-muted-foreground">{check.detail}</span>
      </span>
      {check.href && <ChevronRightIcon className="mt-0.5 size-4 text-muted-foreground" />}
    </>
  )
  return <li>{check.href ? <Link href={check.href} className="flex gap-3 px-4 py-3 text-sm hover:bg-muted/60">{body}</Link> : <div className="flex gap-3 px-4 py-3 text-sm">{body}</div>}</li>
}

/** `flamegraph` is null when no thread used the CPU. */
type Profile = { seconds: number; hz: number; samples: number; top: { function: string; self: number; total: number }[]; flamegraph: string | null }

const svgUrl = (svg: string) => URL.createObjectURL(new Blob([svg], { type: 'image/svg+xml' }))

function CpuProfile() {
  const { client } = useSession()
  const [seconds, setSeconds] = useState(10)
  const [p, setP] = useState<Profile | null>(null)
  const [elapsed, setElapsed] = useState(0)
  const record = useAction(() => client.admin<Profile>('POST', `profile/${seconds}`), { done: () => 'CPU profile recorded.' })
  useEffect(() => {
    if (!record.isPending) return
    const start = Date.now()
    const t = setInterval(() => setElapsed((Date.now() - start) / 1000), 250)
    return () => (clearInterval(t), setElapsed(0))
  }, [record.isPending])
  const pct = (n: number) => `${((n * 100) / Math.max(p?.samples ?? 1, 1)).toFixed(1)}%`
  const download = (svg: string) => {
    const a = document.createElement('a')
    a.href = svgUrl(svg)
    a.download = `objelith-profile-${location.hostname}-${new Date().toISOString().slice(0, 19).replaceAll(':', '')}.svg`
    a.click()
    setTimeout(URL.revokeObjectURL, 60_000, a.href)
  }
  return (
    <Section
      title="CPU profile"
      description={`Samples what each thread of this node is running, ${p?.hz ?? 99} times a second, to find what keeps the CPU busy. Record while the slow work is happening.`}
      actions={
        <form
          className="flex items-center gap-2"
          onSubmit={(e) => {
            e.preventDefault()
            record.mutate(undefined, { onSuccess: setP })
          }}
        >
          <NativeSelect aria-label="Record for" value={seconds} disabled={record.isPending} onChange={(e) => setSeconds(Number(e.target.value))}>
            <option value={5}>5 seconds</option>
            <option value={10}>10 seconds</option>
            <option value={30}>30 seconds</option>
          </NativeSelect>
          <Button type="submit" variant="outline" disabled={record.isPending}>
            {record.isPending ? 'Recording…' : p ? 'Record again' : 'Record'}
          </Button>
        </form>
      }
    >
      {record.isPending && <Progress value={Math.min(100, (elapsed * 100) / seconds)} aria-label="Recording" />}
      {p && !record.isPending && (
        <>
          <div className="flex flex-wrap items-center gap-2">
            <p className="mr-auto text-sm text-muted-foreground">
              {p.samples ? `${p.samples.toLocaleString()} samples over ${p.seconds} seconds.` : `No thread used the CPU in those ${p.seconds} seconds.`}
            </p>
            {p.flamegraph && (
              <>
                <Button
                  variant="outline"
                  size="sm"
                  onClick={() => {
                    const url = svgUrl(p.flamegraph!)
                    window.open(url, '_blank', 'noopener')
                    setTimeout(URL.revokeObjectURL, 60_000, url)
                  }}
                >
                  <ExternalLinkIcon data-icon="inline-start" />
                  Open flame graph
                </Button>
                <Button variant="outline" size="sm" onClick={() => download(p.flamegraph!)}>
                  <DownloadIcon data-icon="inline-start" />
                  Download
                </Button>
              </>
            )}
          </div>
          {p.top.length > 0 && (
            <div className="min-w-0 rounded-lg border">
              <Table className="table-fixed">
                <TableHeader>
                  <TableRow>
                    <TableHead>Busiest functions</TableHead>
                    <TableHead className="w-24 text-right">Itself</TableHead>
                    <TableHead className="w-28 text-right">With callees</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {p.top.slice(0, 15).map((f) => (
                    <TableRow key={f.function}>
                      <TableCell className="truncate font-mono text-xs" title={f.function}>
                        {f.function}
                      </TableCell>
                      <TableCell className="text-right">{pct(f.self)}</TableCell>
                      <TableCell className="text-right text-muted-foreground">{pct(f.total)}</TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
            </div>
          )}
        </>
      )}
    </Section>
  )
}

export default function Health() {
  const { client } = useSession()
  const { checks, loading, error, refetch, at } = useChecks(10000)
  const level = checks.find((c) => c.level === 'fault') ? 'fault' : checks.find((c) => c.level === 'warn') ? 'warn' : 'ok'
  // Everything an operator would be asked for when reporting a problem; secrets are already hidden by the server.
  const download = useAction(
    async () => {
      const get = (path: string) => client.admin('GET', path).catch((e: Error) => ({ error: e.message }))
      const probe = (path: string) => fetch(path, { cache: 'no-store' }).then(async (r) => ({ status: r.status, text: await r.text() }))
      const [config, pools, cluster, queue, usage, metrics, write, read] = await Promise.all([
        get('config'), get('pools'), get('cluster'), get('queue'), get('usage'),
        client.metrics().catch((e: Error) => e.message), probe('/_health'), probe('/_health/read'),
      ])
      const bundle = { taken: new Date().toISOString(), server: location.host, checks, health: { write, read }, config, pools, cluster, queue, usage, metrics }
      const a = document.createElement('a')
      a.href = URL.createObjectURL(new Blob([JSON.stringify(bundle, null, 2)], { type: 'application/json' }))
      a.download = `objelith-diagnostics-${location.hostname}-${bundle.taken.slice(0, 19).replaceAll(':', '')}.json`
      a.click()
      setTimeout(URL.revokeObjectURL, 60_000, a.href)
    },
    { done: () => 'Diagnostics downloaded.' },
  )
  return (
    <Page>
      <PageHeader
        title={<span className="flex items-center gap-3">Health {!loading && <Status level={level}>{LABEL[level]}</Status>}</span>}
        lead="Everything this node checks about the cluster, worst first. Refreshes every 10 seconds."
        actions={
          <Button variant="outline" disabled={download.isPending} onClick={() => download.mutate()}>
            <DownloadIcon /> Download diagnostics
          </Button>
        }
      />
      {error ? <Problem error={error} retry={refetch} /> : null}
      {loading ? (
        <Skeleton className="h-64 w-full" />
      ) : (
        <ul className="divide-y rounded-lg border bg-card" aria-label="Checks">
          {checks.map((c) => (
            <Row key={c.title} check={c} />
          ))}
        </ul>
      )}
      {!loading && <p className="text-xs text-muted-foreground">Checked at {new Date(at).toLocaleTimeString()}.</p>}
      <CpuProfile />
    </Page>
  )
}
