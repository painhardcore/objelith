import { Link } from 'wouter'
import { ChevronRightIcon, TriangleAlertIcon } from 'lucide-react'
import { Skeleton } from '@/components/ui/skeleton'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table'
import { LineChart } from '@/components/line-chart'
import { MissingNodes } from '@/components/node-picker'
import { Page } from '@/components/page'
import { PoolCard } from '@/components/pool-card'
import { Problem } from '@/components/problem'
import { RestartButton } from '@/components/restart-button'
import { Status } from '@/components/status'
import { ALL_NODES, health, poolDisks, useClusterState } from '@/lib/cluster'
import { byteRate, bytes, count, date, duration, host, perSecond, plural, seconds } from '@/lib/format'
import { useChecks } from '@/lib/health'
import { EVERY, useLive } from '@/lib/metrics'
import { sum } from '@/lib/prom'
import { cn } from '@/lib/utils'

const TONE = { ok: 'text-ok', warn: 'text-warn', fault: 'text-destructive' }

function Behind({ applied, leader }: { applied?: number; leader?: number }) {
  if (applied == null || leader == null) return 'Unknown'
  return applied >= leader ? 'Up to date' : <Status level="warn">{plural(leader - applied, 'entry', 'entries')} behind</Status>
}

function Hero() {
  const { data, error, refetch } = useClusterState(10000)
  if (error) return <Problem error={error} retry={() => refetch()} />
  if (!data)
    return (
      <div className="flex flex-col gap-3">
        <Skeleton className="h-5 w-24" />
        <Skeleton className="h-10 w-2/3" />
        <Skeleton className="h-40 w-full" />
      </div>
    )
  const { pools, cluster, diskInfo, at } = data
  const hl = health(pools, cluster)
  const unreachable = cluster.nodes.filter((n) => !n.reachable).length
  const lead = !cluster.nodes.length
    ? 'One node serves everything.'
    : cluster.leads
      ? 'This node leads the cluster.'
      : cluster.leader
        ? `${host(cluster.leader)} leads the cluster; this one follows.`
        : 'No node leads the cluster at the moment; an election is under way.'
  const leader = cluster.leads ? cluster.status.applied : cluster.nodes.find((n) => n.leader)?.status?.applied
  const local = cluster.disks.filter((d) => d.node == null)

  return (
    <>
      <header className="flex flex-col gap-2">
        <p className={cn('flex items-center gap-2 font-medium', TONE[hl.level])}>
          <span aria-hidden="true" className="size-2.5 rounded-full bg-current" />
          {hl.label}
        </p>
        <h1 className="max-w-[24ch] text-4xl font-semibold tracking-tight text-balance md:text-5xl">{hl.text}</h1>
        <p className="text-muted-foreground">
          {lead}
          {unreachable ? ` ${plural(unreachable, 'node')} did not answer the last Raft message.` : ''}
        </p>
      </header>
      <section aria-label="Pools" className="flex flex-col gap-4">
        {pools.map((p) => (
          <PoolCard key={p.pool} pool={p} disks={poolDisks(p, diskInfo)} at={at} />
        ))}
      </section>
      {cluster.nodes.length > 0 && (
        <section aria-labelledby="nodes-title" className="flex flex-col gap-3">
          <div>
            <h2 id="nodes-title" className="text-xl font-semibold">
              Nodes
            </h2>
            <p className="text-sm text-muted-foreground">As this node sees them. Only the leader knows every link.</p>
          </div>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Node</TableHead>
                <TableHead>Role</TableHead>
                <TableHead>Version</TableHead>
                <TableHead>Started</TableHead>
                <TableHead className="text-right">Disks online</TableHead>
                <TableHead>Metadata</TableHead>
                <TableHead>Raft link</TableHead>
                <TableHead className="sr-only">Actions</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              <TableRow>
                <TableCell className="font-medium">{location.host} (this node)</TableCell>
                <TableCell>{cluster.leads ? <Status level="lead">Leader</Status> : 'Follower'}</TableCell>
                <TableCell>{cluster.status.version}</TableCell>
                <TableCell>{date(cluster.status.started)}</TableCell>
                <TableCell className="text-right">
                  {local.filter((d) => d.online).length} of {local.length}
                </TableCell>
                <TableCell>
                  <Behind applied={cluster.status.applied} leader={leader} />
                </TableCell>
                <TableCell className="text-muted-foreground">Not applicable</TableCell>
                <TableCell className="text-right">
                  <RestartButton />
                </TableCell>
              </TableRow>
              {cluster.nodes.map((n) => {
                const disks = cluster.disks.filter((d) => d.node === n.node)
                return (
                  <TableRow key={n.node}>
                    <TableCell className="font-medium">{host(n.node)}</TableCell>
                    <TableCell>{n.leader ? <Status level="lead">Leader</Status> : 'Follower'}</TableCell>
                    <TableCell>{n.status?.version ?? 'Unknown'}</TableCell>
                    <TableCell>{n.status ? date(n.status.started) : 'Unknown'}</TableCell>
                    <TableCell className="text-right">
                      {disks.filter((d) => d.online).length} of {disks.length}
                    </TableCell>
                    <TableCell>
                      <Behind applied={n.status?.applied} leader={leader} />
                    </TableCell>
                    <TableCell>{n.reachable ? <Status level="ok">Answered</Status> : <Status level="fault">No answer</Status>}</TableCell>
                    <TableCell className="text-right">{n.status && <RestartButton node={n.node} />}</TableCell>
                  </TableRow>
                )
              })}
            </TableBody>
          </Table>
        </section>
      )}
    </>
  )
}

function Live() {
  const live = useLive(ALL_NODES)
  const m = live.last
  const g = (name: string) => (m ? sum(m, name) : 0)
  const batches = g('objelith_commit_batches_total')
  const beyond = g('objelith_blobs_beyond_repair_total')
  const parked = g('objelith_events_parked')
  const facts: [string, string, string?, string?][] = m
    ? [
        ['This node up for', duration(g('objelith_uptime_seconds'))],
        ['Memory', bytes(g('objelith_resident_memory_bytes'))],
        ['Buckets', count(g('objelith_buckets'))],
        ['Object versions', count(g('objelith_bucket_objects'))],
        ['Stored', bytes(g('objelith_bucket_usage_bytes'))],
        ['Events waiting', count(g('objelith_events_queued'))],
        ['Events set aside', count(parked), parked ? 'text-warn' : undefined, parked ? 'Event records and replication jobs their target refused for good. List, retry or drop them on the Queue page.' : undefined],
        ['Changes per log fsync', batches ? (g('objelith_commit_ops_total') / batches).toFixed(1) : 'none yet'],
        ['Shards rebuilt', count(g('objelith_shards_rebuilt_total'))],
        ['Blobs beyond repair', count(beyond), beyond ? 'text-destructive' : undefined],
        ['Scrubs', count(g('objelith_scrubs_total'))],
      ]
    : []

  return (
    <section aria-labelledby="live-title" className="flex flex-col gap-4">
      <div>
        <h2 id="live-title" className="text-xl font-semibold">
          Live
        </h2>
        <p className="text-sm text-muted-foreground">Traffic through every node, sampled every {EVERY / 1000} s, without the console's own admin requests.</p>
      </div>
      {live.error != null && <Problem error={live.error} />}
      <MissingNodes nodes={live.missing} />
      <div className="grid gap-4 lg:grid-cols-2">
        <LineChart title="S3 requests" fmt={perSecond} names={['Requests']} series={live.requests} every={EVERY} />
        <LineChart title="Throughput" fmt={byteRate} names={['In', 'Out']} series={live.bytes} every={EVERY} />
        <LineChart title="Errors" fmt={perSecond} names={['4xx', '5xx']} series={live.errors} every={EVERY} />
        <LineChart title="Time to first byte" fmt={seconds} names={['Median', '99th percentile']} series={live.latency} every={EVERY} />
      </div>
      <div className="overflow-hidden rounded-lg border bg-card">
        <dl className="-mr-px -mb-px grid grid-cols-2 sm:grid-cols-3 lg:grid-cols-4">
        {facts.map(([term, value, tone, title]) => (
          <div key={term} className="flex flex-col gap-0.5 border-r border-b px-4 py-3">
            <dt className="text-sm text-muted-foreground">{term}</dt>
            <dd className={cn('font-heading text-xl font-semibold', tone)} title={title}>
              {value}
            </dd>
          </div>
        ))}
        </dl>
      </div>
    </section>
  )
}

function Attention() {
  const items = useChecks().checks.filter((c) => c.level !== 'ok')
  if (!items.length) return null
  return (
    <section aria-labelledby="attention-title" className="flex flex-col gap-3">
      <h2 id="attention-title" className="text-xl font-semibold">
        Needs attention
      </h2>
      <ul className="divide-y rounded-lg border bg-card">
        {items.map((i) => (
          <li key={i.title}>
            <Link href={i.href ?? '/health'} className="flex items-center gap-3 px-4 py-3 text-sm hover:bg-muted/60">
              <TriangleAlertIcon className={cn('size-4 shrink-0', i.level === 'fault' ? 'text-destructive' : 'text-warn')} />
              <span className="flex-1">{i.title}</span>
              <ChevronRightIcon className="size-4 text-muted-foreground" />
            </Link>
          </li>
        ))}
      </ul>
    </section>
  )
}

export default function Overview() {
  return (
    <Page>
      <Hero />
      <Attention />
      <Live />
    </Page>
  )
}
