import { useQuery } from '@tanstack/react-query'
import type { Usage } from './api'
import { health, useClusterState, type Level } from './cluster'
import { bytes, plural } from './format'
import { manageHref } from './paths'
import { parse, sum } from './prom'
import { useSession } from './session'

export type Check = { level: Level; title: string; detail: string; href?: string }

type Queue = { waiting: Record<string, number>; parked: Record<string, number> }

const total = (r: Record<string, number> | undefined) => Object.values(r ?? {}).reduce((a, b) => a + b, 0)

/** What a load balancer sees: the status and text of `/_health` (writes) or `/_health/read`. */
async function probe(path: string) {
  const res = await fetch(path, { cache: 'no-store' })
  return { status: res.status, text: (await res.text()).trim() }
}

export function useChecks(every = 30000) {
  const { client } = useSession()
  const state = useClusterState(every)
  const usage = useQuery({ queryKey: ['usage'], queryFn: () => client.admin<Usage[]>('GET', 'usage'), refetchInterval: every })
  const queue = useQuery({ queryKey: ['queue'], queryFn: () => client.admin<Queue>('GET', 'queue'), refetchInterval: every })
  const metrics = useQuery({ queryKey: ['metrics-text'], queryFn: () => client.metrics(), refetchInterval: every })
  const endpoints = useQuery({ queryKey: ['health-endpoints'], queryFn: () => Promise.all([probe('/_health'), probe('/_health/read')]), refetchInterval: every })
  const queries = [state, usage, queue, metrics, endpoints]

  const checks: Check[] = []
  if (state.data) {
    const { pools, cluster } = state.data
    const h = health(pools, cluster)
    checks.push({ level: h.level, title: h.level === 'ok' ? 'Disks' : h.label, detail: h.text, href: '/pools' })
    for (const d of cluster.disks.filter((d) => !d.online)) checks.push({ level: 'fault', title: `Disk ${d.disk} is offline`, detail: d.error ?? 'It did not answer.', href: '/pools' })
    const lost = cluster.nodes.filter((n) => !n.reachable)
    checks.push(
      lost.length
        ? { level: 'fault', title: `${plural(lost.length, 'node')} out of reach`, detail: lost.map((n) => n.node).join(', '), href: '/pools' }
        : { level: 'ok', title: 'Nodes', detail: cluster.nodes.length ? `All ${plural(cluster.nodes.length, 'other node')} answer.` : 'A single node.' },
    )
    for (const p of pools) {
      const used = p.total_bytes ? 1 - (p.free_bytes ?? 0) / p.total_bytes : 0
      const detail = `${bytes(p.free_bytes)} free of ${bytes(p.total_bytes)}.`
      checks.push({ level: used > 0.95 ? 'fault' : used > 0.85 ? 'warn' : 'ok', title: `Pool ${p.pool} is ${(used * 100).toFixed(0)}% full`, detail, href: '/pools' })
      if (p.decommissioning) checks.push({ level: 'warn', title: `Pool ${p.pool} is being drained`, detail: `${plural(p.blobs, 'blob')} still to move.`, href: '/pools' })
    }
  }
  if (endpoints.data) {
    const [w, r] = endpoints.data
    const bad = [w, r].filter((e) => e.status !== 200)
    checks.push(
      bad.length
        ? { level: 'fault', title: 'Load balancers take this node out', detail: bad.map((e) => e.text).join(' ') }
        : { level: 'ok', title: 'Health endpoints', detail: '/_health and /_health/read answer 200: load balancers send this node reads and writes.' },
    )
  }
  if (queue.data) {
    const parked = total(queue.data.parked)
    const waiting = total(queue.data.waiting)
    checks.push(
      parked
        ? { level: 'fault', title: `${plural(parked, 'event record or replication job', 'event records and replication jobs')} set aside`, detail: 'Their target refused them for good.', href: '/queue' }
        : { level: 'ok', title: 'Queue', detail: waiting ? `${plural(waiting, 'job')} waiting for delivery, none set aside.` : 'Nothing waiting or set aside.', href: '/queue' },
    )
  }
  if (metrics.data) {
    const m = parse(metrics.data)
    const lost = sum(m, 'objelith_blobs_beyond_repair_total')
    checks.push(
      lost
        ? { level: 'fault', title: `${plural(lost, 'blob')} beyond repair`, detail: 'Healing found too few shards left to rebuild them. Restore them from a copy.', href: '/metrics' }
        : { level: 'ok', title: 'Data integrity', detail: `Healing found nothing beyond repair; it rebuilt ${plural(sum(m, 'objelith_shards_rebuilt_total'), 'shard')} since start.` },
    )
    const audit = sum(m, 'objelith_audit_dropped_total')
    if (audit) checks.push({ level: 'warn', title: `${plural(audit, 'audit record')} dropped`, detail: 'The audit webhook or bucket fell 10,000 records behind, or the bucket refused them.', href: '/settings' })
    const logs = sum(m, 'objelith_access_log_dropped_total')
    if (logs) checks.push({ level: 'warn', title: `${plural(logs, 'access log record')} dropped`, detail: 'A target bucket refused them, or 64 MiB were already waiting.' })
  }
  for (const u of usage.data ?? []) {
    if (u.quota && u.bytes / u.quota > 0.85)
      checks.push({ level: u.bytes >= u.quota ? 'fault' : 'warn', title: `${u.bucket} is at ${((u.bytes / u.quota) * 100).toFixed(0)}% of its quota`, detail: `${bytes(u.bytes)} of ${bytes(u.quota)}.`, href: manageHref(u.bucket, 'settings') })
  }
  const rank = { fault: 0, warn: 1, ok: 2 }
  checks.sort((a, b) => rank[a.level] - rank[b.level])
  return { checks, loading: queries.some((q) => q.isPending), error: queries.find((q) => q.error)?.error, at: Math.max(...queries.map((q) => q.dataUpdatedAt)), refetch: () => queries.forEach((q) => q.refetch()) }
}
