import { useState, type ReactNode } from 'react'
import { Progress } from '@/components/ui/progress'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table'
import { Bays, ShardSplit } from '@/components/bays'
import { Status } from '@/components/status'
import type { Disk, Pool } from '@/lib/api'
import { writeQuorum } from '@/lib/cluster'
import { bytes, count, duration, perSecond, plural } from '@/lib/format'
import { cn } from '@/lib/utils'

function summary(p: Pool) {
  const n = p.disks.length
  const readSpare = p.parity_shards - (n - p.online)
  const writeSpare = p.online - writeQuorum(p)
  return writeSpare < 0
    ? 'Too few disks online for writes.'
    : `${plural(Math.max(readSpare, 0), 'more disk')} can fail and reads go on; ${count(writeSpare)} and writes do.`
}

function Capacity({ p }: { p: Pool }) {
  const total = p.total_bytes ?? p.blob_bytes + (p.free_bytes ?? 0)
  const used = p.total_bytes != null ? Math.max(p.total_bytes - (p.free_bytes ?? p.total_bytes), 0) : p.blob_bytes
  const share = total ? used / total : 0
  return (
    <div className="flex flex-col gap-1.5">
      <div className="h-2 overflow-hidden rounded-full bg-muted" role="img" aria-label={`${Math.round(share * 100)}% used`}>
        <div className={cn('h-full rounded-full', share > 0.95 ? 'bg-destructive' : share > 0.85 ? 'bg-warn' : 'bg-data')} style={{ width: `${(share * 100).toFixed(2)}%` }} />
      </div>
      <p className="text-sm text-muted-foreground">
        {p.total_bytes != null && p.free_bytes != null && `${bytes(used)} of ${bytes(p.total_bytes)} used (${Math.round(share * 100)}%). `}
        {bytes(p.blob_bytes)} held in {plural(p.blobs, 'blob')}. {p.free_bytes == null ? 'Free space is measured every 30 s.' : `${bytes(p.free_bytes)} more fits.`}
      </p>
    </div>
  )
}

function Drain({ p, at }: { p: Pool; at: number }) {
  const [first, setFirst] = useState({ blobs: p.blobs, at })
  if (p.blobs > first.blobs) setFirst({ blobs: p.blobs, at })
  const moved = first.blobs - p.blobs
  const speed = moved / Math.max((at - first.at) / 1000, 1)
  const eta =
    p.removal === 'ready'
      ? 'Empty: restart every node without this pool to remove it.'
      : p.blobs === 0
        ? `Not removable yet: ${p.removal}.`
        : speed > 0
          ? `About ${duration(p.blobs / speed)} left at ${perSecond(speed)} blobs.`
          : 'Waiting for the leader to move blobs.'
  return (
    <div className="flex flex-col gap-1.5">
      <Progress value={first.blobs ? (moved / first.blobs) * 100 : 0} aria-label={`Pool ${p.pool} decommissioning`} />
      <p className="text-sm">
        {plural(p.blobs, 'blob')} ({bytes(p.blob_bytes)}) left; {count(moved)} moved since this page opened. {eta}
      </p>
    </div>
  )
}

export function DiskTable({ disks }: { disks: Disk[] }) {
  return (
    <Table>
      <TableHeader>
        <TableRow>
          <TableHead>Disk</TableHead>
          <TableHead>Node</TableHead>
          <TableHead>State</TableHead>
          <TableHead className="text-right">Free</TableHead>
          <TableHead className="text-right">Size</TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>
        {disks.map((d) => (
          <TableRow key={d.disk}>
            <TableCell className="font-mono text-xs">{d.disk.replace(/^https?:\/\/[^/]+/, '')}</TableCell>
            <TableCell>{d.node ?? 'This node'}</TableCell>
            <TableCell>{d.online ? <Status level="ok">Online</Status> : <Status level="fault">Offline</Status>}</TableCell>
            <TableCell className="text-right">
              {d.error ? (
                <span className="text-destructive" title={d.error}>
                  Not answering
                </span>
              ) : d.free_bytes != null ? (
                bytes(d.free_bytes)
              ) : d.online ? (
                'unknown'
              ) : (
                ''
              )}
            </TableCell>
            <TableCell className="text-right">{d.total_bytes != null ? bytes(d.total_bytes) : ''}</TableCell>
          </TableRow>
        ))}
      </TableBody>
    </Table>
  )
}

export function PoolCard({ pool: p, disks, at, detail = false, actions }: { pool: Pool; disks: Disk[]; at: number; detail?: boolean; actions?: ReactNode }) {
  const level = p.online < writeQuorum(p) ? 'fault' : p.online < disks.length ? 'warn' : 'ok'
  return (
    <article aria-labelledby={`pool-${p.pool}`} className="flex flex-col gap-4 rounded-lg border bg-card p-5">
      <header className="flex flex-wrap items-center gap-3">
        <h2 id={`pool-${p.pool}`} className="text-xl font-semibold">
          Pool {p.pool}
        </h2>
        <Status level={level}>{{ ok: 'Healthy', warn: 'Degraded', fault: 'Writes stopped' }[level]}</Status>
        {p.decommissioning && <Status level="drain">Decommissioning</Status>}
        <span className="flex items-center gap-2 text-sm text-muted-foreground">
          <ShardSplit data={p.data_shards} parity={p.parity_shards} />
          {p.data_shards} data + {p.parity_shards} parity over {plural(disks.length, 'disk')}
        </span>
        {actions && <div className="ml-auto">{actions}</div>}
      </header>
      <p className="text-sm text-muted-foreground">{summary(p)}</p>
      <div className="overflow-x-auto">
        <Bays disks={disks} />
      </div>
      <Capacity p={p} />
      {p.decommissioning && <Drain p={p} at={at} />}
      {detail && <DiskTable disks={disks} />}
    </article>
  )
}
