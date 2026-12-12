import { useState } from 'react'
import { Link } from 'wouter'
import { CopyIcon, GaugeIcon } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Spinner } from '@/components/ui/spinner'
import { Skeleton } from '@/components/ui/skeleton'
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip'
import { Facts, NativeSelect, Section } from '@/components/kit'
import { Page, PageHeader } from '@/components/page'
import { PoolCard } from '@/components/pool-card'
import { Problem } from '@/components/problem'
import type { Pool } from '@/lib/api'
import { poolDisks, useClusterState } from '@/lib/cluster'
import { useAction, useConfirm } from '@/lib/feedback'
import { byteRate, bytes, plural } from '@/lib/format'
import { bucketHref } from '@/lib/paths'
import { cn } from '@/lib/utils'
import { useSession } from '@/lib/session'

function DrainButton({ pool, others }: { pool: Pool; others: number }) {
  const { client } = useSession()
  const confirm = useConfirm()
  const start = useAction(() => client.admin('PUT', `pools/${pool.pool}/decommission`), { done: () => `Pool ${pool.pool} is being decommissioned.`, invalidate: [['cluster']] })
  const cancel = useAction(() => client.admin('DELETE', `pools/${pool.pool}/decommission`), { done: () => `Pool ${pool.pool} takes new blobs again.`, invalidate: [['cluster']] })

  if (pool.decommissioning)
    return (
      <Button variant="outline" disabled={cancel.isPending} onClick={() => cancel.mutate(undefined)}>
        Cancel decommission
      </Button>
    )
  const button = (
    <Button
      variant="destructive"
      disabled={others === 0 || start.isPending}
      onClick={async () => {
        const ok = await confirm({
          title: `Decommission pool ${pool.pool}?`,
          detail: `It takes no new blobs, and its ${plural(pool.blobs, 'blob')} move to the other pools.`,
          action: 'Decommission',
        })
        if (ok) start.mutate(undefined)
      }}
    >
      Decommission
    </Button>
  )
  if (others > 0) return button
  return (
    <Tooltip>
      <TooltipTrigger render={<span tabIndex={0} />}>{button}</TooltipTrigger>
      <TooltipContent>Another pool must take the blobs first</TooltipContent>
    </Tooltip>
  )
}

type Speed = { disk: string; write_bps: number | null; read_bps: number | null; error: string | null }

function SpeedTest() {
  const { client } = useSession()
  const confirm = useConfirm()
  const [mib, setMib] = useState(256)
  const test = useAction(() => client.admin<Speed[]>('POST', `speedtest/${mib}`), { done: () => 'Disk speed test finished.' })
  const rows = test.data ?? []
  const median = (k: 'write_bps' | 'read_bps') => {
    const v = rows.flatMap((r) => r[k] ?? []).sort((a, b) => a - b)
    return v[Math.floor(v.length / 2)] ?? 0
  }
  // A disk at under half the median speed holds back every write and read of its pool.
  const slow = (r: Speed, k: 'write_bps' | 'read_bps') => r[k] != null && r[k] < median(k) / 2
  const start = async () => {
    if (await confirm({ title: 'Test every disk?', detail: `Each disk in turn writes and reads back ${mib === 1024 ? '1 GiB' : `${mib} MiB`}, competing with requests while it runs.`, action: 'Test' })) test.mutate()
  }
  return (
    <Section
      title="Disk speed"
      description={
        <>
          How fast each disk writes and reads, one disk at a time. For the cluster's S3 throughput, point{' '}
          <a className="text-data underline underline-offset-4" href="https://github.com/minio/warp" target="_blank" rel="noreferrer">
            warp
          </a>{' '}
          at it.
        </>
      }
    >
      <div className="flex flex-wrap items-center gap-2">
        <NativeSelect aria-label="Test file size" value={mib} disabled={test.isPending} onChange={(e) => setMib(Number(e.target.value))}>
          <option value={64}>64 MiB per disk, quick</option>
          <option value={256}>256 MiB per disk</option>
          <option value={1024}>1 GiB per disk, past disk caches</option>
        </NativeSelect>
        <Button variant="outline" disabled={test.isPending} onClick={start}>
          <GaugeIcon data-icon="inline-start" />
          {test.isPending ? 'Testing…' : rows.length ? 'Test again' : 'Test disk speed'}
        </Button>
      </div>
      {rows.length > 0 && (
        <table className="w-full text-sm" aria-label="Disk speeds">
          <thead className="border-b text-left text-muted-foreground">
            <tr className="h-9 [&>th]:font-medium">
              <th>Disk</th>
              <th className="text-right">Write</th>
              <th className="text-right">Read</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((r) => (
              <tr key={r.disk} className="h-9 border-b last:border-0">
                <td className="font-mono text-xs">{r.disk}</td>
                {r.error ? (
                  <td colSpan={2} className="text-right text-destructive">
                    {r.error}
                  </td>
                ) : (
                  <>
                    <td className={cn('text-right tabular-nums', slow(r, 'write_bps') && 'text-warn')}>{byteRate(r.write_bps!)}</td>
                    <td className={cn('text-right tabular-nums', slow(r, 'read_bps') && 'text-warn')}>{byteRate(r.read_bps!)}</td>
                  </>
                )}
              </tr>
            ))}
          </tbody>
        </table>
      )}
      {rows.some((r) => slow(r, 'write_bps') || slow(r, 'read_bps')) && <p className="text-sm text-warn">Disks marked run at under half the others' speed and slow down their whole pool.</p>}
    </Section>
  )
}

type Duplicates = {
  versions: number
  bytes: number
  duplicate_versions: number
  duplicate_bytes: number
  groups: number
  largest: { copies: number; size: number; saving: number; examples: { bucket: string; key: string; version_id: string }[] }[]
  not_counted: { versions: number; bytes: number }
  partial: boolean
  read?: { versions: number; bytes: number }
}

function DuplicateData() {
  const { client } = useSession()
  const scan = useAction((exact: boolean) => client.admin<Duplicates>('GET', exact ? 'duplicates/exact' : 'duplicates'))
  const d = scan.data
  return (
    <Section
      title="Duplicate data"
      description="Object versions with the same ETag and size almost surely hold the same bytes. Counting reads every version's record, not the data. A multipart upload's ETag depends on how it was split, so counting exactly also reads the multipart uploads that share their size with another version."
    >
      <div className="flex gap-2">
        <Button variant="outline" disabled={scan.isPending} onClick={() => scan.mutate(false)}>
          {scan.isPending && scan.variables === false ? <Spinner data-icon="inline-start" /> : <CopyIcon data-icon="inline-start" />}
          {scan.isPending && scan.variables === false ? 'Counting…' : d ? 'Count again' : 'Count duplicates'}
        </Button>
        <Button variant="outline" disabled={scan.isPending} onClick={() => scan.mutate(true)}>
          {scan.isPending && scan.variables ? <Spinner data-icon="inline-start" /> : <CopyIcon data-icon="inline-start" />}
          {scan.isPending && scan.variables ? 'Reading…' : 'Count exactly'}
        </Button>
      </div>
      {d && (
        <>
          <Facts
            items={[
              ['Stored more than once', d.duplicate_bytes ? `${bytes(d.duplicate_bytes)}, ${((d.duplicate_bytes / d.bytes) * 100).toFixed(1)}% of ${bytes(d.bytes)}` : `Nothing, in ${bytes(d.bytes)}`],
              ['Extra copies', `${plural(d.duplicate_versions, 'version')} in ${plural(d.groups, 'group')} of identical ones`],
              ['Not counted', `${plural(d.not_counted.versions, 'version')}, ${bytes(d.not_counted.bytes)}: stored inline, tiered or encrypted`],
              ...(d.read ? [['Read to compare', `${plural(d.read.versions, 'multipart upload')}, ${bytes(d.read.bytes)}`] as [string, string]] : []),
            ]}
          />
          {d.partial && <p className="text-sm text-warn">More than 10 million distinct objects: the count covers the first 10 million.</p>}
          {d.largest.length > 0 && (
            <table className="w-full text-sm" aria-label="Largest groups of identical versions">
              <thead className="border-b text-left text-muted-foreground">
                <tr className="h-9 [&>th]:font-medium">
                  <th>Copies of</th>
                  <th className="text-right">Copies</th>
                  <th className="text-right">Size</th>
                  <th className="text-right">Stored more than once</th>
                </tr>
              </thead>
              <tbody>
                {d.largest.map((g, i) => (
                  <tr key={i} className="border-b align-top last:border-0">
                    <td className="py-2">
                      {g.examples.map((e) => (
                        <div key={`${e.bucket}/${e.key}/${e.version_id}`} className="truncate font-mono text-xs">
                          <Link className="underline underline-offset-4" href={bucketHref(e.bucket, e.key.slice(0, e.key.lastIndexOf('/') + 1))}>
                            {e.bucket}/{e.key}
                          </Link>
                        </div>
                      ))}
                      {g.copies > g.examples.length && <div className="text-xs text-muted-foreground">and {g.copies - g.examples.length} more</div>}
                    </td>
                    <td className="py-2 text-right tabular-nums">{g.copies}</td>
                    <td className="py-2 text-right tabular-nums">{bytes(g.size)}</td>
                    <td className="py-2 text-right tabular-nums">{bytes(g.saving)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </>
      )}
    </Section>
  )
}

export default function Pools() {
  const { data, error, refetch } = useClusterState(5000)
  return (
    <Page>
      <PageHeader title="Pools" lead="Decommission a pool to move its blobs to the others before it leaves the cluster. Progress updates every 5 s." />
      {error ? (
        <Problem error={error} retry={() => refetch()} />
      ) : !data ? (
        <Skeleton className="h-72 w-full" />
      ) : (
        <div className="flex flex-col gap-4">
          {data.pools.map((p) => (
            <PoolCard
              key={p.pool}
              pool={p}
              disks={poolDisks(p, data.diskInfo)}
              at={data.at}
              detail
              actions={<DrainButton pool={p} others={data.pools.filter((o) => o !== p && !o.decommissioning).length} />}
            />
          ))}
        </div>
      )}
      <SpeedTest />
      <DuplicateData />
    </Page>
  )
}
