import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { PauseIcon, PlayIcon, PlusIcon, SquareIcon, Trash2Icon } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Checkbox } from '@/components/ui/checkbox'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '@/components/ui/dialog'
import { Empty, EmptyDescription, EmptyHeader, EmptyTitle } from '@/components/ui/empty'
import { Field, FieldDescription, FieldLabel } from '@/components/ui/field'
import { Input } from '@/components/ui/input'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table'
import { NativeSelect, Section } from '@/components/kit'
import { Page, PageHeader } from '@/components/page'
import { Problem } from '@/components/problem'
import { Status } from '@/components/status'
import { useAction, useConfirm } from '@/lib/feedback'
import { bytes, count, plural, dateTime } from '@/lib/format'
import { useSession } from '@/lib/session'

type State = 'running' | 'paused' | 'done' | 'failed' | 'cancelled'
type Versions = 'current' | 'noncurrent' | 'all'
type Job = {
  id: string
  action: 'expire' | 'rotate'
  bucket: string
  filter: { prefix: string; versions: Versions; before: number | null; after: number | null; tags: [string, string][]; min_size: number | null; max_size: number | null; delete_markers: boolean }
  to: string | null
  dry_run: boolean
  state: State
  error: string | null
  created: number
  finished: number | null
  progress: { scanned: number; matched: number; bytes: number; done: number; skipped: number; failed: number; last_error: string | null }
}

const STATE: Record<State, [string, 'ok' | 'warn' | 'off' | 'fault' | 'drain']> = {
  running: ['Running', 'drain'],
  paused: ['Paused', 'warn'],
  done: ['Done', 'ok'],
  failed: ['Failed', 'fault'],
  cancelled: ['Cancelled', 'off'],
}
const VERSIONS: Record<Versions, string> = { current: 'Current versions', noncurrent: 'Noncurrent versions', all: 'Every version' }
const day = (ms: number) => new Date(ms).toISOString().slice(0, 10)

function describe(j: Job) {
  const f = j.filter
  const parts = [`${VERSIONS[f.versions]}${f.delete_markers ? ' and delete markers' : ''} ${f.prefix ? `under ${f.prefix}` : `in ${j.bucket}`}`]
  if (f.before) parts.push(`modified before ${day(f.before)}`)
  if (f.after) parts.push(`modified from ${day(f.after)}`)
  if (f.tags.length) parts.push(`tagged ${f.tags.map(([k, v]) => `${k}=${v}`).join(', ')}`)
  if (f.min_size != null) parts.push(`at least ${bytes(f.min_size)}`)
  if (f.max_size != null) parts.push(`at most ${bytes(f.max_size)}`)
  return parts.join(', ')
}

function what(j: Job) {
  const which = describe(j).replace(/^./, (c) => c.toLowerCase())
  const s = j.action === 'expire' ? `delete ${which}` : `re-wrap the keys of ${which} with ${j.to === 'sse-s3' ? 'the SSE-S3 key' : `KMS key ${j.to?.slice(4)}`}`
  return j.dry_run ? `Count only: ${s}` : s.replace(/^./, (c) => c.toUpperCase())
}

function progressText(j: Job) {
  const p = j.progress
  const did = j.dry_run ? 'would change' : j.action === 'expire' ? 'deleted' : 're-wrapped'
  return [`${count(p.done)} ${did} of ${plural(p.matched, 'match', 'matches')} (${bytes(p.bytes)})`, `${plural(p.scanned, 'version')} looked at${p.skipped ? `, ${count(p.skipped)} left as they were` : ''}${p.failed ? `, ${count(p.failed)} failed` : ''}`]
}

export default function JobsPage() {
  const { client } = useSession()
  const confirm = useConfirm()
  const [adding, setAdding] = useState(false)
  const q = useQuery({ queryKey: ['jobs'], queryFn: () => client.admin<Job[]>('GET', 'jobs'), refetchInterval: (q) => (q.state.data?.some((j) => j.state === 'running') ? 1000 : 10000) })
  const act = useAction(({ id, action }: { id: string; action: 'pause' | 'resume' | 'cancel' | 'remove' }) => (action === 'remove' ? client.admin('DELETE', `jobs/${id}`) : client.admin('POST', `jobs/${id}/${action}`)), {
    done: ({ id, action }) => `${{ pause: 'Paused', resume: 'Resumed', cancel: 'Cancelled', remove: 'Removed' }[action]} ${id}.`,
    invalidate: [['jobs']],
  })
  return (
    <Page>
      <PageHeader
        title="Batch jobs"
        lead="Delete, or re-wrap the encryption keys of, every object version a filter picks. Jobs run on the leader a thousand versions at a time and pick up where they stopped after a restart."
        actions={
          <Button onClick={() => setAdding(true)}>
            <PlusIcon data-icon="inline-start" />
            New job
          </Button>
        }
      />
      {q.error && <Problem error={q.error} retry={() => q.refetch()} />}
      <Section title="Jobs" description="Newest first. Finished jobs stay until you remove them.">
        {q.data && q.data.length === 0 ? (
          <Empty>
            <EmptyHeader>
              <EmptyTitle>No batch jobs</EmptyTitle>
              <EmptyDescription>Start one to clear out old data in bulk, or to move encrypted objects to another key.</EmptyDescription>
            </EmptyHeader>
          </Empty>
        ) : (
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Job</TableHead>
                <TableHead>What it does</TableHead>
                <TableHead>Progress</TableHead>
                <TableHead>State</TableHead>
                <TableHead className="w-28">
                  <span className="sr-only">Actions</span>
                </TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {q.data?.map((j) => {
                const [line, detail] = progressText(j)
                const error = j.error ?? j.progress.last_error
                return (
                  <TableRow key={j.id}>
                    <TableCell>
                      <span className="block font-mono text-xs">{j.id}</span>
                      <span className="text-xs text-muted-foreground">{dateTime(j.created)}</span>
                    </TableCell>
                    <TableCell className="max-w-md whitespace-normal">{what(j)}</TableCell>
                    <TableCell className="whitespace-normal">
                      <span className="block tabular-nums">{line}</span>
                      <span className="text-xs text-muted-foreground tabular-nums">{detail}</span>
                      {error && <span className="block text-xs text-destructive">{error}</span>}
                    </TableCell>
                    <TableCell>
                      <Status level={STATE[j.state][1]}>{STATE[j.state][0]}</Status>
                    </TableCell>
                    <TableCell className="text-right">
                      {j.state === 'running' && (
                        <Button variant="ghost" size="icon-sm" aria-label={`Pause ${j.id}`} disabled={act.isPending} onClick={() => act.mutate({ id: j.id, action: 'pause' })}>
                          <PauseIcon />
                        </Button>
                      )}
                      {(j.state === 'paused' || j.state === 'failed') && (
                        <Button variant="ghost" size="icon-sm" aria-label={`Resume ${j.id}`} disabled={act.isPending} onClick={() => act.mutate({ id: j.id, action: 'resume' })}>
                          <PlayIcon />
                        </Button>
                      )}
                      {(j.state === 'running' || j.state === 'paused') && (
                        <Button
                          variant="ghost"
                          size="icon-sm"
                          aria-label={`Cancel ${j.id}`}
                          disabled={act.isPending}
                          onClick={async () => (await confirm({ title: `Cancel ${j.id}?`, detail: 'What it already changed stays changed.', action: 'Cancel job' })) && act.mutate({ id: j.id, action: 'cancel' })}
                        >
                          <SquareIcon />
                        </Button>
                      )}
                      {j.state !== 'running' && (
                        <Button variant="ghost" size="icon-sm" aria-label={`Remove ${j.id}`} disabled={act.isPending} onClick={() => act.mutate({ id: j.id, action: 'remove' })}>
                          <Trash2Icon />
                        </Button>
                      )}
                    </TableCell>
                  </TableRow>
                )
              })}
            </TableBody>
          </Table>
        )}
      </Section>
      {adding && <NewJob onClose={() => setAdding(false)} />}
    </Page>
  )
}

type Draft = { action: 'expire' | 'rotate'; bucket: string; prefix: string; versions: Versions; older: string; newer: string; tag: string; min: string; max: string; markers: boolean; kms: string; dryRun: boolean }

function NewJob({ onClose }: { onClose: () => void }) {
  const { client } = useSession()
  const buckets = useQuery({ queryKey: ['buckets'], queryFn: () => client.buckets() }).data ?? []
  const [d, setD] = useState<Draft>({ action: 'expire', bucket: '', prefix: '', versions: 'current', older: '', newer: '', tag: '', min: '', max: '', markers: false, kms: '', dryRun: true })
  const set = (p: Partial<Draft>) => setD({ ...d, ...p })
  const bucket = d.bucket
  const num = (s: string) => (s.trim() ? Number(s) : undefined)
  const [tagKey = '', ...tagValue] = d.tag.split('=')
  const start = useAction(
    () =>
      client.admin('POST', 'jobs', {
        action: d.action,
        bucket,
        prefix: d.prefix,
        versions: d.versions,
        older_than_days: num(d.older),
        newer_than_days: num(d.newer),
        tags: d.tag.trim() ? { [tagKey.trim()]: tagValue.join('=').trim() } : undefined,
        min_size: num(d.min),
        max_size: num(d.max),
        delete_markers: d.action === 'expire' && d.markers,
        to: d.action === 'rotate' ? (d.kms.trim() ? `kms:${d.kms.trim()}` : 'sse-s3') : undefined,
        dry_run: d.dryRun,
      }),
    { done: () => (d.dryRun ? 'Started counting.' : 'Started the job.'), invalidate: [['jobs']] },
  )
  return (
    <Dialog open onOpenChange={(o) => !o && onClose()}>
      <DialogContent className="sm:max-w-lg">
        <form
          className="flex flex-col gap-5"
          onSubmit={(e) => {
            e.preventDefault()
            start.mutate(undefined, { onSuccess: onClose })
          }}
        >
          <DialogHeader>
            <DialogTitle>New batch job</DialogTitle>
            <DialogDescription>Try it as a count first: a count changes nothing and shows how much the filter picks.</DialogDescription>
          </DialogHeader>
          <div className="flex gap-3">
            <Field>
              <FieldLabel htmlFor="job-action">Do</FieldLabel>
              <NativeSelect id="job-action" value={d.action} onChange={(e) => set({ action: e.target.value as Draft['action'], versions: e.target.value === 'rotate' ? 'all' : 'current' })}>
                <option value="expire">Delete</option>
                <option value="rotate">Re-wrap encryption keys</option>
              </NativeSelect>
            </Field>
            <Field>
              <FieldLabel htmlFor="job-bucket">Bucket</FieldLabel>
              <NativeSelect id="job-bucket" value={bucket} onChange={(e) => set({ bucket: e.target.value })}>
                <option value="" disabled>
                  Choose a bucket
                </option>
                {buckets.map((b) => (
                  <option key={b.name} value={b.name}>
                    {b.name}
                  </option>
                ))}
              </NativeSelect>
            </Field>
          </div>
          <div className="flex gap-3">
            <Field>
              <FieldLabel htmlFor="job-prefix">Objects under</FieldLabel>
              <Input id="job-prefix" placeholder="Every object" value={d.prefix} onChange={(e) => set({ prefix: e.target.value })} />
            </Field>
            <Field>
              <FieldLabel htmlFor="job-versions">Versions</FieldLabel>
              <NativeSelect id="job-versions" value={d.versions} onChange={(e) => set({ versions: e.target.value as Versions })}>
                {Object.entries(VERSIONS).map(([v, label]) => (
                  <option key={v} value={v}>
                    {label}
                  </option>
                ))}
              </NativeSelect>
            </Field>
          </div>
          {d.action === 'expire' && (
            <FieldDescription>
              {d.versions === 'current' ? 'Current versions are deleted as a DELETE request does: a versioned bucket keeps them as noncurrent behind a delete marker.' : 'These versions are deleted for good.'}
            </FieldDescription>
          )}
          <div className="flex gap-3">
            <Field>
              <FieldLabel htmlFor="job-older">Older than, days</FieldLabel>
              <Input id="job-older" type="number" min={0} placeholder="Any age" value={d.older} onChange={(e) => set({ older: e.target.value })} />
            </Field>
            <Field>
              <FieldLabel htmlFor="job-newer">Newer than, days</FieldLabel>
              <Input id="job-newer" type="number" min={0} placeholder="Any age" value={d.newer} onChange={(e) => set({ newer: e.target.value })} />
            </Field>
          </div>
          <div className="flex gap-3">
            <Field>
              <FieldLabel htmlFor="job-min">At least, bytes</FieldLabel>
              <Input id="job-min" type="number" min={0} placeholder="Any size" value={d.min} onChange={(e) => set({ min: e.target.value })} />
            </Field>
            <Field>
              <FieldLabel htmlFor="job-max">At most, bytes</FieldLabel>
              <Input id="job-max" type="number" min={0} placeholder="Any size" value={d.max} onChange={(e) => set({ max: e.target.value })} />
            </Field>
          </div>
          <Field>
            <FieldLabel htmlFor="job-tag">Tagged</FieldLabel>
            <Input id="job-tag" placeholder="key=value, or empty for any" value={d.tag} onChange={(e) => set({ tag: e.target.value })} />
          </Field>
          {d.action === 'rotate' ? (
            <Field>
              <FieldLabel htmlFor="job-kms">Wrap with KMS key</FieldLabel>
              <Input id="job-kms" placeholder="Empty for the SSE-S3 key" value={d.kms} onChange={(e) => set({ kms: e.target.value })} />
              <FieldDescription>SSE-S3 and SSE-KMS objects keep their data; only the key protecting it changes. Unencrypted and SSE-C objects are left as they are.</FieldDescription>
            </Field>
          ) : (
            <Field orientation="horizontal">
              <Checkbox id="job-markers" checked={d.markers} onCheckedChange={(v) => set({ markers: v === true })} />
              <FieldLabel htmlFor="job-markers" className="font-normal">
                Delete matching delete markers too
              </FieldLabel>
            </Field>
          )}
          <Field orientation="horizontal">
            <Checkbox id="job-dry" checked={d.dryRun} onCheckedChange={(v) => set({ dryRun: v === true })} />
            <FieldLabel htmlFor="job-dry" className="font-normal">
              Only count what it would change
            </FieldLabel>
          </Field>
          <DialogFooter>
            <Button type="submit" variant={d.dryRun || d.action === 'rotate' ? 'default' : 'destructive'} disabled={start.isPending || !bucket}>
              {d.dryRun ? 'Count' : d.action === 'expire' ? 'Start deleting' : 'Start re-wrapping'}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  )
}
