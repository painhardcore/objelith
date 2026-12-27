import { useState, type ReactNode } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { Link } from 'wouter'
import { PencilIcon, PlusIcon, Trash2Icon } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Checkbox } from '@/components/ui/checkbox'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '@/components/ui/dialog'
import { Empty, EmptyDescription, EmptyHeader, EmptyTitle } from '@/components/ui/empty'
import { Field, FieldDescription, FieldLabel } from '@/components/ui/field'
import { Input } from '@/components/ui/input'
import { Switch } from '@/components/ui/switch'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table'
import { Loading, NativeSelect, RawEditor, Section } from '@/components/kit'
import { Status } from '@/components/status'
import { bucketPath, type BucketSub } from '@/lib/api'
import {
  EVENT_TYPES,
  INVENTORY_FIELDS,
  configKey,
  inventories,
  inventoryXml,
  events,
  eventsXml,
  lifecycle,
  lifecycleXml,
  replication,
  replicationXml,
  useBucketConfig,
  useRemoteBuckets,
  useRemoteWarning,
  useServerConfig,
  versioning,
  type EventRule,
  type InventoryRule,
  type LifecycleRule,
  type ReplicationRule,
} from '@/lib/bucket'
import { notify, useAction, useConfirm } from '@/lib/feedback'
import { plural } from '@/lib/format'
import { useMay } from '@/lib/may'
import { useSession } from '@/lib/session'

const newId = () => crypto.randomUUID().slice(0, 8)

function useRules<R extends { id: string }>(bucket: string, sub: BucketSub, parse: (b: string | null | undefined) => R[], build: (r: R[]) => string) {
  const { client } = useSession()
  const q = useBucketConfig(bucket, sub)
  const save = useAction((rules: R[]) => (rules.length ? client.putConfig(bucket, sub, build(rules)) : client.deleteConfig(bucket, sub)), {
    done: () => 'Rules saved.',
    invalidate: [configKey(bucket, sub)],
  })
  const raw = useAction((body: string) => client.putConfig(bucket, sub, body), { done: () => 'Rules saved.', invalidate: [configKey(bucket, sub)] })
  const rules = parse(q.data)
  const put = (r: R, was?: string) => save.mutateAsync(was == null ? [...rules, r] : rules.map((x) => (x.id === was ? r : x)))
  const drop = (id: string) => save.mutateAsync(rules.filter((x) => x.id !== id))
  return { q, save, raw, rules, put, drop }
}

// A new rule can go to other buckets too; one there with the same name is left alone and reported.
function useAlsoAddTo<R extends { id: string }>(bucket: string, sub: BucketSub, parse: (b: string | null | undefined) => R[], build: (r: R[]) => string) {
  const { client } = useSession()
  const qc = useQueryClient()
  const [also, setAlso] = useState<string[]>([])
  const others = useQuery({ queryKey: ['buckets'], queryFn: () => client.buckets() }).data?.filter((b) => b.name !== bucket) ?? []
  const reset = () => {
    setAlso([])
    void qc.invalidateQueries({ queryKey: ['buckets'] })
  }
  const apply = async (forBucket: (b: string) => R) => {
    const taken: string[] = []
    for (const b of also) {
      const rule = forBucket(b)
      const there = parse(await client.getConfig(b, sub))
      if (there.some((x) => x.id === rule.id)) taken.push(b)
      else await client.putConfig(b, sub, build([...there, rule]))
      void qc.invalidateQueries({ queryKey: configKey(b, sub) })
    }
    if (taken.length) throw new Error(`${taken.join(', ')} already ${taken.length > 1 ? 'have' : 'has'} a rule with this name, so it was not added there.`)
    if (also.length) notify.ok(`Also added to ${plural(also.length, 'bucket')}.`)
  }
  const field = others.length > 0 && (
    <Field>
      <FieldLabel>Also add to</FieldLabel>
      <div className="flex max-h-32 flex-col gap-2 overflow-y-auto rounded-md border p-2">
        {others.map((b) => (
          <label key={b.name} className="flex items-center gap-2 text-sm">
            <Checkbox checked={also.includes(b.name)} onCheckedChange={(on) => setAlso(on ? [...also, b.name] : also.filter((x) => x !== b.name))} />
            {b.name}
          </label>
        ))}
      </div>
    </Field>
  )
  return { reset, apply, field }
}

function RuleTable<R extends { id: string }>({ rules, columns, onEdit, onDrop, busy }: { rules: R[]; columns: [string, (r: R) => ReactNode][]; onEdit: (r: R) => void; onDrop: (r: R) => void; busy: boolean }) {
  return (
    <div className="rounded-md border">
      <Table>
        <TableHeader>
          <TableRow>
            {columns.map(([h]) => (
              <TableHead key={h}>{h}</TableHead>
            ))}
            <TableHead className="w-24">
              <span className="sr-only">Actions</span>
            </TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {rules.map((r) => (
            <TableRow key={r.id}>
              {columns.map(([h, cell]) => (
                <TableCell key={h} className="whitespace-normal">
                  {cell(r)}
                </TableCell>
              ))}
              <TableCell className="text-right">
                <Button variant="ghost" size="icon-sm" aria-label={`Edit rule ${r.id}`} onClick={() => onEdit(r)}>
                  <PencilIcon />
                </Button>
                <Button variant="ghost" size="icon-sm" aria-label={`Delete rule ${r.id}`} disabled={busy} onClick={() => onDrop(r)}>
                  <Trash2Icon />
                </Button>
              </TableCell>
            </TableRow>
          ))}
        </TableBody>
      </Table>
    </div>
  )
}

function RuleDialog({ title, description, open, onOpenChange, onSubmit, busy, valid = true, children }: { title: string; description: string; open: boolean; onOpenChange: (o: boolean) => void; onSubmit: () => void; busy: boolean; valid?: boolean; children: ReactNode }) {
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-lg">
        <form
          className="flex flex-col gap-5"
          onSubmit={(e) => {
            e.preventDefault()
            onSubmit()
          }}
        >
          <DialogHeader>
            <DialogTitle>{title}</DialogTitle>
            <DialogDescription>{description}</DialogDescription>
          </DialogHeader>
          {children}
          <DialogFooter>
            <Button type="submit" disabled={busy || !valid}>
              Save rule
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  )
}

function Days({ id, label, value, onChange, hint }: { id: string; label: string; value: number | null; onChange: (v: number | null) => void; hint?: string }) {
  return (
    <Field orientation="horizontal" className="items-center">
      <Checkbox id={`${id}-on`} checked={value != null} onCheckedChange={(on) => onChange(on ? 30 : null)} />
      <FieldLabel htmlFor={`${id}-on`} className="flex flex-1 flex-col items-start gap-0.5 font-normal">
        {label}
        {hint && <span className="text-xs text-muted-foreground">{hint}</span>}
      </FieldLabel>
      <Input id={id} aria-label={`${label}, days`} type="number" min="1" disabled={value == null} value={value == null || Number.isNaN(value) ? '' : value} required onChange={(e) => onChange(e.target.value === '' ? NaN : Number(e.target.value))} className="w-20" />
      <span className="text-sm text-muted-foreground">days</span>
    </Field>
  )
}

const blankLifecycle = (): LifecycleRule => ({ id: newId(), enabled: true, prefix: '', expireDays: null, noncurrentDays: null, keepNewer: null, transitionDays: null, transitionClass: '', abortDays: 7, dropMarkers: false, allVersions: false, markerDays: null, raw: null })

function describeLifecycle(r: LifecycleRule) {
  if (r.raw) return 'Custom rule: edit it as XML'
  const parts = [
    r.transitionDays != null && `moves objects to ${r.transitionClass} after ${plural(r.transitionDays, 'day')}`,
    r.expireDays != null && `deletes objects${r.allVersions ? ' and all their versions' : ''} after ${plural(r.expireDays, 'day')}`,
    r.noncurrentDays != null && `deletes old versions ${plural(r.noncurrentDays, 'day')} after they are replaced${r.keepNewer ? `, keeping the newest ${r.keepNewer}` : ''}`,
    r.dropMarkers && 'clears delete markers with nothing left behind them',
    r.markerDays != null && `removes deleted objects and all their versions ${plural(r.markerDays, 'day')} after the delete`,
    r.abortDays != null && `drops unfinished uploads after ${plural(r.abortDays, 'day')}`,
  ].filter(Boolean)
  const text = parts.join('; ')
  return text ? text[0]!.toUpperCase() + text.slice(1) : 'Does nothing yet'
}

function Lifecycle({ bucket }: { bucket: string }) {
  const { q, save, raw, rules, put, drop } = useRules(bucket, 'lifecycle', lifecycle, lifecycleXml)
  const also = useAlsoAddTo(bucket, 'lifecycle', lifecycle, lifecycleXml)
  const cfg = useServerConfig()
  const confirm = useConfirm()
  const [edit, setEdit] = useState<{ rule: LifecycleRule; was?: string } | null>(null)
  const r = edit?.rule
  const set = (p: Partial<LifecycleRule>) => edit && setEdit({ ...edit, rule: { ...edit.rule, ...p } })
  const tiers = cfg.data?.tiers ?? []
  const may = useMay(bucket)
  return (
    <Section
      locked={!may('s3:PutLifecycleConfiguration')}
      title="Lifecycle rules"
      description="Delete or move objects by age, without anyone asking. The server applies the rules once a day."
      status={q.data !== undefined && <Status level={rules.length ? 'ok' : 'off'}>{rules.length ? plural(rules.length, 'rule') : 'None'}</Status>}
      open={<RawEditor locked={!may('s3:PutLifecycleConfiguration')} title={`Lifecycle of ${bucket}`} description="A LifecycleConfiguration document, as S3 takes it." kind="xml" value={q.data ?? null} template={lifecycleXml([blankLifecycle()])} busy={raw.isPending} onSave={raw.mutateAsync} />}
      actions={
        <Button
          onClick={() => {
            also.reset()
            setEdit({ rule: blankLifecycle() })
          }}
        >
          <PlusIcon data-icon="inline-start" />
          Add rule
        </Button>
      }
    >
      <Loading query={q}>
        {() =>
          rules.length ? (
            <RuleTable
              rules={rules}
              busy={save.isPending}
              onEdit={(rule) => setEdit({ rule, was: rule.id })}
              onDrop={async (rule) => (await confirm({ title: `Delete rule ${rule.id}?`, action: 'Delete' })) && drop(rule.id)}
              columns={[
                ['Rule', (x) => <span className="font-mono text-xs">{x.id}</span>],
                ['Applies to', (x) => (x.prefix ? <span className="font-mono text-xs">{x.prefix}*</span> : 'Every object')],
                ['What it does', describeLifecycle],
                ['State', (x) => <Status level={x.enabled ? 'ok' : 'warn'}>{x.enabled ? 'On' : 'Paused'}</Status>],
              ]}
            />
          ) : (
            <Empty className="border border-dashed">
              <EmptyHeader>
                <EmptyTitle>No lifecycle rules</EmptyTitle>
                <EmptyDescription>Add one to expire old objects, prune old versions or move cold data to a tier.</EmptyDescription>
              </EmptyHeader>
            </Empty>
          )
        }
      </Loading>
      {r && (
        <RuleDialog
          title={edit?.was ? `Edit rule ${edit.was}` : 'New lifecycle rule'}
          description="Days count from when an object, or a version, was written or replaced."
          open
          onOpenChange={(o) => !o && setEdit(null)}
          busy={save.isPending}
          valid={!r.raw && (r.transitionDays == null || !!r.transitionClass) && [r.expireDays, r.noncurrentDays, r.transitionDays, r.abortDays, r.markerDays].every((d) => d == null || (Number.isInteger(d) && d >= 1))}
          onSubmit={() =>
            put(r, edit?.was).then(
              () => {
                setEdit(null)
                if (!edit?.was) also.apply(() => r).catch(notify.error)
              },
              () => undefined,
            )
          }
        >
          {r.raw ? (
            <p className="text-sm text-muted-foreground">This rule uses settings the form does not show. Edit it with Edit XML.</p>
          ) : (
            <div className="flex flex-col gap-4">
              <div className="flex gap-3">
                <Field>
                  <FieldLabel htmlFor="lc-id">Name</FieldLabel>
                  <Input id="lc-id" required value={r.id} onChange={(e) => set({ id: e.target.value })} />
                </Field>
                <Field>
                  <FieldLabel htmlFor="lc-prefix">Prefix</FieldLabel>
                  <Input id="lc-prefix" placeholder="Every object" value={r.prefix} onChange={(e) => set({ prefix: e.target.value })} />
                </Field>
              </div>
              <Days id="lc-expire" label="Delete objects after" value={r.expireDays} onChange={(v) => set({ expireDays: v, allVersions: v == null ? false : r.allVersions })} hint={r.allVersions ? 'Every version goes, with no delete marker left.' : 'In a versioned bucket, this adds a delete marker.'} />
              {r.expireDays != null && (
                <Field orientation="horizontal" className="pl-7">
                  <Checkbox id="lc-all" checked={r.allVersions} onCheckedChange={(v) => set({ allVersions: !!v })} />
                  <FieldLabel htmlFor="lc-all" className="font-normal">
                    Delete every version too
                  </FieldLabel>
                </Field>
              )}
              <Days id="lc-noncurrent" label="Delete old versions after" value={r.noncurrentDays} onChange={(v) => set({ noncurrentDays: v })} hint="Counted from when a newer version replaced them." />
              {r.noncurrentDays != null && (
                <Field orientation="horizontal" className="items-center pl-7">
                  <FieldLabel htmlFor="lc-keep" className="flex-1 font-normal">
                    Keep the newest old versions anyway
                  </FieldLabel>
                  <Input id="lc-keep" type="number" min="0" value={r.keepNewer ?? 0} onChange={(e) => set({ keepNewer: Number(e.target.value) || null })} className="w-20" />
                </Field>
              )}
              {tiers.length > 0 && (
                <Days id="lc-transition" label="Move objects to a tier after" value={r.transitionDays} onChange={(v) => set({ transitionDays: v, transitionClass: r.transitionClass || tiers[0]!.class })} />
              )}
              {r.transitionDays != null && (
                <Field orientation="horizontal" className="items-center pl-7">
                  <FieldLabel htmlFor="lc-tier" className="flex-1 font-normal">
                    Tier
                  </FieldLabel>
                  <NativeSelect id="lc-tier" value={r.transitionClass} onChange={(e) => set({ transitionClass: e.target.value })}>
                    {tiers.map((t) => (
                      <option key={t.class} value={t.class}>
                        {t.class}: {t.bucket} on {t.remote}
                      </option>
                    ))}
                  </NativeSelect>
                </Field>
              )}
              <Days id="lc-markers-age" label="Remove deleted objects after" value={r.markerDays} onChange={(v) => set({ markerDays: v })} hint="Once an object's newest version is a delete marker this old, the marker and every older version go." />
              <Days id="lc-abort" label="Drop unfinished uploads after" value={r.abortDays} onChange={(v) => set({ abortDays: v })} />
              <Field orientation="horizontal">
                <Checkbox id="lc-markers" checked={r.dropMarkers} disabled={r.expireDays != null} onCheckedChange={(v) => set({ dropMarkers: !!v })} />
                <FieldLabel htmlFor="lc-markers" className="font-normal">
                  Clear delete markers that hide no versions
                </FieldLabel>
              </Field>
              <Field orientation="horizontal">
                <Switch id="lc-on" checked={r.enabled} onCheckedChange={(v) => set({ enabled: v })} />
                <FieldLabel htmlFor="lc-on" className="font-normal">
                  Rule is on
                </FieldLabel>
              </Field>
              {!edit?.was && also.field}
              {tiers.length === 0 && cfg.data && <FieldDescription>No tiers are configured, so rules can only delete. Add one on the Configuration page.</FieldDescription>}
            </div>
          )}
        </RuleDialog>
      )}
    </Section>
  )
}

const blankEvent = (arn = ''): EventRule => ({ id: newId(), arn, events: ['s3:ObjectCreated:*', 's3:ObjectRemoved:*'], prefix: '', suffix: '' })

function Events({ bucket }: { bucket: string }) {
  const { q, save, raw, rules, put, drop } = useRules(bucket, 'notification', events, eventsXml)
  const cfg = useServerConfig()
  const confirm = useConfirm()
  const targets = cfg.data?.targets ?? []
  const [edit, setEdit] = useState<{ rule: EventRule; was?: string } | null>(null)
  const r = edit?.rule
  const set = (p: Partial<EventRule>) => edit && setEdit({ ...edit, rule: { ...edit.rule, ...p } })
  const label = (arn: string) => {
    const t = targets.find((x) => x.arn === arn)
    return t ? `${t.kind} ${arn.split(':')[4]}, ${t.where}` : arn
  }
  const may = useMay(bucket)
  return (
    <Section
      locked={!may('s3:PutBucketNotification')}
      title="Event notifications"
      description="Sends a record of each write or delete to a webhook, Kafka topic or NATS subject. Records wait in a queue until the target takes them."
      status={q.data !== undefined && <Status level={rules.length ? 'ok' : 'off'}>{rules.length ? plural(rules.length, 'rule') : 'None'}</Status>}
      open={<RawEditor locked={!may('s3:PutBucketNotification')} title={`Notifications of ${bucket}`} description="A NotificationConfiguration document with QueueConfiguration entries." kind="xml" value={q.data ?? null} template={eventsXml([blankEvent(targets[0]?.arn)])} busy={raw.isPending} onSave={raw.mutateAsync} />}
      actions={
        <>
          <Button variant="outline" render={<Link href="/queue" />}>
            Queue
          </Button>
          <Button onClick={() => setEdit({ rule: blankEvent(targets[0]?.arn) })}>
            <PlusIcon data-icon="inline-start" />
            Add rule
          </Button>
        </>
      }
    >
      <Loading query={q}>
        {() =>
          rules.length ? (
            <RuleTable
              rules={rules}
              busy={save.isPending}
              onEdit={(rule) => setEdit({ rule, was: rule.id })}
              onDrop={async (rule) => (await confirm({ title: `Delete rule ${rule.id}?`, action: 'Delete' })) && drop(rule.id)}
              columns={[
                ['Target', (x) => <span className="text-xs">{label(x.arn)}</span>],
                ['Events', (x) => x.events.map((e) => EVENT_TYPES.find(([k]) => k === e)?.[1] ?? e).join(', ')],
                ['Objects', (x) => (x.prefix || x.suffix ? <span className="font-mono text-xs">{`${x.prefix}*${x.suffix}`}</span> : 'Every object')],
              ]}
            />
          ) : (
            <Empty className="border border-dashed">
              <EmptyHeader>
                <EmptyTitle>No event rules</EmptyTitle>
                <EmptyDescription>{cfg.data && !targets.length ? 'No targets are configured. Add a webhook, Kafka or NATS target on the Configuration page.' : 'Add one to tell another system what changes in this bucket.'}</EmptyDescription>
              </EmptyHeader>
            </Empty>
          )
        }
      </Loading>
      {r && (
        <RuleDialog title={edit?.was ? 'Edit event rule' : 'New event rule'} description="Records go out in order, at least once." open onOpenChange={(o) => !o && setEdit(null)} busy={save.isPending} valid={!!r.arn && r.events.length > 0} onSubmit={() => put(r, edit?.was).then(() => setEdit(null), () => undefined)}>
          <div className="flex flex-col gap-4">
            <Field>
              <FieldLabel htmlFor="ev-target">Target</FieldLabel>
              {targets.length ? (
                <NativeSelect id="ev-target" value={r.arn} onChange={(e) => set({ arn: e.target.value })}>
                  {targets.map((t) => (
                    <option key={t.arn} value={t.arn}>
                      {label(t.arn)}
                    </option>
                  ))}
                </NativeSelect>
              ) : (
                <Input id="ev-target" required placeholder="arn:objelith:sqs::ID:webhook" value={r.arn} onChange={(e) => set({ arn: e.target.value })} />
              )}
            </Field>
            <fieldset className="flex flex-col gap-2">
              <legend className="mb-2 text-sm font-medium">Events</legend>
              {EVENT_TYPES.map(([k, l]) => (
                <Field key={k} orientation="horizontal">
                  <Checkbox id={k} checked={r.events.includes(k)} onCheckedChange={(on) => set({ events: on ? [...r.events, k] : r.events.filter((e) => e !== k) })} />
                  <FieldLabel htmlFor={k} className="font-normal">
                    {l} <span className="font-mono text-xs text-muted-foreground">{k}</span>
                  </FieldLabel>
                </Field>
              ))}
            </fieldset>
            <div className="flex gap-3">
              <Field>
                <FieldLabel htmlFor="ev-prefix">Key starts with</FieldLabel>
                <Input id="ev-prefix" placeholder="images/" value={r.prefix} onChange={(e) => set({ prefix: e.target.value })} />
              </Field>
              <Field>
                <FieldLabel htmlFor="ev-suffix">Key ends with</FieldLabel>
                <Input id="ev-suffix" placeholder=".jpg" value={r.suffix} onChange={(e) => set({ suffix: e.target.value })} />
              </Field>
            </div>
          </div>
        </RuleDialog>
      )}
    </Section>
  )
}

function Replication({ bucket }: { bucket: string }) {
  const { q, save, raw, rules, put, drop } = useRules(bucket, 'replication', replication, replicationXml)
  const also = useAlsoAddTo(bucket, 'replication', replication, replicationXml)
  const v = useBucketConfig(bucket, 'versioning')
  const cfg = useServerConfig()
  const confirm = useConfirm()
  const remotes = cfg.data?.remotes ?? []
  const blank = (): ReplicationRule => ({ id: newId(), enabled: true, prefix: '', remote: remotes[0]?.id ?? '', bucket, deleteMarkers: true, existing: true })
  const [edit, setEdit] = useState<{ rule: ReplicationRule; was?: string } | null>(null)
  const r = edit?.rule
  const there = useRemoteBuckets(r?.remote ?? '')
  const unreachable = useRemoteWarning(r?.remote ?? '', r?.bucket ?? '')
  const set = (p: Partial<ReplicationRule>) => edit && setEdit({ ...edit, rule: { ...edit.rule, ...p } })
  const versioned = versioning(v.data) === 'Enabled'
  const host = (id: string) => remotes.find((x) => x.id === id)?.host ?? id
  const may = useMay(bucket)
  return (
    <Section
      locked={!may('s3:PutReplicationConfiguration')}
      title="Replication"
      description="Copies each new version, and optionally deletes and the objects already here, to a bucket on another S3 server. Copies wait in a queue that survives restarts and outages."
      status={q.data !== undefined && <Status level={rules.length ? 'ok' : 'off'}>{rules.length ? plural(rules.length, 'rule') : 'Off'}</Status>}
      open={<RawEditor locked={!may('s3:PutReplicationConfiguration')} title={`Replication of ${bucket}`} description="A ReplicationConfiguration document. Destinations are arn:objelith:s3::<remote>:<bucket>." kind="xml" value={q.data ?? null} template={replicationXml([blank()])} busy={raw.isPending} onSave={raw.mutateAsync} />}
      actions={
        <>
          <Button variant="outline" render={<Link href="/queue" />}>
            Queue
          </Button>
          <Button
            disabled={!versioned}
            onClick={() => {
              also.reset()
              setEdit({ rule: blank() })
            }}
          >
            <PlusIcon data-icon="inline-start" />
            Add rule
          </Button>
        </>
      }
    >
      {v.data !== undefined && !versioned && <p className="text-sm text-warn">Replication copies versions, so it needs versioning: turn it on under Settings first.</p>}
      <Loading query={q}>
        {() =>
          rules.length ? (
            <RuleTable
              rules={rules}
              busy={save.isPending}
              onEdit={(rule) => setEdit({ rule, was: rule.id })}
              onDrop={async (rule) => (await confirm({ title: `Delete rule ${rule.id}?`, detail: 'Copies already made stay at the destination.', action: 'Delete' })) && drop(rule.id)}
              columns={[
                ['Objects', (x) => (x.prefix ? <span className="font-mono text-xs">{x.prefix}*</span> : 'Every object')],
                ['Copies to', (x) => `${x.bucket} on ${host(x.remote)}`],
                ['Deletes', (x) => (x.deleteMarkers ? 'Copied' : 'Kept local')],
                ['State', (x) => <Status level={x.enabled ? 'ok' : 'warn'}>{x.enabled ? 'On' : 'Paused'}</Status>],
              ]}
            />
          ) : (
            <Empty className="border border-dashed">
              <EmptyHeader>
                <EmptyTitle>Not replicated</EmptyTitle>
                <EmptyDescription>{cfg.data && !remotes.length ? 'No remote servers are configured. Add one on the Configuration page.' : 'Add a rule to keep a copy of this bucket elsewhere.'}</EmptyDescription>
              </EmptyHeader>
            </Empty>
          )
        }
      </Loading>
      {r && (
        <RuleDialog title={edit?.was ? 'Edit replication rule' : 'New replication rule'} description="The destination bucket must exist and be versioned." open onOpenChange={(o) => !o && setEdit(null)} busy={save.isPending} valid={!!r.remote && !!r.bucket}
          onSubmit={() =>
            put(r, edit?.was).then(
              () => {
                setEdit(null)
                // Copying to the bucket of the same name there means the same for each other bucket.
                if (!edit?.was) also.apply((b) => (r.bucket === bucket ? { ...r, bucket: b } : r)).catch(notify.error)
              },
              () => undefined,
            )
          }
        >
          <div className="flex flex-col gap-4">
            <div className="flex gap-3">
              <Field>
                <FieldLabel htmlFor="rp-remote">Server</FieldLabel>
                {remotes.length ? (
                  <NativeSelect id="rp-remote" value={r.remote} onChange={(e) => set({ remote: e.target.value })}>
                    {remotes.map((x) => (
                      <option key={x.id} value={x.id}>
                        {x.id}: {x.host}
                      </option>
                    ))}
                  </NativeSelect>
                ) : (
                  <Input id="rp-remote" required placeholder="Remote id" value={r.remote} onChange={(e) => set({ remote: e.target.value })} />
                )}
              </Field>
              <Field>
                <FieldLabel htmlFor="rp-bucket">Bucket there</FieldLabel>
                <Input id="rp-bucket" required list="rp-buckets" autoComplete="off" value={r.bucket} onChange={(e) => set({ bucket: e.target.value })} />
                <datalist id="rp-buckets">
                  {there.map((b) => (
                    <option key={b} value={b} />
                  ))}
                </datalist>
              </Field>
            </div>
            {unreachable && <FieldDescription className="text-warn">{unreachable}</FieldDescription>}
            <Field>
              <FieldLabel htmlFor="rp-prefix">Prefix</FieldLabel>
              <Input id="rp-prefix" placeholder="Every object" value={r.prefix} onChange={(e) => set({ prefix: e.target.value })} />
            </Field>
            <Field orientation="horizontal">
              <Checkbox id="rp-del" checked={r.deleteMarkers} onCheckedChange={(on) => set({ deleteMarkers: !!on })} />
              <FieldLabel htmlFor="rp-del" className="font-normal">
                Copy deletes too
              </FieldLabel>
            </Field>
            <Field orientation="horizontal">
              <Checkbox id="rp-existing" checked={r.existing} onCheckedChange={(on) => set({ existing: !!on })} />
              <FieldLabel htmlFor="rp-existing" className="font-normal">
                Copy objects already in the bucket
              </FieldLabel>
            </Field>
            <Field orientation="horizontal">
              <Switch id="rp-on" checked={r.enabled} onCheckedChange={(on) => set({ enabled: on })} />
              <FieldLabel htmlFor="rp-on" className="font-normal">
                Rule is on
              </FieldLabel>
            </Field>
            <Field>
              <FieldLabel htmlFor="rp-id">Name</FieldLabel>
              <Input id="rp-id" required value={r.id} onChange={(e) => set({ id: e.target.value })} />
            </Field>
            {!edit?.was && also.field}
            {!edit?.was && r.bucket === bucket && <FieldDescription>Other buckets copy to their own namesakes there.</FieldDescription>}
          </div>
        </RuleDialog>
      )}
    </Section>
  )
}

const blankInventory = (destination = ''): InventoryRule => ({ id: newId(), enabled: true, destination, prefix: '', filter: '', allVersions: false, format: 'CSV', fields: ['Size', 'LastModifiedDate', 'ETag', 'StorageClass', 'EncryptionStatus'], weekly: false })

function Inventory({ bucket }: { bucket: string }) {
  const { client } = useSession()
  const confirm = useConfirm()
  const q = useBucketConfig(bucket, 'inventory')
  const rules = inventories(q.data)
  const buckets = useQuery({ queryKey: ['buckets'], queryFn: () => client.buckets() }).data ?? []
  const [edit, setEdit] = useState<{ rule: InventoryRule; was?: string } | null>(null)
  const r = edit?.rule
  const set = (p: Partial<InventoryRule>) => edit && setEdit({ ...edit, rule: { ...edit.rule, ...p } })
  const path = bucketPath(bucket)
  const invalidate = [configKey(bucket, 'inventory')]
  const save = useAction(async ({ rule, was }: { rule: InventoryRule; was?: string }) => {
    await client.request('PUT', path, { query: { inventory: '', id: rule.id }, body: inventoryXml(rule) })
    if (was && was !== rule.id) await client.request('DELETE', path, { query: { inventory: '', id: was } })
  }, { done: ({ rule }) => `Saved inventory report ${rule.id}.`, invalidate })
  const drop = useAction((id: string) => client.request('DELETE', path, { query: { inventory: '', id } }), { done: (id) => `Deleted inventory report ${id}.`, invalidate })
  const run = useAction((x: InventoryRule) => client.admin<{ manifest: string; bucket: string }>('POST', `buckets/${encodeURIComponent(bucket)}/inventory/${encodeURIComponent(x.id)}/run`), {
    done: (x) => `Delivered report ${x.id} to ${x.destination}.`,
    invalidate: [['usage']],
  })
  const may = useMay(bucket)
  return (
    <Section
      locked={!may('s3:PutInventoryConfiguration')}
      title="Inventory reports"
      description="A list of the bucket's objects, or of all their versions, written daily or weekly to a bucket of yours as gzipped CSV, Parquet or ORC files with a manifest, as S3 Inventory writes them."
      status={q.data !== undefined && <Status level={rules.length ? 'ok' : 'off'}>{rules.length ? plural(rules.length, 'report') : 'None'}</Status>}
      actions={
        <Button onClick={() => setEdit({ rule: blankInventory(buckets.find((b) => b.name !== bucket)?.name) })}>
          <PlusIcon data-icon="inline-start" />
          Add report
        </Button>
      }
    >
      <Loading query={q}>
        {() =>
          rules.length ? (
            <RuleTable
              rules={rules}
              busy={drop.isPending}
              onEdit={(rule) => setEdit({ rule, was: rule.id })}
              onDrop={async (rule) => (await confirm({ title: `Delete inventory report ${rule.id}?`, detail: 'Reports already delivered stay.', action: 'Delete' })) && drop.mutate(rule.id)}
              columns={[
                ['Report', (x) => <span className="font-mono text-xs">{x.id}</span>],
                ['Lists', (x) => `${x.allVersions ? 'Every version' : 'Current objects'}${x.filter ? ` under ${x.filter}` : ''}, ${x.weekly ? 'weekly' : 'daily'}, as ${x.format}`],
                ['Goes to', (x) => <span className="font-mono text-xs">{x.destination}/{x.prefix ? `${x.prefix.replace(/\/$/, '')}/` : ''}{bucket}/{x.id}/</span>],
                ['State', (x) => <Status level={x.enabled ? 'ok' : 'warn'}>{x.enabled ? 'On' : 'Paused'}</Status>],
                [
                  'Deliver',
                  (x) => (
                    <Button variant="outline" size="sm" disabled={run.isPending} onClick={() => run.mutate(x)}>
                      Deliver now
                    </Button>
                  ),
                ],
              ]}
            />
          ) : (
            <Empty className="border border-dashed">
              <EmptyHeader>
                <EmptyTitle>No inventory reports</EmptyTitle>
                <EmptyDescription>Add one to get a regular list of what the bucket holds, for audits, analytics or checking replication.</EmptyDescription>
              </EmptyHeader>
            </Empty>
          )
        }
      </Loading>
      {r && (
        <RuleDialog
          title={edit?.was ? `Edit report ${edit.was}` : 'New inventory report'}
          description="The first report comes within a minute; later ones daily or weekly."
          open
          onOpenChange={(o) => !o && setEdit(null)}
          busy={save.isPending}
          valid={!!r.id && !!r.destination}
          onSubmit={() => save.mutate({ rule: r, was: edit?.was }, { onSuccess: () => setEdit(null) })}
        >
          <div className="flex flex-col gap-4">
            <div className="flex gap-3">
              <Field>
                <FieldLabel htmlFor="inv-id">Name</FieldLabel>
                <Input id="inv-id" required value={r.id} onChange={(e) => set({ id: e.target.value })} />
              </Field>
              <Field>
                <FieldLabel htmlFor="inv-filter">Objects under</FieldLabel>
                <Input id="inv-filter" placeholder="Every object" value={r.filter} onChange={(e) => set({ filter: e.target.value })} />
              </Field>
            </div>
            <div className="flex gap-3">
              <Field>
                <FieldLabel htmlFor="inv-dest">Destination bucket</FieldLabel>
                <NativeSelect id="inv-dest" required value={r.destination} onChange={(e) => set({ destination: e.target.value })}>
                  {!r.destination && <option value="">Choose a bucket</option>}
                  {buckets.map((b) => (
                    <option key={b.name} value={b.name}>
                      {b.name}
                    </option>
                  ))}
                </NativeSelect>
              </Field>
              <Field>
                <FieldLabel htmlFor="inv-prefix">Destination prefix</FieldLabel>
                <Input id="inv-prefix" placeholder="None" value={r.prefix} onChange={(e) => set({ prefix: e.target.value })} />
              </Field>
            </div>
            <div className="flex gap-3">
              <Field>
                <FieldLabel htmlFor="inv-versions">Lists</FieldLabel>
                <NativeSelect id="inv-versions" value={r.allVersions ? 'all' : 'current'} onChange={(e) => set({ allVersions: e.target.value === 'all' })}>
                  <option value="current">Current objects</option>
                  <option value="all">Every version</option>
                </NativeSelect>
              </Field>
              <Field>
                <FieldLabel htmlFor="inv-weekly">How often</FieldLabel>
                <NativeSelect id="inv-weekly" value={r.weekly ? 'weekly' : 'daily'} onChange={(e) => set({ weekly: e.target.value === 'weekly' })}>
                  <option value="daily">Daily</option>
                  <option value="weekly">Weekly</option>
                </NativeSelect>
              </Field>
              <Field>
                <FieldLabel htmlFor="inv-format">Format</FieldLabel>
                <NativeSelect id="inv-format" value={r.format} onChange={(e) => set({ format: e.target.value as InventoryRule['format'] })}>
                  <option value="CSV">CSV</option>
                  <option value="Parquet">Parquet</option>
                  <option value="ORC">ORC</option>
                </NativeSelect>
              </Field>
            </div>
            <fieldset className="flex flex-col gap-2">
              <legend className="mb-2 text-sm font-medium">Columns besides bucket and key</legend>
              <div className="grid grid-cols-2 gap-2">
                {INVENTORY_FIELDS.map(([f, label]) => (
                  <Field key={f} orientation="horizontal">
                    <Checkbox id={`inv-${f}`} checked={r.fields.includes(f)} onCheckedChange={(on) => set({ fields: on ? [...r.fields, f] : r.fields.filter((x) => x !== f) })} />
                    <FieldLabel htmlFor={`inv-${f}`} className="font-normal">
                      {label}
                    </FieldLabel>
                  </Field>
                ))}
              </div>
            </fieldset>
            {r.destination === bucket && <FieldDescription className="text-warn">Reports written into the bucket they list show up in the next report.</FieldDescription>}
            <Field orientation="horizontal">
              <Switch id="inv-on" checked={r.enabled} onCheckedChange={(v) => set({ enabled: v })} />
              <FieldLabel htmlFor="inv-on" className="font-normal">
                Report is on
              </FieldLabel>
            </Field>
          </div>
        </RuleDialog>
      )}
    </Section>
  )
}

export default function Rules({ bucket, tab }: { bucket: string; tab: 'lifecycle' | 'events' | 'replication' }) {
  if (tab === 'lifecycle')
    return (
      <>
        <Lifecycle bucket={bucket} />
        <Inventory bucket={bucket} />
      </>
    )
  if (tab === 'events') return <Events bucket={bucket} />
  return <Replication bucket={bucket} />
}
