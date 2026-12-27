import { Suspense, lazy, useState } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { Link, useLocation } from 'wouter'
import { CopyIcon, GlobeIcon, PlusIcon, Trash2Icon, XIcon } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Field, FieldDescription, FieldLabel } from '@/components/ui/field'
import { Input } from '@/components/ui/input'
import { Skeleton } from '@/components/ui/skeleton'
import { Spinner } from '@/components/ui/spinner'
import { Switch } from '@/components/ui/switch'
import { Textarea } from '@/components/ui/textarea'
import { Checkbox } from '@/components/ui/checkbox'
import { BucketHeader } from '@/components/bucket-header'
import { MissingBucket } from '@/components/missing-bucket'
import { Facts, Loading, Lock as Locked, LockedNote, NativeSelect, RawEditor, Section, TagEditor } from '@/components/kit'
import { Page } from '@/components/page'
import { QuotaDialog } from '@/components/quota'
import { RateDialog } from '@/components/rate'
import { Status } from '@/components/status'
import { ApiError, tagsXml, type BucketSub, type Group, type Policy, type Tags, type User } from '@/lib/api'
import {
  BLOCKS,
  accessLogging,
  accessLoggingXml,
  anonymous,
  block,
  blockXml,
  configKey,
  encryption,
  encryptionXml,
  lock,
  lockXml,
  parsePolicy,
  reaches,
  tags as parseTags,
  useBucketConfig,
  useKmsKeys,
  useServerConfig,
  useUsage,
  versioning,
  versioningXml,
  exclusions,
  type Exclusions,
  website,
  websiteXml,
  withAnonymous,
  withLogDelivery,
  type AccessLogging,
  type Anonymous,
  type Block,
  type Encryption,
  type Lock,
  type PolicyDoc,
} from '@/lib/bucket'
import { notify, useAction, useConfirm } from '@/lib/feedback'
import { bytes, plural, rateText } from '@/lib/format'
import { bucketHref, type BucketTab } from '@/lib/paths'
import { useMay } from '@/lib/may'
import { useSession } from '@/lib/session'

const Rules = lazy(() => import('@/pages/bucket-rules'))
const Activity = lazy(() => import('@/pages/bucket-activity'))

function useSave(bucket: string, sub: BucketSub, done: string) {
  const { client } = useSession()
  return useAction((body: string | null) => (body == null ? client.deleteConfig(bucket, sub) : client.putConfig(bucket, sub, body)), {
    done: () => done,
    invalidate: [configKey(bucket, sub)],
  })
}

function VersioningSection({ bucket }: { bucket: string }) {
  const q = useBucketConfig(bucket, 'versioning')
  const l = useBucketConfig(bucket, 'object-lock')
  const save = useSave(bucket, 'versioning', 'Versioning updated.')
  const confirm = useConfirm()
  const may = useMay(bucket)
  return (
    <Section
      locked={!may('s3:PutBucketVersioning')}
      title="Versioning"
      description="Keeps every version of an object, so overwrites and deletes can be undone. Once on, it can be suspended but not removed."
      status={q.data !== undefined && <Status level={versioning(q.data) === 'Enabled' ? 'ok' : versioning(q.data) === 'Suspended' ? 'warn' : 'off'}>{versioning(q.data) === 'Off' ? 'Off' : versioning(q.data)}</Status>}
      actions={
        q.data !== undefined && (
          <Switch
            aria-label="Versioning"
            checked={versioning(q.data) === 'Enabled'}
            disabled={save.isPending || !may('s3:PutBucketVersioning') || (lock(l.data).enabled && versioning(q.data) === 'Enabled')}
            onCheckedChange={async (on) => {
              const left = exclusions(q.data)
              const cleared = left.prefixes.length || left.folders ? ' The prefixes and folders left out are cleared: set them again after you turn versioning back on.' : ''
              if (!on && !(await confirm({ title: 'Suspend versioning?', detail: `New writes replace the current version instead of adding one. Versions kept so far stay.${cleared}`, action: 'Suspend' }))) return
              save.mutate(versioningXml(on))
            }}
          />
        )
      }
    >
      {lock(l.data).enabled && <p className="text-sm text-muted-foreground">Object lock needs versioning, so it stays on.</p>}
      {versioning(q.data) === 'Enabled' && l.data !== undefined && !lock(l.data).enabled && (
        <LeftOut current={exclusions(q.data)} busy={save.isPending || !may('s3:PutBucketVersioning')} onSave={(ex) => save.mutateAsync(versioningXml(true, ex))} />
      )}
      {q.error && <Loading query={q}>{() => null}</Loading>}
    </Section>
  )
}

function LeftOut({ current, busy, onSave }: { current: Exclusions; busy: boolean; onSave: (ex: Exclusions) => Promise<unknown> }) {
  const [draft, setDraft] = useState<Exclusions | null>(null)
  const d = draft ?? current
  const clean = { ...d, prefixes: d.prefixes.map((p) => p.trim()).filter(Boolean) }
  const changed = draft != null && JSON.stringify(clean) !== JSON.stringify(current)
  return (
    <div className="flex flex-col gap-3">
      <Field>
        <FieldLabel htmlFor="ver-left-out">Prefixes to leave out</FieldLabel>
        <Textarea id="ver-left-out" rows={3} placeholder={'tmp/\njobs/*/_temporary/'} value={d.prefixes.join('\n')} onChange={(e) => setDraft({ ...d, prefixes: e.target.value.split('\n') })} />
        <FieldDescription>One per line, up to 10; * matches any characters. Objects under them keep only their latest copy.</FieldDescription>
      </Field>
      <Field orientation="horizontal">
        <Checkbox id="ver-folders" disabled={busy} checked={d.folders} onCheckedChange={(v) => setDraft({ ...d, folders: !!v })} />
        <FieldLabel htmlFor="ver-folders" className="font-normal">
          Leave out folders (keys ending in /)
        </FieldLabel>
      </Field>
      {changed && (
        <div className="flex gap-2">
          <Button disabled={busy || clean.prefixes.length > 10} onClick={() => onSave(clean).then(() => setDraft(null), () => undefined)}>
            Save
          </Button>
          <Button variant="ghost" onClick={() => setDraft(null)}>
            Cancel
          </Button>
        </div>
      )}
    </div>
  )
}

function LockSection({ bucket }: { bucket: string }) {
  const q = useBucketConfig(bucket, 'object-lock')
  const save = useSave(bucket, 'object-lock', 'Object lock updated.')
  const confirm = useConfirm()
  const may = useMay(bucket)
  const current = lock(q.data)
  const [draft, setDraft] = useState<Lock | null>(null)
  const d = draft ?? current
  const unit = d.years != null ? 'years' : 'days'
  return (
    <Section
      locked={!may('s3:PutBucketObjectLockConfiguration')}
      title="Object lock"
      description="Write once, read many: locked versions cannot be deleted or overwritten until their retention ends. It cannot be turned off once on."
      status={q.data !== undefined && (current.enabled ? <Status level="lead">On</Status> : <Status level="off">Off</Status>)}
      actions={
        q.data !== undefined &&
        !current.enabled && (
          <Button
            variant="outline"
            disabled={save.isPending}
            onClick={async () => {
              if (await confirm({ title: `Turn on object lock for ${bucket}?`, detail: 'This cannot be undone, and keeps versioning on for good.', action: 'Turn on' }))
                save.mutate(lockXml({ enabled: true, mode: null, days: null, years: null }))
            }}
          >
            Turn on
          </Button>
        )
      }
    >
      <Loading query={q}>
        {() =>
          current.enabled && (
            <form
              className="flex flex-wrap items-end gap-3"
              onSubmit={(e) => {
                e.preventDefault()
                const store = () => save.mutate(lockXml(d), { onSuccess: () => setDraft(null) })
                if (d.mode !== 'COMPLIANCE') return store()
                void confirm({ title: 'Lock new objects in compliance mode?', detail: `Nobody, root included, will be able to delete them or shorten their lock for ${d.years != null ? plural(d.years, 'year') : plural(d.days ?? 0, 'day')}.`, action: 'Save' }).then((ok) => ok && store())
              }}
            >
              <Field className="w-auto">
                <FieldLabel htmlFor="lock-mode">Default retention</FieldLabel>
                <NativeSelect id="lock-mode" value={d.mode ?? ''} onChange={(e) => setDraft({ ...d, mode: (e.target.value || null) as Lock['mode'], days: d.days ?? (d.years != null ? null : 30) })}>
                  <option value="">None</option>
                  <option value="GOVERNANCE">Governance: admins can lift it</option>
                  <option value="COMPLIANCE">Compliance: nobody can lift it</option>
                </NativeSelect>
              </Field>
              {d.mode && (
                <Field className="w-auto">
                  <FieldLabel htmlFor="lock-period">For</FieldLabel>
                  <div className="flex gap-2">
                    <Input
                      id="lock-period"
                      type="number"
                      min="1"
                      required
                      className="w-24"
                      value={(d.years ?? d.days) || ''}
                      onChange={(e) => setDraft(unit === 'years' ? { ...d, years: Number(e.target.value), days: null } : { ...d, days: Number(e.target.value), years: null })}
                    />
                    <NativeSelect aria-label="Unit" value={unit} onChange={(e) => setDraft(e.target.value === 'years' ? { ...d, years: d.days ?? 1, days: null } : { ...d, days: d.years ?? 1, years: null })}>
                      <option value="days">days</option>
                      <option value="years">years</option>
                    </NativeSelect>
                  </div>
                </Field>
              )}
              <Button type="submit" disabled={!draft || save.isPending}>
                Save
              </Button>
            </form>
          )
        }
      </Loading>
    </Section>
  )
}

function EncryptionSection({ bucket }: { bucket: string }) {
  const q = useBucketConfig(bucket, 'encryption')
  const save = useSave(bucket, 'encryption', 'Default encryption updated.')
  const may = useMay(bucket)
  const cfg = useServerConfig()
  const kms = cfg.data?.settings.some((s) => s.name === 'OBJELITH_KMS_SECRET' || s.name === 'OBJELITH_KMS_VAULT_ENDPOINT')
  const keys = useKmsKeys()
  const [draft, setDraft] = useState<Encryption | null>(null)
  const current = encryption(q.data)
  const d = draft ?? current
  return (
    <Section
      locked={!may('s3:PutEncryptionConfiguration')}
      title="Default encryption"
      description="Encrypts new objects at rest when the upload asks for no encryption of its own."
      status={q.data !== undefined && (current.algorithm === 'none' ? <Status level="off">Off</Status> : <Status level="ok">{current.algorithm === 'AES256' ? 'SSE-S3' : 'SSE-KMS'}</Status>)}
    >
      <Loading query={q}>
        {() => (
          <form
            className="flex flex-wrap items-end gap-3"
            onSubmit={(e) => {
              e.preventDefault()
              save.mutate(d.algorithm === 'none' ? null : encryptionXml(d), { onSuccess: () => setDraft(null) })
            }}
          >
            <Field className="w-auto">
              <FieldLabel htmlFor="sse">Encrypt with</FieldLabel>
              <NativeSelect id="sse" value={d.algorithm} onChange={(e) => setDraft({ ...d, algorithm: e.target.value as Encryption['algorithm'] })}>
                <option value="none">Nothing</option>
                <option value="AES256">SSE-S3, a key the server keeps</option>
                <option value="aws:kms">SSE-KMS, a named key</option>
              </NativeSelect>
            </Field>
            {d.algorithm === 'aws:kms' && (
              <Field className="w-auto">
                <FieldLabel htmlFor="kms-key">Key id</FieldLabel>
                <Input id="kms-key" required list="kms-keys" value={d.key} onChange={(e) => setDraft({ ...d, key: e.target.value })} className="w-56" />
                <datalist id="kms-keys">
                  {keys.map((k) => (
                    <option key={k} value={k} />
                  ))}
                </datalist>
              </Field>
            )}
            <Button type="submit" disabled={!draft || save.isPending}>
              Save
            </Button>
            {cfg.data && !kms && <FieldDescription className="basis-full">The server has no KMS, so it cannot encrypt: set OBJELITH_KMS_VAULT_ENDPOINT or OBJELITH_KMS_SECRET to use this.</FieldDescription>}
          </form>
        )}
      </Loading>
    </Section>
  )
}

function QuotaSection({ bucket }: { bucket: string }) {
  const u = useUsage(bucket)
  const [open, setOpen] = useState(false)
  const versioned = versioning(useBucketConfig(bucket, 'versioning').data) !== 'Off'
  if (!u.data) return null
  const used = u.data.quota ? Math.min(100, (u.data.bytes / u.data.quota) * 100) : null
  return (
    <Section
      title="Quota"
      description="Writes that would take the bucket past its quota fail."
      status={u.data.quota == null ? <Status level="off">None</Status> : <Status level={used! > 95 ? 'fault' : used! > 85 ? 'warn' : 'ok'}>{bytes(u.data.quota)}</Status>}
      actions={
        <Button variant="outline" onClick={() => setOpen(true)}>
          {u.data.quota == null ? 'Set quota' : 'Change quota'}
        </Button>
      }
    >
      <Facts
        items={[
          ['Stored', `${bytes(u.data.bytes)}${used != null ? `, ${used.toFixed(1)}% of the quota` : ''}`],
          [versioned ? 'Object versions' : 'Objects', plural(u.data.objects, versioned ? 'version' : 'object')],
        ]}
      />
      {open && <QuotaDialog usage={u.data} onClose={() => setOpen(false)} />}
    </Section>
  )
}

function RateSection({ bucket }: { bucket: string }) {
  const u = useUsage(bucket)
  const [open, setOpen] = useState(false)
  if (!u.data) return null
  const { rate, limits } = u.data
  const text = rateText(rate, limits)
  return (
    <Section
      title="Request rate"
      description="Requests to the bucket beyond its limits get 503 SlowDown, so one busy application cannot crowd out the others."
      status={text === 'None' ? <Status level="off">No limit</Status> : <Status level="ok">{text}</Status>}
      actions={
        <Button variant="outline" onClick={() => setOpen(true)}>
          {text === 'None' ? 'Set limits' : 'Change limits'}
        </Button>
      }
    >
      {open && <RateDialog what={bucket} path={`buckets/${encodeURIComponent(bucket)}/rate`} rate={rate} limits={limits} invalidate="usage" onClose={() => setOpen(false)} />}
    </Section>
  )
}

function TagsSection({ bucket }: { bucket: string }) {
  const q = useBucketConfig(bucket, 'tagging')
  const { client } = useSession()
  const save = useAction((t: Tags) => (t.length ? client.putConfig(bucket, 'tagging', tagsXml(t)) : client.deleteConfig(bucket, 'tagging')), {
    done: () => 'Bucket tags saved.',
    invalidate: [configKey(bucket, 'tagging')],
  })
  const may = useMay(bucket)
  return (
    <Section locked={!may('s3:PutBucketTagging')} title="Tags" description="Labels for the bucket, for your own bookkeeping and for policies that match on them.">
      <Loading query={q}>{(body) => <TagEditor key={body ?? ''} value={parseTags(body)} onSave={(t) => save.mutate(t)} busy={save.isPending} />}</Loading>
    </Section>
  )
}

function WebsiteSection({ bucket }: { bucket: string }) {
  const q = useBucketConfig(bucket, 'website')
  const save = useSave(bucket, 'website', 'Website settings saved.')
  const may = useMay(bucket)
  const cfg = useServerConfig()
  const domain = cfg.data?.settings.find((s) => s.name === 'OBJELITH_WEBSITE_DOMAIN')?.value
  const current = website(q.data)
  const [index, setIndex] = useState<string | null>(null)
  const [error, setError] = useState<string | null>(null)
  const i = index ?? current?.index ?? 'index.html'
  const e = error ?? current?.error ?? ''
  return (
    <Section
      locked={!may('s3:PutBucketWebsite')}
      removable={!!current && may('s3:DeleteBucketWebsite')}
      open={
        current && (
          <Button variant="outline" disabled={save.isPending || !may('s3:DeleteBucketWebsite')} onClick={() => save.mutate(null)}>
            Turn off
          </Button>
        )
      }
      title="Static website"
      description={
        domain ? (
          <>
            Serves the bucket as a website at{' '}
            <a className="text-data underline underline-offset-4" href={`http://${bucket}.${domain}/`} target="_blank" rel="noreferrer">
              {bucket}.{domain}
            </a>
            , to anyone who may read it.
          </>
        ) : (
          'Serves the bucket as a website on <bucket>.<OBJELITH_WEBSITE_DOMAIN>, to anyone who may read it.'
        )
      }
      status={q.data !== undefined && (current ? <Status level="ok">On</Status> : <Status level="off">Off</Status>)}
    >
      <Loading query={q}>
        {() => (
          <form
            className="flex flex-wrap items-end gap-3"
            onSubmit={(ev) => {
              ev.preventDefault()
              save.mutate(websiteXml({ index: i, error: e }), { onSuccess: () => (setIndex(null), setError(null)) })
            }}
          >
            <Field className="w-auto">
              <FieldLabel htmlFor="web-index">Index document</FieldLabel>
              <Input id="web-index" required value={i} onChange={(ev) => setIndex(ev.target.value)} className="w-44" />
            </Field>
            <Field className="w-auto">
              <FieldLabel htmlFor="web-error">Error document</FieldLabel>
              <Input id="web-error" placeholder="Optional" value={e} onChange={(ev) => setError(ev.target.value)} className="w-44" />
            </Field>
            <Button type="submit" disabled={save.isPending || (current != null && index == null && error == null)}>
              {current ? 'Save' : 'Turn on'}
            </Button>
          </form>
        )}
      </Loading>
    </Section>
  )
}

const LOG_FORMATS: [AccessLogging['format'], string][] = [
  ['simple', 'One folder, objects named by time'],
  ['DeliveryTime', 'A folder per day it was delivered'],
  ['EventTime', 'A folder per day of the requests'],
]

function LoggingSection({ bucket }: { bucket: string }) {
  const { client } = useSession()
  const qc = useQueryClient()
  const q = useBucketConfig(bucket, 'logging')
  // Asked again on each visit, so a target bucket made elsewhere moments ago is offered.
  const buckets = useQuery({ queryKey: ['buckets'], queryFn: () => client.buckets(), refetchOnMount: 'always' })
  const may = useMay(bucket)
  const current = accessLogging(q.data)
  const [form, setForm] = useState<AccessLogging | null>(null)
  const f = form ?? current ?? { target: '', prefix: `${bucket}/`, format: 'simple' }
  const targets = (buckets.data ?? []).map((b) => b.name).filter((n) => n !== bucket)
  const save = useAction(
    async (l: AccessLogging | null) => {
      // The server refuses a target whose policy does not let the logging service write there.
      if (l) {
        const policy = await client.getConfig(l.target, 'policy')
        await client.putConfig(l.target, 'policy', JSON.stringify(withLogDelivery(parsePolicy(policy), l.target, l.prefix, bucket)))
        qc.invalidateQueries({ queryKey: configKey(l.target, 'policy') })
      }
      await client.putConfig(bucket, 'logging', accessLoggingXml(l))
    },
    { done: (l) => (l ? `Access logs of ${bucket} now go to ${l.target}.` : `Access logging of ${bucket} turned off.`), invalidate: [configKey(bucket, 'logging')] },
  )
  return (
    <Section
      locked={!may('s3:PutBucketLogging')}
      title="Access logging"
      description={
        current ? (
          <>
            Every request to this bucket leaves a line, in AWS's access log format, in{' '}
            <Link className="text-data underline underline-offset-4" href={bucketHref(current.target, current.prefix.slice(0, current.prefix.lastIndexOf('/') + 1))}>
              {current.target}/{current.prefix}
            </Link>
            , delivered every few minutes.
          </>
        ) : (
          "Every request to this bucket leaves a line, in AWS's access log format, in another bucket you own, delivered every few minutes."
        )
      }
      status={q.data !== undefined && (current ? <Status level="ok">On</Status> : <Status level="off">Off</Status>)}
    >
      <Loading query={q}>
        {() => (
          <form
            className="flex flex-col gap-3"
            onSubmit={(ev) => {
              ev.preventDefault()
              save.mutate(f, { onSuccess: () => setForm(null) })
            }}
          >
            <div className="grid gap-3 sm:grid-cols-2">
              <Field>
                <FieldLabel htmlFor="log-target">Logs go to</FieldLabel>
                <NativeSelect id="log-target" required value={f.target} onChange={(ev) => setForm({ ...f, target: ev.target.value })}>
                  <option value="" disabled>
                    {targets.length ? 'Choose a bucket' : 'Create another bucket first'}
                  </option>
                  {targets.map((t) => (
                    <option key={t}>{t}</option>
                  ))}
                </NativeSelect>
              </Field>
              <Field>
                <FieldLabel htmlFor="log-prefix">Under</FieldLabel>
                <Input id="log-prefix" value={f.prefix} onChange={(ev) => setForm({ ...f, prefix: ev.target.value })} />
              </Field>
            </div>
            <Field>
              <FieldLabel htmlFor="log-format">Arranged as</FieldLabel>
              <NativeSelect id="log-format" value={f.format} onChange={(ev) => setForm({ ...f, format: ev.target.value as AccessLogging['format'] })}>
                {LOG_FORMATS.map(([v, l]) => (
                  <option key={v} value={v}>
                    {l}
                  </option>
                ))}
              </NativeSelect>
              <FieldDescription>Turning it on also lets the logging service write there, in the target's bucket policy.</FieldDescription>
            </Field>
            <div className="flex gap-2">
              <Button type="submit" disabled={save.isPending || !f.target || (current != null && form == null)}>
                {current ? 'Save' : 'Turn on'}
              </Button>
              {current && (
                <Button type="button" variant="outline" disabled={save.isPending} onClick={() => save.mutate(null)}>
                  Turn off
                </Button>
              )}
            </div>
          </form>
        )}
      </Loading>
    </Section>
  )
}

const CORS_TEMPLATE = `<CORSConfiguration>
  <CORSRule>
    <AllowedOrigin>https://example.com</AllowedOrigin>
    <AllowedMethod>GET</AllowedMethod>
    <AllowedMethod>PUT</AllowedMethod>
    <AllowedHeader>*</AllowedHeader>
    <ExposeHeader>ETag</ExposeHeader>
    <MaxAgeSeconds>3600</MaxAgeSeconds>
  </CORSRule>
</CORSConfiguration>`

function CorsSection({ bucket }: { bucket: string }) {
  const q = useBucketConfig(bucket, 'cors')
  const save = useSave(bucket, 'cors', 'CORS rules saved.')
  const may = useMay(bucket)
  const rules = q.data ? (q.data.match(/<CORSRule>/g) ?? []).length : 0
  const origins = q.data ? [...new Set([...q.data.matchAll(/<AllowedOrigin>([^<]*)<\/AllowedOrigin>/g)].map((m) => m[1]))] : []
  return (
    <Section
      locked={!may('s3:PutBucketCORS')}
      title="CORS"
      description="Lets web pages on other sites call this bucket from the browser."
      status={q.data !== undefined && (rules ? <Status level="ok">{plural(rules, 'rule')}</Status> : <Status level="off">Off</Status>)}
      open={
        <RawEditor
          locked={!may('s3:PutBucketCORS')}
          title={`CORS rules of ${bucket}`}
          description="A CORSConfiguration document, as S3 takes it."
          kind="xml"
          value={q.data ?? null}
          template={CORS_TEMPLATE}
          busy={save.isPending}
          onSave={(b) => save.mutateAsync(b)}
          onClear={may('s3:PutBucketCORS') ? () => save.mutateAsync(null) : undefined}
        />
      }
    >
      {origins.length > 0 && <p className="text-sm text-muted-foreground">Allowed origins: {origins.join(', ')}</p>}
    </Section>
  )
}

function PublicBlockSection({ bucket }: { bucket: string }) {
  const q = useBucketConfig(bucket, 'publicAccessBlock')
  const save = useSave(bucket, 'publicAccessBlock', 'Public access settings saved.')
  const may = useMay(bucket)
  const current = block(q.data)
  const on = BLOCKS.filter(([k]) => current[k]).length
  return (
    <Section
      locked={!may('s3:PutBucketPublicAccessBlock')}
      title="Block public access"
      description="Guards against making the bucket public by mistake, whatever its policy or ACLs say."
      status={q.data !== undefined && (on === BLOCKS.length ? <Status level="ok">All blocked</Status> : on ? <Status level="warn">{on} of 4</Status> : <Status level="off">Off</Status>)}
    >
      <Loading query={q}>
        {() => (
          <ul className="grid gap-3 sm:grid-cols-2">
            {BLOCKS.map(([k, label, detail]) => (
              <li key={k} className="flex items-start gap-3">
                <Switch id={k} checked={current[k]} disabled={save.isPending || !may('s3:PutBucketPublicAccessBlock')} onCheckedChange={(v) => save.mutate(blockXml({ ...current, [k]: v } as Block))} />
                <label htmlFor={k} className="flex flex-col gap-0.5 text-sm">
                  <span className="font-medium">{label}</span>
                  <span className="text-muted-foreground">{detail}</span>
                </label>
              </li>
            ))}
          </ul>
        )}
      </Loading>
    </Section>
  )
}

function DangerSection({ bucket }: { bucket: string }) {
  const { client } = useSession()
  const qc = useQueryClient()
  const confirm = useConfirm()
  const [, navigate] = useLocation()
  const [busy, setBusy] = useState<string | null>(null)
  const may = useMay(bucket)

  const empty = async () => {
    if (!(await confirm({ title: `Empty ${bucket}?`, detail: 'Every object and every earlier version is deleted for good. Locked versions stay.', action: 'Empty bucket' }))) return
    setBusy('Emptying…')
    let done = 0
    const failed: string[] = []
    try {
      let after: { key: string; id: string } | null = null
      do {
        const page = await client.versions(bucket, '', after, '')
        const res = await client.deleteObjects(bucket, page.versions.map((v) => ({ key: v.key, id: v.id })))
        failed.push(...res.map((f) => `${f.key}: ${f.message}`))
        done += page.versions.length - res.length
        setBusy(`Deleted ${plural(done, 'version')}…`)
        after = page.next
      } while (after)
      if (failed.length) notify.error(new Error(`${plural(failed.length, 'version')} stayed, as ${failed[0]}`))
      else notify.ok(`Emptied ${bucket}: ${plural(done, 'version')} deleted.`)
    } catch (e) {
      notify.error(e)
    } finally {
      setBusy(null)
      qc.invalidateQueries({ queryKey: ['list', bucket] })
      qc.invalidateQueries({ queryKey: ['usage'] })
    }
  }

  const remove = async () => {
    if (!(await confirm({ title: `Delete bucket ${bucket}?`, detail: 'Only an empty bucket can be deleted. Its settings go with it.', action: 'Delete bucket' }))) return
    try {
      await client.deleteBucket(bucket)
      notify.ok(`Deleted bucket ${bucket}.`)
      qc.invalidateQueries({ queryKey: ['buckets'] })
      navigate('/buckets')
    } catch (e) {
      notify.error(e)
    }
  }

  return (
    <Section title="Delete" description="Emptying deletes every object version, delete markers included; a bucket must be empty before it can be deleted." className="border-destructive/40">
      <div className="flex flex-wrap items-center gap-2">
        <Button variant="outline" disabled={!!busy || !may('s3:DeleteObjectVersion')} onClick={empty}>
          {busy ? <Spinner data-icon="inline-start" /> : <Trash2Icon data-icon="inline-start" />}
          {busy ?? 'Empty bucket'}
        </Button>
        <Button variant="destructive" disabled={!!busy || !may('s3:DeleteBucket')} onClick={remove}>
          Delete bucket
        </Button>
      </div>
    </Section>
  )
}

// Columns rather than a grid, so a short card does not stretch to the height of its neighbour.
function Settings({ bucket }: { bucket: string }) {
  return (
    <div className="gap-4 lg:columns-2 [&>*]:mb-4 [&>*]:break-inside-avoid">
      <VersioningSection bucket={bucket} />
      <LockSection bucket={bucket} />
      <EncryptionSection bucket={bucket} />
      <QuotaSection bucket={bucket} />
      <RateSection bucket={bucket} />
      <TagsSection bucket={bucket} />
      <WebsiteSection bucket={bucket} />
      <LoggingSection bucket={bucket} />
      <CorsSection bucket={bucket} />
      <PublicBlockSection bucket={bucket} />
      <DangerSection bucket={bucket} />
    </div>
  )
}

const ACCESS_LABEL: Record<Anonymous['access'], string> = { read: 'Read and list', write: 'Write only', readwrite: 'Read, list and write' }

function AnonymousSection({ bucket }: { bucket: string }) {
  const q = useBucketConfig(bucket, 'policy')
  const save = useSave(bucket, 'policy', 'Anonymous access saved.')
  const may = useMay(bucket)
  const confirm = useConfirm()
  const [prefix, setPrefix] = useState('')
  const [access, setAccess] = useState<Anonymous['access']>('read')
  const policy = parsePolicy(q.data)
  const rules = anonymous(policy)
  const without = (r: Anonymous) => rules.filter((x) => x.prefix !== r.prefix)
  // A policy left with no statement is deleted.
  const removable = (r: Anonymous) => may(withAnonymous(policy, bucket, without(r)).Statement.length ? 's3:PutBucketPolicy' : 's3:DeleteBucketPolicy')
  const store = (next: Anonymous[]) => {
    const p = withAnonymous(policy, bucket, next)
    save.mutate(p.Statement.length ? JSON.stringify(p) : null)
  }
  return (
    <Section
      title="Anonymous access"
      description="What anyone, without keys, may do under a prefix. Anonymous reads make plain links work, as for a website or downloads."
      status={q.data !== undefined && (rules.length ? <Status level="warn">Public</Status> : <Status level="ok">Private</Status>)}
    >
      {!may('s3:PutBucketPolicy') && <LockedNote removable={rules.some(removable)} />}
      <Loading query={q}>
        {() => (
          <>
            {rules.length > 0 && (
              <ul className="divide-y rounded-md border">
                {rules.map((r) => (
                  <li key={r.prefix} className="flex items-center gap-3 px-3 py-2 text-sm">
                    <GlobeIcon className="size-4 text-warn" />
                    <span className="font-mono">{r.prefix ? `${r.prefix}*` : 'Whole bucket'}</span>
                    <span className="text-muted-foreground">{ACCESS_LABEL[r.access]}</span>
                    <Button
                      variant="ghost"
                      size="icon-sm"
                      className="ml-auto"
                      aria-label="Copy public address"
                      onClick={() => navigator.clipboard.writeText(`${location.origin}/${bucket}/${r.prefix}`).then(() => notify.ok('Address copied.'))}
                    >
                      <CopyIcon />
                    </Button>
                    <Button
                      variant="ghost"
                      size="icon-sm"
                      aria-label={`Remove anonymous access to ${r.prefix || 'the bucket'}`}
                      disabled={save.isPending || !removable(r)}
                      onClick={() => store(without(r))}
                    >
                      <XIcon />
                    </Button>
                  </li>
                ))}
              </ul>
            )}
            <Locked locked={!may('s3:PutBucketPolicy')}>
              <form
                className="flex flex-wrap items-end gap-3"
                onSubmit={async (e) => {
                  e.preventDefault()
                  if (!(await confirm({ title: `Open ${prefix ? `${prefix}*` : bucket} to anyone?`, detail: 'Anyone who can reach the server gets this access, without keys.', action: 'Allow' }))) return
                  store([...rules.filter((r) => r.prefix !== prefix), { prefix, access }])
                  setPrefix('')
                }}
              >
                <Field className="w-auto">
                  <FieldLabel htmlFor="anon-prefix">Prefix</FieldLabel>
                  <Input id="anon-prefix" placeholder="Empty for the whole bucket" value={prefix} onChange={(e) => setPrefix(e.target.value)} className="w-64" />
                </Field>
                <Field className="w-auto">
                  <FieldLabel htmlFor="anon-access">Access</FieldLabel>
                  <NativeSelect id="anon-access" value={access} onChange={(e) => setAccess(e.target.value as Anonymous['access'])}>
                    {Object.entries(ACCESS_LABEL).map(([k, v]) => (
                      <option key={k} value={k}>
                        {v}
                      </option>
                    ))}
                  </NativeSelect>
                </Field>
                <Button type="submit" variant="outline" disabled={save.isPending}>
                  <PlusIcon data-icon="inline-start" />
                  Add rule
                </Button>
              </form>
            </Locked>
          </>
        )}
      </Loading>
    </Section>
  )
}

const POLICY_TEMPLATE = (bucket: string) =>
  JSON.stringify({ Version: '2012-10-17', Statement: [{ Effect: 'Allow', Principal: { AWS: ['*'] }, Action: ['s3:GetObject'], Resource: [`arn:aws:s3:::${bucket}/public/*`] }] }, null, 2)

function PolicySection({ bucket }: { bucket: string }) {
  const q = useBucketConfig(bucket, 'policy')
  const save = useSave(bucket, 'policy', 'Bucket policy saved.')
  const may = useMay(bucket)
  const n = q.data ? parsePolicy(q.data).Statement.length : 0
  return (
    <Section
      locked={!may('s3:PutBucketPolicy')}
      removable={!!q.data && may('s3:DeleteBucketPolicy')}
      title="Bucket policy"
      description="The full policy, for rules beyond anonymous access: other accounts, IP ranges, conditions."
      status={q.data !== undefined && <Status level={n ? 'ok' : 'off'}>{n ? plural(n, 'statement') : 'None'}</Status>}
      open={
        <RawEditor
          locked={!may('s3:PutBucketPolicy')}
          title={`Policy of ${bucket}`}
          description="An IAM policy document in JSON. Statements need a Principal."
          kind="json"
          value={q.data ?? null}
          template={POLICY_TEMPLATE(bucket)}
          busy={save.isPending}
          onSave={(b) => save.mutateAsync(b)}
          onClear={may('s3:DeleteBucketPolicy') ? () => save.mutateAsync(null) : undefined}
        />
      }
    >
      {q.data && <pre className="max-h-72 overflow-auto rounded-md bg-muted p-3 font-mono text-xs">{JSON.stringify(parsePolicy(q.data), null, 2)}</pre>}
    </Section>
  )
}

function WhoSection({ bucket }: { bucket: string }) {
  const { client, root } = useSession()
  const users = useQuery({ queryKey: ['users'], queryFn: () => client.admin<User[]>('GET', 'users'), enabled: root })
  const policies = useQuery({ queryKey: ['policies'], queryFn: () => client.admin<Policy[]>('GET', 'policies'), enabled: root })
  const groups = useQuery({ queryKey: ['groups'], queryFn: () => client.admin<Group[]>('GET', 'groups'), enabled: root })
  if (!root) return null
  if (!users.data || !policies.data || !groups.data) return <Skeleton className="h-24" />
  const granting = policies.data.filter((p) => reaches(p.policy as PolicyDoc, bucket)).map((p) => p.name)
  const who = users.data
    .map((u) => ({ id: u.id, policies: [...new Set([...u.policies, ...groups.data.filter((g) => u.groups.includes(g.name)).flatMap((g) => g.policies)])] }))
    .filter((u) => u.policies.some((p) => granting.includes(p)) || u.policies.length === 0)
  return (
    <Section title="Users with access" description="Users whose policies, their own or their groups', name this bucket or every bucket, and users with no policy, who reach the buckets they own.">
      <Facts items={[['Policies', granting.length ? granting.join(', ') : 'None name it']]} />
      <ul className="flex flex-wrap gap-2">
        {who.map((u) => (
          <li key={u.id} className="rounded-md border bg-background px-2 py-1 text-sm">
            {u.id}
            <span className="ml-2 text-muted-foreground">{u.policies.join(', ') || 'own buckets'}</span>
          </li>
        ))}
      </ul>
    </Section>
  )
}

function Access({ bucket }: { bucket: string }) {
  return (
    <div className="flex flex-col gap-4">
      <AnonymousSection bucket={bucket} />
      <PolicySection bucket={bucket} />
      <WhoSection bucket={bucket} />
    </div>
  )
}

export default function Bucket({ bucket, tab }: { bucket: string; tab: BucketTab }) {
  const v = useBucketConfig(bucket, 'versioning')
  if (v.error instanceof ApiError && v.error.code === 'NoSuchBucket') return <MissingBucket bucket={bucket} error={v.error} />
  return (
    <Page wide>
      <BucketHeader bucket={bucket} current={tab} />
      {tab === 'settings' && <Settings bucket={bucket} />}
      {tab === 'access' && <Access bucket={bucket} />}
      {(tab === 'lifecycle' || tab === 'events' || tab === 'replication') && (
        <Suspense fallback={<Skeleton className="h-40" />}>
          <Rules bucket={bucket} tab={tab} />
        </Suspense>
      )}
      {tab === 'activity' && (
        <Suspense fallback={<Skeleton className="h-40" />}>
          <Activity bucket={bucket} />
        </Suspense>
      )}
    </Page>
  )
}
