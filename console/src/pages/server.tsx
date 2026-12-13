import { useRef, useState } from 'react'
import { useQueryClient } from '@tanstack/react-query'
import { CopyIcon, DownloadIcon, PencilIcon, PlusIcon, RotateCwIcon, Trash2Icon, UploadIcon } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '@/components/ui/dialog'
import { Field, FieldDescription, FieldError, FieldGroup, FieldLabel } from '@/components/ui/field'
import { Input } from '@/components/ui/input'
import { Skeleton } from '@/components/ui/skeleton'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table'
import { Facts, NativeSelect, Section } from '@/components/kit'
import { Page, PageHeader } from '@/components/page'
import { Problem } from '@/components/problem'
import { Status } from '@/components/status'
import type { Config, From, General } from '@/lib/api'
import { useEncryption, useRemoteBuckets, useServerConfig, useSite, useTls, useVaultKeys } from '@/lib/bucket'
import { notify, useAction, useConfirm } from '@/lib/feedback'
import { bytes, count, date, plural } from '@/lib/format'
import { useSession } from '@/lib/session'

const FEATURES: [string, string, (has: (n: string) => boolean) => boolean][] = [
  ['HTTPS', 'OBJELITH_TLS_CERT or OBJELITH_TLS_ACME_DOMAINS', (h) => h('OBJELITH_TLS_CERT') || h('OBJELITH_TLS_ACME_DOMAINS')],
  ['Encryption at rest', 'OBJELITH_KMS_VAULT_ENDPOINT or OBJELITH_KMS_SECRET', (h) => h('OBJELITH_KMS_VAULT_ENDPOINT') || h('OBJELITH_KMS_SECRET')],
  ['Single sign-on', 'OBJELITH_OIDC_ISSUER', (h) => h('OBJELITH_OIDC_ISSUER')],
  ['Audit log', 'OBJELITH_AUDIT_WEBHOOK_ENDPOINT', (h) => h('OBJELITH_AUDIT_WEBHOOK_ENDPOINT')],
  ['Static websites', 'OBJELITH_WEBSITE_DOMAIN', (h) => h('OBJELITH_WEBSITE_DOMAIN')],
  ['Protected metrics', 'OBJELITH_METRICS_TOKEN', (h) => h('OBJELITH_METRICS_TOKEN')],
  ['Request limit', 'OBJELITH_MAX_REQUESTS', (h) => h('OBJELITH_MAX_REQUESTS')],
]

type Kind = 'webhook' | 'kafka' | 'nats' | 'mqtt' | 'redis' | 'postgres' | 'amqp' | 'remote' | 'tier'
type Spec = { key: string; label: string; hint?: string; secret?: boolean; optional?: boolean; type?: string; options?: string[] }

// The fields the admin API's connections/<kind>/<id> takes; a tier's remote and bucket become its ARN.
/** What a kind is called mid-sentence: its noun, or its label for product names. */
const noun = (k: { label: string; noun?: string }) => k.noun ?? k.label

const KINDS: Record<Kind, { label: string; noun?: string; id: string; fields: Spec[] }> = {
  webhook: {
    label: 'Webhook',
    noun: 'webhook',
    id: 'Target ID',
    fields: [
      { key: 'endpoint', label: 'URL', type: 'url', hint: 'Each event record is POSTed here as JSON.' },
      { key: 'auth_token', label: 'Bearer token', secret: true, optional: true },
    ],
  },
  kafka: {
    label: 'Kafka',
    id: 'Target ID',
    fields: [
      { key: 'brokers', label: 'Brokers', hint: 'host:port, separated by commas.' },
      { key: 'topic', label: 'Topic' },
      { key: 'tls', label: 'TLS', options: ['off', 'on'] },
      { key: 'sasl_username', label: 'SASL user', optional: true },
      { key: 'sasl_password', label: 'SASL password', secret: true, optional: true },
      { key: 'sasl_mechanism', label: 'SASL mechanism', options: ['PLAIN', 'SCRAM-SHA-256', 'SCRAM-SHA-512'] },
    ],
  },
  nats: {
    label: 'NATS',
    id: 'Target ID',
    fields: [
      { key: 'address', label: 'Address', hint: 'host:port' },
      { key: 'subject', label: 'Subject' },
      { key: 'tls', label: 'TLS', options: ['off', 'on'] },
      { key: 'token', label: 'Token', secret: true, optional: true },
      { key: 'username', label: 'User', optional: true },
      { key: 'password', label: 'Password', secret: true, optional: true },
      { key: 'jetstream', label: 'JetStream', options: ['off', 'on'], hint: 'Wait until a stream has stored each record.' },
    ],
  },
  mqtt: {
    label: 'MQTT',
    id: 'Target ID',
    fields: [
      { key: 'address', label: 'Broker', hint: 'host:port' },
      { key: 'topic', label: 'Topic' },
      { key: 'qos', label: 'Delivery', options: ['1', '0'], hint: 'QoS 1: the broker acknowledges each record. QoS 0: at most once.' },
      { key: 'tls', label: 'TLS', options: ['off', 'on'] },
      { key: 'username', label: 'User', optional: true },
      { key: 'password', label: 'Password', secret: true, optional: true },
    ],
  },
  redis: {
    label: 'Redis',
    id: 'Target ID',
    fields: [
      { key: 'address', label: 'Address', hint: 'host:port' },
      { key: 'key', label: 'Key' },
      { key: 'format', label: 'Keeps', options: ['access', 'namespace'], hint: 'access: every record, in a list. namespace: a hash of each object’s latest record.' },
      { key: 'tls', label: 'TLS', options: ['off', 'on'] },
      { key: 'username', label: 'User', optional: true },
      { key: 'password', label: 'Password', secret: true, optional: true },
    ],
  },
  postgres: {
    label: 'PostgreSQL',
    id: 'Target ID',
    fields: [
      { key: 'address', label: 'Address', hint: 'host:port' },
      { key: 'database', label: 'Database', optional: true, hint: 'The user’s name if empty.' },
      { key: 'table', label: 'Table', hint: 'Created if missing.' },
      { key: 'format', label: 'Keeps', options: ['access', 'namespace'], hint: 'access: a row per record. namespace: a row per object, its latest record.' },
      { key: 'tls', label: 'TLS', options: ['off', 'on'] },
      { key: 'username', label: 'User' },
      { key: 'password', label: 'Password', secret: true, optional: true },
    ],
  },
  amqp: {
    label: 'AMQP',
    id: 'Target ID',
    fields: [
      { key: 'address', label: 'Broker', hint: 'host:port' },
      { key: 'vhost', label: 'Virtual host', optional: true, hint: '/ if empty.' },
      { key: 'exchange', label: 'Exchange', optional: true, hint: 'Empty for the default exchange, which routes to the queue named by the routing key; that queue is created if missing.' },
      { key: 'exchange_type', label: 'Exchange type', optional: true, hint: 'Given, the exchange is created if missing.' },
      { key: 'routing_key', label: 'Routing key' },
      { key: 'tls', label: 'TLS', options: ['off', 'on'] },
      { key: 'username', label: 'User', optional: true, hint: 'guest if empty.' },
      { key: 'password', label: 'Password', secret: true, optional: true },
    ],
  },
  remote: {
    label: 'Remote server',
    noun: 'remote server',
    id: 'Remote ID',
    fields: [
      { key: 'endpoint', label: 'Endpoint', type: 'url', hint: 'Any S3 server, such as https://s3.example.com.' },
      { key: 'access_key', label: 'Access key' },
      { key: 'secret_key', label: 'Secret key', secret: true },
    ],
  },
  tier: {
    label: 'Tier',
    noun: 'tier',
    id: 'Storage class',
    fields: [
      { key: 'remote', label: 'Remote server' },
      { key: 'bucket', label: 'Bucket on it', hint: 'Objects moved to this class go to this bucket.' },
    ],
  },
}

// The setting a field stands for, as the server names it; tiers are added and removed whole.
const PREFIX: Record<Exclude<Kind, 'tier'>, string> = { remote: 'REMOTE', webhook: 'NOTIFY_WEBHOOK', kafka: 'NOTIFY_KAFKA', nats: 'NOTIFY_NATS', mqtt: 'NOTIFY_MQTT', redis: 'NOTIFY_REDIS', postgres: 'NOTIFY_POSTGRES', amqp: 'NOTIFY_AMQP' }

// Adds a connection, or with `editing` changes one, starting from its settings but its secrets,
// which the server keeps unless new ones are typed.
function AddConnection({ kinds, remotes, editing, settings, onClose }: { kinds: [Kind, ...Kind[]]; remotes: string[]; editing?: string; settings: Config['settings']; onClose: () => void }) {
  const { client } = useSession()
  const [kind, setKind] = useState(kinds[0])
  const [id, setId] = useState(editing ?? '')
  const [values, setValues] = useState<Record<string, string>>(() => {
    if (!editing || kind === 'tier') return {}
    const stored = (f: Spec) => settings.find((s) => s.name === `OBJELITH_${PREFIX[kind]}_${f.key.toUpperCase()}_${editing}`)?.value
    return Object.fromEntries(KINDS[kind].fields.filter((f) => !f.secret).map((f) => [f.key, stored(f) ?? '']))
  })
  const spec = KINDS[kind]
  const options = (f: Spec) => (kind === 'tier' && f.key === 'remote' ? remotes : f.options)
  const value = (f: Spec) => values[f.key] ?? options(f)?.[0] ?? ''
  const tierBuckets = useRemoteBuckets(kind === 'tier' ? (values.remote ?? remotes[0] ?? '') : '')
  const add = useAction(
    () => {
      const fields = Object.fromEntries(spec.fields.filter((f) => !(editing && f.secret && !value(f))).map((f) => [f.key, value(f)]))
      const body = kind === 'tier' ? { arn: `arn:objelith:s3::${fields.remote}:${fields.bucket}` } : fields
      return client.admin('PUT', `connections/${kind}/${id}`, body)
    },
    { done: () => `${editing ? 'Saved' : 'Added'} ${noun(spec)} ${id}.`, invalidate: [['server-config']] },
  )
  const idBad = id !== '' && !/^[A-Za-z0-9_]{1,64}$/.test(id)
  return (
    <Dialog open onOpenChange={(o) => !o && onClose()}>
      <DialogContent className="sm:max-w-lg">
        <form
          className="flex flex-col gap-6"
          onSubmit={(e) => {
            e.preventDefault()
            add.mutate(undefined, { onSuccess: onClose })
          }}
        >
          <DialogHeader>
            <DialogTitle>{editing ? `Change ${noun(spec)} ${editing}` : `Add ${kinds.length > 1 ? 'event target' : noun(spec)}`}</DialogTitle>
            <DialogDescription>Every node uses it at once, and keeps it across restarts.</DialogDescription>
          </DialogHeader>
          <FieldGroup>
            <div className="grid gap-4 sm:grid-cols-2">
              {kinds.length > 1 && (
                <Field>
                  <FieldLabel htmlFor="conn-kind">Kind</FieldLabel>
                  <NativeSelect id="conn-kind" value={kind} onChange={(e) => setKind(e.target.value as Kind)}>
                    {kinds.map((k) => (
                      <option key={k} value={k}>
                        {KINDS[k].label}
                      </option>
                    ))}
                  </NativeSelect>
                </Field>
              )}
              <Field data-invalid={idBad || undefined}>
                <FieldLabel htmlFor="conn-id">{spec.id}</FieldLabel>
                <Input id="conn-id" autoFocus={!editing} readOnly={!!editing} required spellCheck={false} value={id} onChange={(e) => setId(e.target.value)} aria-invalid={idBad} className="font-mono" />
                {idBad && <FieldError>Letters, digits and _ only, up to 64.</FieldError>}
              </Field>
            </div>
            {spec.fields.map((f) => {
              const opts = options(f)
              return (
                <Field key={`${kind}-${f.key}`}>
                  <FieldLabel htmlFor={`conn-${f.key}`}>
                    {f.label}
                    {f.optional && ' (optional)'}
                  </FieldLabel>
                  {opts ? (
                    <NativeSelect id={`conn-${f.key}`} required value={value(f)} onChange={(e) => setValues((v) => ({ ...v, [f.key]: e.target.value }))}>
                      {opts.map((o) => (
                        <option key={o}>{o}</option>
                      ))}
                    </NativeSelect>
                  ) : (
                    <Input
                      id={`conn-${f.key}`}
                      list={kind === 'tier' && f.key === 'bucket' ? 'conn-buckets' : undefined}
                      type={f.secret ? 'password' : (f.type ?? 'text')}
                      required={!f.optional && !(editing && f.secret)}
                      placeholder={editing && f.secret ? 'Unchanged' : undefined}
                      spellCheck={false}
                      autoComplete="off"
                      value={value(f)}
                      onChange={(e) => setValues((v) => ({ ...v, [f.key]: e.target.value }))}
                      className="font-mono"
                    />
                  )}
                  {f.hint && <FieldDescription>{f.hint}</FieldDescription>}
                  {kind === 'tier' && f.key === 'bucket' && (
                    <datalist id="conn-buckets">
                      {tierBuckets.map((b) => (
                        <option key={b} value={b} />
                      ))}
                    </datalist>
                  )}
                </Field>
              )
            })}
          </FieldGroup>
          <DialogFooter>
            <Button type="submit" disabled={add.isPending || idBad || (kind === 'tier' && !remotes.length)}>
              {editing ? 'Save' : `Add ${noun(spec)}`}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  )
}

// Removes one added here; the environment's stay, so they show where they come from instead.
function RemoveCell({ kind, id, from, onEdit }: { kind: Kind; id: string; from: From; onEdit?: () => void }) {
  const { client } = useSession()
  const confirm = useConfirm()
  const label = noun(KINDS[kind])
  const remove = useAction(() => client.admin('DELETE', `connections/${kind}/${id}`), { done: () => `Removed ${label} ${id}.`, invalidate: [['server-config']] })
  return (
    <TableCell className="w-0 text-right">
      {from === 'admin' ? (
        <div className="flex justify-end gap-1">
        {onEdit && (
          <Button variant="ghost" size="icon-sm" aria-label={`Change ${id}`} onClick={onEdit}>
            <PencilIcon />
          </Button>
        )}
        <Button
          variant="ghost"
          size="icon-sm"
          aria-label={`Remove ${id}`}
          disabled={remove.isPending}
          onClick={async () => {
            const detail = kind === 'remote' ? 'Replication rules sending to it wait until a remote with this ID is added again.' : kind === 'tier' ? 'Objects already moved to it stay there but cannot be read until it is added again.' : 'Records for it wait until a target with this ID is added again.'
            if (await confirm({ title: `Remove ${label} ${id}?`, detail, action: `Remove ${label}` })) remove.mutate()
          }}
        >
          <Trash2Icon />
        </Button>
        </div>
      ) : (
        <span className="text-xs whitespace-nowrap text-muted-foreground">Set at startup</span>
      )}
    </TableCell>
  )
}

// Restarts the node this console talks to and waits until it answers with a new start time.
function RestartButton({ started }: { started: string }) {
  const { client } = useSession()
  const confirm = useConfirm()
  const qc = useQueryClient()
  const restart = useAction(async () => {
    await client.admin('POST', 'restart')
    for (let i = 0; i < 120; i++) {
      await new Promise((r) => setTimeout(r, 500))
      const now = await client.admin<Config>('GET', 'config').catch(() => null)
      if (now && now.started !== started) return
    }
    throw new Error('The node did not come back within a minute. Check its logs.')
  }, { done: () => 'Restarted.' })
  return (
    <Button
      variant="outline"
      size="sm"
      disabled={restart.isPending}
      onClick={async () => {
        const detail = 'Requests in progress are cut off, and it takes a few seconds. In a cluster, only this node restarts; the others go on serving.'
        if (await confirm({ title: 'Restart this node?', detail, action: 'Restart' })) restart.mutate(undefined, { onSettled: () => qc.invalidateQueries() })
      }}
    >
      <RotateCwIcon data-icon="inline-start" className={restart.isPending ? 'animate-spin' : undefined} />
      {restart.isPending ? 'Restarting…' : 'Restart'}
    </Button>
  )
}

function EditGeneral({ g, onClose }: { g: General; onClose: () => void }) {
  const { client } = useSession()
  const [value, setValue] = useState(g.from === 'admin' && !g.secret ? (g.value ?? '') : '')
  const path = `settings/${g.name}`
  const after = g.live ? 'It applies now on every node.' : 'Restart the nodes to apply it.'
  const save = useAction(() => client.admin('PUT', path, { value }), { done: () => `Saved ${g.name}. ${after}`, invalidate: [['server-config']] })
  const reset = useAction(() => client.admin('DELETE', path), { done: () => `${g.name} is back to its default. ${after}`, invalidate: [['server-config']] })
  return (
    <Dialog open onOpenChange={(o) => !o && onClose()}>
      <DialogContent>
        <form
          className="flex flex-col gap-4"
          onSubmit={(e) => {
            e.preventDefault()
            save.mutate(undefined, { onSuccess: onClose })
          }}
        >
          <DialogHeader>
            <DialogTitle className="font-mono text-sm">{g.name}</DialogTitle>
            <DialogDescription>
              {g.about}. {g.live ? 'A change applies at once.' : 'A change applies when the nodes restart.'}
            </DialogDescription>
          </DialogHeader>
          <Field>
            <FieldLabel htmlFor="general-value">Value</FieldLabel>
            <Input
              id="general-value"
              required
              autoFocus
              spellCheck={false}
              autoComplete="off"
              type={g.secret ? 'password' : g.number ? 'number' : 'text'}
              min={g.number ? '0' : undefined}
              step={g.number ? 'any' : undefined}
              placeholder={g.secret && g.from === 'admin' ? 'Set; type a new one to change it' : g.default ? `Default: ${g.default}` : undefined}
              value={value}
              onChange={(e) => setValue(e.target.value)}
            />
          </Field>
          <DialogFooter>
            {g.from === 'admin' && (
              <Button type="button" variant="outline" disabled={reset.isPending} onClick={() => reset.mutate(undefined, { onSuccess: onClose })}>
                Use the default
              </Button>
            )}
            <Button type="submit" disabled={save.isPending}>
              Save
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  )
}

function GeneralSettings({ general }: { general: General[] }) {
  const [editing, setEditing] = useState<General | null>(null)
  return (
    <Section title="General settings" description="Change these here and every node takes them; one the environment sets stays as it is. A change to one marked “on restart” waits for the nodes to restart.">
      {editing && <EditGeneral g={editing} onClose={() => setEditing(null)} />}
      <div className="min-w-0 rounded-lg border">
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>Setting</TableHead>
              <TableHead>Value</TableHead>
              <TableHead>Applies</TableHead>
              <TableHead className="w-10">
                <span className="sr-only">Actions</span>
              </TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {general.map((g) => (
              <TableRow key={g.name}>
                <TableCell className="whitespace-normal">
                  <div>{g.about}</div>
                  <div className="font-mono text-xs text-muted-foreground">{g.name}</div>
                </TableCell>
                <TableCell>
                  {g.value !== null ? <span className="font-mono text-xs">{g.value}</span> : <span className="text-muted-foreground">{g.default ? `${g.default}, the default` : 'Not set'}</span>}
                </TableCell>
                <TableCell className="text-muted-foreground">{g.live ? 'At once' : 'On restart'}</TableCell>
                <TableCell className="text-right">
                  {g.from === 'environment' ? (
                    <span className="text-xs whitespace-nowrap text-muted-foreground">Set at startup</span>
                  ) : (
                    <Button variant="ghost" size="icon-sm" aria-label={`Change ${g.name}`} onClick={() => setEditing(g)}>
                      <PencilIcon />
                    </Button>
                  )}
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      </div>
    </Section>
  )
}

const LABEL = { none: 'Not encrypted', 'SSE-S3': 'SSE-S3', 'SSE-C': 'SSE-C, keys clients keep', 'SSE-KMS': 'SSE-KMS' } as const

// Whether the server can encrypt, a live test of its secret, and what data each key protects.
function SiteReplication({ remotes }: { remotes: Config['remotes'] }) {
  const { client } = useSession()
  const confirm = useConfirm()
  const q = useSite()
  const s = q.data
  const [peer, setPeer] = useState('')
  const chosen = peer || remotes[0]?.id || ''
  const turnOn = useAction(() => client.admin<{ queued: number }>('PUT', 'site', { remote: chosen }), { invalidate: [['site'], ['server-config']] })
  const turnOff = useAction(() => client.admin('DELETE', 'site'), { done: () => 'Site replication is off.', invalidate: [['site'], ['server-config']] })
  const resync = useAction(() => client.admin<{ queued: number }>('POST', 'site/resync'), { invalidate: [['site']] })
  const status = !s ? undefined : !s.site ? (
    <Status level="off">Off</Status>
  ) : s.error ? (
    <Status level="fault">Can't reach the peer</Status>
  ) : s.parked > 0 ? (
    <Status level="warn">Some copies refused</Status>
  ) : s.waiting > 0 || !s.users_synced ? (
    <Status level="warn">Catching up</Status>
  ) : (
    <Status level="ok">In sync</Status>
  )
  return (
    <Section
      title="Site replication"
      description="Mirrors every bucket, object, delete marker, user, policy and group to another objelith, added as a remote server with its root keys. Turn it on there too, naming this server, to mirror both ways. Deleting a bucket or an object version stays on the site where it happened."
      status={status}
      actions={
        s?.site ? (
          <div className="flex gap-2">
            <Button variant="outline" size="sm" disabled={resync.isPending} onClick={() => resync.mutate(undefined, { onSuccess: (r) => notify.ok(`Copying ${plural(r.queued, 'object')} to the peer again.`) })}>
              <RotateCwIcon data-icon="inline-start" />
              Copy everything again
            </Button>
            <Button
              variant="outline"
              size="sm"
              disabled={turnOff.isPending}
              onClick={async () => {
                if (await confirm({ title: 'Turn off site replication?', detail: 'Copies already waiting still go. New buckets, objects and users stay on this site only.', action: 'Turn off' })) turnOff.mutate()
              }}
            >
              Turn off
            </Button>
          </div>
        ) : undefined
      }
    >
      {q.error && <Problem error={q.error} retry={() => q.refetch()} />}
      {!s && !q.error && <Skeleton className="h-16" />}
      {s && !s.site && remotes.length === 0 && <p className="text-sm text-muted-foreground">Add the other site under Remote servers first, with its root access key.</p>}
      {s && !s.site && remotes.length > 0 && (
        <form
          className="flex flex-wrap items-end gap-2"
          onSubmit={(e) => {
            e.preventDefault()
            turnOn.mutate(undefined, { onSuccess: (r) => notify.ok(`Mirroring to ${chosen}. Copying ${plural(r.queued, 'existing object')}.`) })
          }}
        >
          <Field className="w-auto">
            <FieldLabel htmlFor="site-peer">Peer site</FieldLabel>
            <NativeSelect id="site-peer" value={chosen} onChange={(e) => setPeer(e.target.value)}>
              {remotes.map((r) => (
                <option key={r.id} value={r.id}>
                  {r.id} ({r.host})
                </option>
              ))}
            </NativeSelect>
          </Field>
          <Button type="submit" disabled={turnOn.isPending}>
            Turn on
          </Button>
          <FieldDescription className="basis-full">Turning it on switches versioning on in every bucket, and keeps it on.</FieldDescription>
        </form>
      )}
      {s?.site && (
        <>
          <Facts
            items={[
              ['Peer', <span key="p"><span className="font-mono text-xs">{s.site}</span> {s.host}</span>],
              ['Objects waiting to copy', count(s.waiting)],
              ['Copies the peer refused', s.parked ? `${count(s.parked)}, set aside in the delivery queue` : 'None'],
              ['Users, policies and groups', s.users_synced ? 'Same on both sites' : 'Sending changes'],
              ['Buckets', count(s.buckets)],
              ['Last contact', s.last_sync ? date(s.last_sync) : 'Not yet'],
            ]}
          />
          {s.error && <p className="text-sm text-destructive">{s.error}</p>}
        </>
      )}
    </Section>
  )
}

const ABOUT_KMS = {
  vault: 'HashiCorp Vault’s Transit engine wraps each object’s data key with SSE-S3’s key or the SSE-KMS key named, so those keys never leave Vault. SSE-C keys stay with the clients.',
  secret: 'SSE-S3 and every SSE-KMS key id derive their keys from OBJELITH_KMS_SECRET, so a key needs no creating: name it on a bucket or upload. Each object gets its own data key, wrapped by its key. SSE-C keys stay with the clients.',
  none: 'SSE-C keys stay with the clients. SSE-S3 and SSE-KMS need a KMS.',
}

function VaultKeys() {
  const { client } = useSession()
  const q = useVaultKeys(true)
  const [name, setName] = useState('')
  const create = useAction((n: string) => client.admin('POST', `kms/keys/${encodeURIComponent(n)}`), { done: (n) => `Created key ${n}.`, invalidate: [['kms-keys']] })
  const rotate = useAction((n: string) => client.admin('POST', `kms/keys/${encodeURIComponent(n)}/rotate`), { done: (n) => `Key ${n} now wraps with a new version.`, invalidate: [['kms-keys']] })
  return (
    <div className="flex flex-col gap-3">
      {q.error && <Problem error={q.error} retry={() => q.refetch()} />}
      <div className="rounded-lg border">
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>Key</TableHead>
              <TableHead className="text-right">Version</TableHead>
              <TableHead className="w-32">
                <span className="sr-only">Actions</span>
              </TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {q.data?.keys.length === 0 && (
              <TableRow>
                <TableCell colSpan={3} className="text-muted-foreground">
                  No keys yet.
                </TableCell>
              </TableRow>
            )}
            {q.data?.keys.map((k) => (
              <TableRow key={k.name}>
                <TableCell className="font-mono text-xs">{k.name}</TableCell>
                <TableCell className="text-right tabular-nums">{k.version}</TableCell>
                <TableCell className="text-right">
                  <Button variant="ghost" size="sm" disabled={rotate.isPending} onClick={() => rotate.mutate(k.name)}>
                    Rotate
                  </Button>
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      </div>
      <form
        className="flex flex-wrap items-end gap-3"
        onSubmit={(e) => {
          e.preventDefault()
          create.mutate(name, { onSuccess: () => setName('') })
        }}
      >
        <Field className="w-auto">
          <FieldLabel htmlFor="kms-new">New key</FieldLabel>
          <Input id="kms-new" required pattern="[A-Za-z0-9._\-]+" spellCheck={false} value={name} onChange={(e) => setName(e.target.value)} className="w-56 font-mono" />
        </Field>
        <Button type="submit" variant="outline" disabled={create.isPending}>
          <PlusIcon data-icon="inline-start" />
          Create key
        </Button>
        <FieldDescription className="basis-full">Rotating gives a key a new version for new objects; older versions still unwrap. A rotation batch job re-wraps existing objects with the new version.</FieldDescription>
      </form>
    </div>
  )
}

function TlsCertificate() {
  const { client } = useSession()
  const q = useTls()
  const r = q.data
  const renew = useAction(() => client.admin('POST', 'tls/renew'), { done: () => 'Got a new certificate.', invalidate: [['tls']] })
  const status = !r ? undefined : r.source === 'none' ? <Status level="off">Off</Status> : r.error ? <Status level="fault">Renewal failing</Status> : r.certificate ? <Status level="ok">Serving</Status> : <Status level="warn">Ordering</Status>
  const cert = r?.certificate
  return (
    <Section
      title="TLS certificate"
      description={
        r?.source === 'acme'
          ? `Ordered from ${r.directory} for the domains in OBJELITH_TLS_ACME_DOMAINS, proved on this port with the TLS-ALPN-01 challenge, and renewed when a third of its lifetime is left. Each server keeps its own.`
          : r?.source === 'files'
            ? 'Read from OBJELITH_TLS_CERT and OBJELITH_TLS_KEY; replaced files are picked up within 10 seconds.'
            : 'The server speaks plain HTTP. Set OBJELITH_TLS_ACME_DOMAINS to get a certificate from Let’s Encrypt, or OBJELITH_TLS_CERT and OBJELITH_TLS_KEY to use your own, and restart.'
      }
      status={status}
      actions={
        r?.source === 'acme' && (
          <Button variant="outline" size="sm" disabled={renew.isPending} onClick={() => renew.mutate()}>
            <RotateCwIcon data-icon="inline-start" />
            {renew.isPending ? 'Renewing…' : 'Renew now'}
          </Button>
        )
      }
    >
      {q.error && <Problem error={q.error} retry={() => q.refetch()} />}
      {r?.error && <p className="text-sm text-destructive">Last attempt failed: {r.error}</p>}
      {cert && (
        <Facts
          items={[
            ['Names', cert.names.join(', ')],
            ['Issuer', cert.issuer],
            ['Valid', `${date(cert.not_before)} to ${date(cert.not_after)}`],
            ...(r?.renews ? [['Renews', r.window ? `${date(r.renews)}, in the window the CA suggests: ${date(r.window.start)} to ${date(r.window.end)}` : date(r.renews)] as [string, string]] : []),
          ]}
        />
      )}
    </Section>
  )
}

function EncryptionStatus() {
  const q = useEncryption()
  const r = q.data
  const status = !r ? undefined : !r.configured ? <Status level="off">Off</Status> : r.test === 'ok' ? <Status level="ok">Working</Status> : <Status level="fault">Failing</Status>
  return (
    <Section
      title="Encryption"
      description={ABOUT_KMS[r?.kms ?? 'secret']}
      status={status}
      actions={
        <Button variant="outline" size="sm" disabled={q.isFetching} onClick={() => q.refetch()}>
          <RotateCwIcon data-icon="inline-start" />
          Test again
        </Button>
      }
    >
      {q.error && <Problem error={q.error} retry={() => q.refetch()} />}
      {!r && !q.error && <Skeleton className="h-24" />}
      {r && !r.configured && (
        <p className="text-sm text-muted-foreground">
          Set OBJELITH_KMS_VAULT_ENDPOINT and a token or AppRole to keep keys in HashiCorp Vault, or OBJELITH_KMS_SECRET, 32 random bytes in base64, and restart to encrypt with SSE-S3 and SSE-KMS. Keep a copy of the secret: objects encrypted with it can't be read without it.
        </p>
      )}
      {r?.kms === 'vault' && <Facts items={[['KMS', `HashiCorp Vault at ${r.endpoint}`]]} />}
      {r?.kms === 'vault' && <VaultKeys />}
      {r?.configured && r.test !== 'ok' && <p className="text-sm text-destructive">Wrapping and unwrapping a data key failed: {r.test}</p>}
      {r && (
        <div className="grid gap-4 md:grid-cols-2">
          <div className="min-w-0 rounded-lg border">
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Stored data</TableHead>
                  <TableHead className="text-right">Versions</TableHead>
                  <TableHead className="text-right">Size</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {r.versions.length === 0 && (
                  <TableRow>
                    <TableCell colSpan={3} className="text-muted-foreground">
                      No objects yet.
                    </TableCell>
                  </TableRow>
                )}
                {r.versions.map((v) => (
                  <TableRow key={`${v.encryption}:${v.key ?? ''}`}>
                    <TableCell>
                      {LABEL[v.encryption]}
                      {v.key && <span className="ml-2 font-mono text-xs">{v.key}</span>}
                    </TableCell>
                    <TableCell className="text-right">{count(v.versions)}</TableCell>
                    <TableCell className="text-right">{bytes(v.bytes)}</TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </div>
          <div className="min-w-0 rounded-lg border">
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Bucket</TableHead>
                  <TableHead>Encrypts new objects with</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {r.buckets.length === 0 && (
                  <TableRow>
                    <TableCell colSpan={2} className="text-muted-foreground">
                      No bucket encrypts by default.
                    </TableCell>
                  </TableRow>
                )}
                {r.buckets.map((b) => (
                  <TableRow key={b.bucket}>
                    <TableCell>{b.bucket}</TableCell>
                    <TableCell>
                      {b.encryption}
                      {b.key && <span className="ml-2 font-mono text-xs">{b.key}</span>}
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </div>
        </div>
      )}
    </Section>
  )
}

// Saves and restores the settings added here, secrets included, as one JSON file.
function ExportImport() {
  const { client } = useSession()
  const confirm = useConfirm()
  const picker = useRef<HTMLInputElement>(null)
  const exp = useAction(async () => {
    const vars = await client.admin<Record<string, string>>('GET', 'settings')
    const a = document.createElement('a')
    a.href = URL.createObjectURL(new Blob([JSON.stringify(vars, null, 2) + '\n'], { type: 'application/json' }))
    a.download = `objelith-settings-${location.hostname}-${new Date().toISOString().slice(0, 10)}.json`
    a.click()
    setTimeout(URL.revokeObjectURL, 60_000, a.href)
    return Object.keys(vars).length
  })
  const imp = useAction((vars: Record<string, string>) => client.admin('PUT', 'settings', vars), {
    done: (vars) => `Imported ${plural(Object.keys(vars).length, 'setting')}. They apply now on every node.`,
    invalidate: [['server-config'], ['site']],
  })
  const pick = async (file: File | undefined) => {
    if (!file) return
    let vars: Record<string, string>
    try {
      vars = JSON.parse(await file.text())
    } catch (e) {
      notify.error(new Error(`${file.name} is not JSON: ${(e as Error).message}`))
      return
    }
    const detail = `The ${plural(Object.keys(vars).length, 'setting')} in ${file.name} replace the general settings, remotes, tiers and event targets added here; those it leaves out are removed. Ones the environment sets stay as they are.`
    if (await confirm({ title: 'Replace these settings?', detail, action: 'Import' })) imp.mutate(vars)
  }
  return (
    <>
      <Button variant="outline" disabled={exp.isPending} onClick={() => exp.mutate(undefined, { onSuccess: (n) => notify.ok(n ? `Exported ${plural(n, 'setting')}. The file holds their secrets: keep it safe.` : 'Nothing was added here to export.') })}>
        <DownloadIcon data-icon="inline-start" />
        Export
      </Button>
      <Button variant="outline" disabled={imp.isPending} onClick={() => picker.current?.click()}>
        <UploadIcon data-icon="inline-start" />
        {imp.isPending ? 'Importing…' : 'Import'}
      </Button>
      <input ref={picker} type="file" accept="application/json,.json" hidden aria-label="Settings file" onChange={(e) => (void pick(e.target.files?.[0]), (e.target.value = ''))} />
    </>
  )
}

export default function Server() {
  const q = useServerConfig()
  const [adding, setAdding] = useState<{ kinds: [Kind, ...Kind[]]; editing?: string } | null>(null)
  if (q.error) return <Page><Problem error={q.error} retry={() => q.refetch()} /></Page>
  if (!q.data) return <Page><Skeleton className="h-96" /></Page>
  const c = q.data
  const has = (prefix: string) => c.settings.some((s) => s.name.startsWith(prefix))
  const addButton = (kinds: [Kind, ...Kind[]], label: string) => (
    <Button variant="outline" size="sm" onClick={() => setAdding({ kinds })}>
      <PlusIcon data-icon="inline-start" />
      {label}
    </Button>
  )
  return (
    <Page>
      <PageHeader
        title="Configuration"
        lead="Settings come from OBJELITH_* environment variables, read at startup, and from changes made here, most of which apply at once on every node. Secrets are hidden. Export saves the changes made here, secrets included; Import puts a saved set back."
        actions={<ExportImport />}
      />
      {adding && <AddConnection {...adding} remotes={c.remotes.map((r) => r.id)} settings={c.settings} onClose={() => setAdding(null)} />}
      <div className="grid gap-4 md:grid-cols-2">
        <Section title="Server" actions={<RestartButton started={c.started} />}>
          <Facts items={[['Version', c.version], ['Started', date(c.started)], ['Region', c.settings.find((s) => s.name === 'OBJELITH_REGION')?.value ?? 'us-east-1']]} />
        </Section>
        <Section title="Features">
          <ul className="flex flex-col gap-2 text-sm">
            {FEATURES.map(([label, setting, on]) => (
              <li key={label} className="flex items-center justify-between gap-3">
                <span>
                  {label} <span className="font-mono text-xs text-muted-foreground">{setting}</span>
                </span>
                {on(has) ? <Status level="ok">On</Status> : <Status level="off">Off</Status>}
              </li>
            ))}
          </ul>
        </Section>
      </div>
      <GeneralSettings general={c.general} />
      <TlsCertificate />
      <EncryptionStatus />
      <Section title="Event targets" description="Where bucket event rules can send records: webhooks, Kafka topics, NATS subjects, MQTT topics, Redis keys, PostgreSQL tables and AMQP exchanges." actions={addButton(['webhook', 'kafka', 'nats', 'mqtt', 'redis', 'postgres', 'amqp'], 'Add target')}>
        {c.targets.length ? (
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Kind</TableHead>
                <TableHead>Sends to</TableHead>
                <TableHead>ARN for rules</TableHead>
                <TableHead><span className="sr-only">Actions</span></TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {c.targets.map((t) => (
                <TableRow key={t.arn}>
                  <TableCell>{KINDS[t.kind].label}</TableCell>
                  <TableCell className="break-all whitespace-normal">{t.where}</TableCell>
                  <TableCell className="font-mono text-xs">{t.arn}</TableCell>
                  <RemoveCell kind={t.kind} id={t.id} from={t.from} onEdit={() => setAdding({ kinds: [t.kind], editing: t.id })} />
                </TableRow>
              ))}
            </TableBody>
          </Table>
        ) : (
          <p className="text-sm text-muted-foreground">None yet. Add one, then send a bucket's events to it from the bucket's Events tab.</p>
        )}
      </Section>
      <div className="grid gap-4 md:grid-cols-2">
        <Section title="Remote servers" description="S3 servers that replication rules and tiers copy to." actions={addButton(['remote'], 'Add remote')}>
          {c.remotes.length ? (
            <Table>
              <TableBody>
                {c.remotes.map((r) => (
                  <TableRow key={r.id}>
                    <TableCell className="font-mono text-xs">{r.id}</TableCell>
                    <TableCell className="break-all whitespace-normal">{r.host}</TableCell>
                    <RemoveCell kind="remote" id={r.id} from={r.from} onEdit={() => setAdding({ kinds: ['remote'], editing: r.id })} />
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          ) : (
            <p className="text-sm text-muted-foreground">None yet. Add one to replicate buckets or tier objects to it.</p>
          )}
        </Section>
        <Section
          title="Tiers"
          description="Storage classes that lifecycle rules can move objects to, each a bucket on a remote server."
          actions={c.remotes.length ? addButton(['tier'], 'Add tier') : undefined}
        >
          {c.tiers.length ? (
            <Table>
              <TableBody>
                {c.tiers.map((t) => (
                  <TableRow key={t.class}>
                    <TableCell className="font-mono text-xs">{t.class}</TableCell>
                    <TableCell>
                      {t.bucket} on {t.remote}
                    </TableCell>
                    <RemoveCell kind="tier" id={t.class} from={t.from} />
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          ) : (
            <p className="text-sm text-muted-foreground">{c.remotes.length ? 'None yet.' : 'Add a remote server first; a tier is a bucket on one.'}</p>
          )}
        </Section>
      </div>
      <SiteReplication remotes={c.remotes} />
      <Section
        title="Settings"
        actions={
          <Button variant="outline" size="sm" onClick={() => navigator.clipboard.writeText(c.settings.map((s) => `${s.name}=${s.value}`).join('\n')).then(() => notify.ok('Settings copied, secrets left out.'))}>
            <CopyIcon data-icon="inline-start" />
            Copy
          </Button>
        }
      >
        <Table>
          <TableBody>
            {c.settings.map((s) => (
              <TableRow key={s.name}>
                <TableCell className="font-mono text-xs">{s.name}</TableCell>
                <TableCell className="font-mono text-xs break-all whitespace-normal">{s.value === '(set)' ? <span className="text-muted-foreground">set, hidden</span> : s.value}</TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      </Section>
    </Page>
  )
}
