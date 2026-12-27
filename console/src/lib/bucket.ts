import type { Site } from '@/lib/api'
import { useQuery } from '@tanstack/react-query'
import { all, escapeXml, text, xml, type BucketSub, type Config, type Tags, type Usage } from './api'
import { useSession } from './session'

export const configKey = (bucket: string, sub: BucketSub) => ['config', bucket, sub]

export function useBucketConfig(bucket: string, sub: BucketSub) {
  const { client } = useSession()
  const lockAsked = sub === 'object-lock'
  const v = useQuery({ queryKey: configKey(bucket, 'versioning'), queryFn: () => client.getConfig(bucket, 'versioning'), enabled: lockAsked })
  // Object lock needs versioning, so an unversioned bucket is known to have none without asking.
  const unversioned = lockAsked && v.isSuccess && versioning(v.data) === 'Off'
  return useQuery({ queryKey: configKey(bucket, sub), queryFn: () => (unversioned ? null : client.getConfig(bucket, sub)), enabled: !lockAsked || v.isSuccess })
}

export function useServerConfig() {
  const { client, root } = useSession()
  return useQuery({ queryKey: ['server-config'], queryFn: () => client.admin<Config>('GET', 'config'), enabled: root, staleTime: 60_000 })
}

function useRemoteListing(remote: string) {
  const { client, root } = useSession()
  return useQuery({ queryKey: ['remote-buckets', remote], queryFn: () => client.admin<string[]>('GET', `connections/remote/${encodeURIComponent(remote)}/buckets`), enabled: root && remote !== '', retry: false })
}

/** The buckets on a remote server, offered where a form asks for one there; none until it answers. */
export function useRemoteBuckets(remote: string) {
  return useRemoteListing(remote).data ?? []
}

/** Why sending to `bucket` on a remote may not work: only a hint, as its keys may be right but not
 * allowed to list buckets. */
export function useRemoteWarning(remote: string, bucket: string) {
  const q = useRemoteListing(remote)
  if (q.error) return `${q.error.message.replace(/\.?$/, '.')} If its address or keys are wrong, nothing can be copied there.`
  if (bucket && q.data && !q.data.includes(bucket)) return `${remote} lists no bucket ${bucket}. Nothing can be copied there until it exists.`
  return null
}

export type EncryptionUse = {
  configured: boolean
  kms: 'vault' | 'secret' | 'none'
  endpoint: string | null
  test: string | null
  buckets: { bucket: string; encryption: 'SSE-S3' | 'SSE-KMS'; key: string | null }[]
  versions: { encryption: 'none' | 'SSE-S3' | 'SSE-C' | 'SSE-KMS'; key: string | null; versions: number; bytes: number }[]
}

/** How data is encrypted, from a scan of all metadata; for root only. */
export function useSite() {
  const { client, root } = useSession()
  return useQuery({ queryKey: ['site'], queryFn: () => client.admin<Site>('GET', 'site'), enabled: root, refetchInterval: (q) => (q.state.data?.site ? 5000 : false) })
}

export function useEncryption() {
  const { client, root } = useSession()
  return useQuery({ queryKey: ['encryption'], queryFn: () => client.admin<EncryptionUse>('GET', 'encryption'), enabled: root })
}

export type TlsStatus = {
  source: 'acme' | 'files' | 'none'
  domains?: string[]
  directory?: string
  certificate: { names: string[]; issuer: string; not_before: number; not_after: number } | null
  renews?: number | null
  window?: { start: number; end: number; explanation: string | null } | null
  checked?: number | null
  error?: string | null
}

export function useTls() {
  const { client, root } = useSession()
  return useQuery({ queryKey: ['tls'], queryFn: () => client.admin<TlsStatus>('GET', 'tls'), enabled: root })
}

/** Vault's Transit keys; only asked for when Vault is the KMS. */
export function useVaultKeys(on: boolean) {
  const { client, root } = useSession()
  return useQuery({ queryKey: ['kms-keys'], queryFn: () => client.admin<{ keys: { name: string; version: number }[] }>('GET', 'kms/keys'), enabled: root && on })
}

/** The SSE-KMS key ids in use, by bucket defaults or stored versions, and Vault's keys. */
export function useKmsKeys() {
  const q = useEncryption()
  const vault = useVaultKeys(q.data?.kms === 'vault').data?.keys.map((k) => k.name) ?? []
  return [...new Set([...vault, ...[...(q.data?.buckets ?? []), ...(q.data?.versions ?? [])].flatMap((x) => (x.key ? [x.key] : []))])].sort()
}

export function useUsage(bucket: string) {
  const { client, root } = useSession()
  return useQuery({ queryKey: ['usage'], queryFn: () => client.admin<Usage[]>('GET', 'usage'), enabled: root, select: (u) => u.find((x) => x.bucket === bucket) ?? null })
}

const doc = (body: string | null | undefined) => (body ? xml(body) : null)
const field = (body: string | null | undefined, tag: string) => {
  const d = doc(body)
  return d ? text(d, tag) : ''
}

export type Versioning = 'Enabled' | 'Suspended' | 'Off'
export const versioning = (body: string | null | undefined): Versioning => (field(body, 'Status') as Versioning) || 'Off'
export type Exclusions = { prefixes: string[]; folders: boolean }
export function exclusions(body: string | null | undefined): Exclusions {
  const d = doc(body)
  return { prefixes: d ? all(d, 'ExcludedPrefixes').map((e) => text(e, 'Prefix')) : [], folders: field(body, 'ExcludeFolders') === 'true' }
}
export const versioningXml = (on: boolean, ex?: Exclusions) => {
  const left = on && ex ? ex.prefixes.map((p) => `<ExcludedPrefixes><Prefix>${escapeXml(p)}</Prefix></ExcludedPrefixes>`).join('') + (ex.folders ? '<ExcludeFolders>true</ExcludeFolders>' : '') : ''
  return `<VersioningConfiguration><Status>${on ? 'Enabled' : 'Suspended'}</Status>${left}</VersioningConfiguration>`
}

export type Lock = { enabled: boolean; mode: 'GOVERNANCE' | 'COMPLIANCE' | null; days: number | null; years: number | null }
export function lock(body: string | null | undefined): Lock {
  return {
    enabled: field(body, 'ObjectLockEnabled') === 'Enabled',
    mode: (field(body, 'Mode') || null) as Lock['mode'],
    days: field(body, 'Days') ? Number(field(body, 'Days')) : null,
    years: field(body, 'Years') ? Number(field(body, 'Years')) : null,
  }
}
export function lockXml(l: Lock) {
  const period = l.years != null ? `<Years>${l.years}</Years>` : `<Days>${l.days ?? 1}</Days>`
  const rule = l.mode ? `<Rule><DefaultRetention><Mode>${l.mode}</Mode>${period}</DefaultRetention></Rule>` : ''
  return `<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled>${rule}</ObjectLockConfiguration>`
}

export type Encryption = { algorithm: 'none' | 'AES256' | 'aws:kms'; key: string }
export const encryption = (body: string | null | undefined): Encryption => ({
  algorithm: (field(body, 'SSEAlgorithm') || 'none') as Encryption['algorithm'],
  key: field(body, 'KMSMasterKeyID'),
})
export const encryptionXml = (e: Encryption) =>
  `<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>${e.algorithm}</SSEAlgorithm>${
    e.algorithm === 'aws:kms' && e.key ? `<KMSMasterKeyID>${escapeXml(e.key)}</KMSMasterKeyID>` : ''
  }</ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>`

export const tags = (body: string | null | undefined): Tags => {
  const d = doc(body)
  return d ? all(d, 'Tag').map((t) => ({ key: text(t, 'Key'), value: text(t, 'Value') })) : []
}

export const BLOCKS = [
  ['BlockPublicAcls', 'Refuse public ACLs', 'Requests that grant public access through an ACL fail.'],
  ['IgnorePublicAcls', 'Ignore public ACLs', 'ACLs that grant public access have no effect.'],
  ['BlockPublicPolicy', 'Refuse public bucket policies', 'A bucket policy that grants public access cannot be saved.'],
  ['RestrictPublicBuckets', 'Restrict public bucket policies', 'Only this account reaches the bucket, even under a public policy.'],
] as const
export type Block = Record<(typeof BLOCKS)[number][0], boolean>
export const block = (body: string | null | undefined): Block => Object.fromEntries(BLOCKS.map(([k]) => [k, field(body, k) === 'true'])) as Block
export const blockXml = (b: Block) => `<PublicAccessBlockConfiguration>${BLOCKS.map(([k]) => `<${k}>${b[k]}</${k}>`).join('')}</PublicAccessBlockConfiguration>`

export type Website = { index: string; error: string }
export const website = (body: string | null | undefined): Website | null => (body ? { index: field(body, 'Suffix'), error: field(body, 'Key') } : null)
export const websiteXml = (w: Website) =>
  `<WebsiteConfiguration><IndexDocument><Suffix>${escapeXml(w.index)}</Suffix></IndexDocument>${w.error ? `<ErrorDocument><Key>${escapeXml(w.error)}</Key></ErrorDocument>` : ''}</WebsiteConfiguration>`

const children = (parent: Element, tag: string) => Array.from(parent.children).filter((c) => c.tagName === tag)
const child = (parent: Element, tag: string) => children(parent, tag)[0]
const childText = (parent: Element | undefined, tag: string) => (parent ? (child(parent, tag)?.textContent ?? '') : '')
const num = (s: string) => (s ? Number(s) : null)

export type LifecycleRule = {
  id: string
  enabled: boolean
  prefix: string
  expireDays: number | null
  noncurrentDays: number | null
  keepNewer: number | null
  transitionDays: number | null
  transitionClass: string
  abortDays: number | null
  dropMarkers: boolean
  allVersions: boolean
  markerDays: number | null
  raw: string | null
}

export function lifecycle(body: string | null | undefined): LifecycleRule[] {
  const d = doc(body)
  if (!d) return []
  return all(d, 'Rule').map((r) => {
    const filter = child(r, 'Filter')
    const known = new Set(['ID', 'Status', 'Filter', 'Prefix', 'Expiration', 'NoncurrentVersionExpiration', 'Transition', 'AbortIncompleteMultipartUpload', 'DelMarkerExpiration'])
    const exp = child(r, 'Expiration')
    const custom =
      Array.from(r.children).some((c) => !known.has(c.tagName)) ||
      (filter && Array.from(filter.children).some((c) => c.tagName !== 'Prefix')) ||
      (exp && child(exp, 'Date') != null) ||
      children(r, 'Transition').some((t, i) => i > 0 || child(t, 'Date') != null)
    const t = child(r, 'Transition')
    return {
      id: childText(r, 'ID'),
      enabled: childText(r, 'Status') === 'Enabled',
      prefix: filter ? childText(filter, 'Prefix') : childText(r, 'Prefix'),
      expireDays: num(childText(exp, 'Days')),
      dropMarkers: childText(exp, 'ExpiredObjectDeleteMarker') === 'true',
      allVersions: childText(exp, 'ExpiredObjectAllVersions') === 'true',
      markerDays: num(childText(child(r, 'DelMarkerExpiration'), 'Days')),
      noncurrentDays: num(childText(child(r, 'NoncurrentVersionExpiration'), 'NoncurrentDays')),
      keepNewer: num(childText(child(r, 'NoncurrentVersionExpiration'), 'NewerNoncurrentVersions')),
      transitionDays: num(childText(t, 'Days')),
      transitionClass: childText(t, 'StorageClass'),
      abortDays: num(childText(child(r, 'AbortIncompleteMultipartUpload'), 'DaysAfterInitiation')),
      raw: custom ? new XMLSerializer().serializeToString(r) : null,
    }
  })
}

export function lifecycleXml(rules: LifecycleRule[]) {
  const rule = (r: LifecycleRule) => {
    if (r.raw) return r.raw.replace(/ xmlns="[^"]*"/, '')
    const parts = [`<ID>${escapeXml(r.id)}</ID>`, `<Filter><Prefix>${escapeXml(r.prefix)}</Prefix></Filter>`, `<Status>${r.enabled ? 'Enabled' : 'Disabled'}</Status>`]
    if (r.expireDays != null) parts.push(`<Expiration><Days>${r.expireDays}</Days>${r.allVersions ? '<ExpiredObjectAllVersions>true</ExpiredObjectAllVersions>' : ''}</Expiration>`)
    else if (r.dropMarkers) parts.push('<Expiration><ExpiredObjectDeleteMarker>true</ExpiredObjectDeleteMarker></Expiration>')
    if (r.transitionDays != null && r.transitionClass) parts.push(`<Transition><Days>${r.transitionDays}</Days><StorageClass>${escapeXml(r.transitionClass)}</StorageClass></Transition>`)
    if (r.noncurrentDays != null)
      parts.push(`<NoncurrentVersionExpiration><NoncurrentDays>${r.noncurrentDays}</NoncurrentDays>${r.keepNewer ? `<NewerNoncurrentVersions>${r.keepNewer}</NewerNoncurrentVersions>` : ''}</NoncurrentVersionExpiration>`)
    if (r.markerDays != null) parts.push(`<DelMarkerExpiration><Days>${r.markerDays}</Days></DelMarkerExpiration>`)
    if (r.abortDays != null) parts.push(`<AbortIncompleteMultipartUpload><DaysAfterInitiation>${r.abortDays}</DaysAfterInitiation></AbortIncompleteMultipartUpload>`)
    return `<Rule>${parts.join('')}</Rule>`
  }
  return `<LifecycleConfiguration>${rules.map(rule).join('')}</LifecycleConfiguration>`
}

export type EventRule = { id: string; arn: string; events: string[]; prefix: string; suffix: string }

export function events(body: string | null | undefined): EventRule[] {
  const d = doc(body)
  if (!d) return []
  return all(d, 'QueueConfiguration').map((q) => {
    const rules = all(q, 'FilterRule').map((f) => [text(f, 'Name').toLowerCase(), text(f, 'Value')])
    return {
      id: childText(q, 'Id'),
      arn: childText(q, 'Queue'),
      events: children(q, 'Event').map((e) => e.textContent ?? ''),
      prefix: rules.find(([n]) => n === 'prefix')?.[1] ?? '',
      suffix: rules.find(([n]) => n === 'suffix')?.[1] ?? '',
    }
  })
}

export function eventsXml(rules: EventRule[]) {
  const filter = (r: EventRule) => {
    const f = [r.prefix && ['prefix', r.prefix], r.suffix && ['suffix', r.suffix]].filter(Boolean) as string[][]
    return f.length ? `<Filter><S3Key>${f.map(([n, v]) => `<FilterRule><Name>${n}</Name><Value>${escapeXml(v!)}</Value></FilterRule>`).join('')}</S3Key></Filter>` : ''
  }
  const q = (r: EventRule) => `<QueueConfiguration><Id>${escapeXml(r.id)}</Id><Queue>${escapeXml(r.arn)}</Queue>${r.events.map((e) => `<Event>${e}</Event>`).join('')}${filter(r)}</QueueConfiguration>`
  return `<NotificationConfiguration>${rules.map(q).join('')}</NotificationConfiguration>`
}

export type ReplicationRule = { id: string; enabled: boolean; prefix: string; remote: string; bucket: string; deleteMarkers: boolean; existing: boolean }

export function replication(body: string | null | undefined): ReplicationRule[] {
  const d = doc(body)
  if (!d) return []
  return all(d, 'Rule').map((r) => {
    const dest = childText(child(r, 'Destination'), 'Bucket').replace(/^arn:objelith:s3::/, '')
    const cut = dest.indexOf(':')
    const filter = child(r, 'Filter')
    return {
      id: childText(r, 'ID'),
      enabled: childText(r, 'Status') === 'Enabled',
      prefix: filter ? childText(filter, 'Prefix') : childText(r, 'Prefix'),
      remote: dest.slice(0, cut),
      bucket: dest.slice(cut + 1),
      deleteMarkers: childText(child(r, 'DeleteMarkerReplication'), 'Status') === 'Enabled',
      existing: childText(child(r, 'ExistingObjectReplication'), 'Status') === 'Enabled',
    }
  })
}

export const replicationXml = (rules: ReplicationRule[]) =>
  `<ReplicationConfiguration><Role></Role>${rules
    .map(
      (r) =>
        `<Rule><ID>${escapeXml(r.id)}</ID><Status>${r.enabled ? 'Enabled' : 'Disabled'}</Status><Filter><Prefix>${escapeXml(r.prefix)}</Prefix></Filter><DeleteMarkerReplication><Status>${
          r.deleteMarkers ? 'Enabled' : 'Disabled'
        }</Status></DeleteMarkerReplication>${
          r.existing ? '<ExistingObjectReplication><Status>Enabled</Status></ExistingObjectReplication>' : ''
        }<Destination><Bucket>arn:objelith:s3::${escapeXml(r.remote)}:${escapeXml(r.bucket)}</Bucket></Destination></Rule>`,
    )
    .join('')}</ReplicationConfiguration>`

export type Statement = { Sid?: string; Effect: string; Principal?: unknown; Action: string | string[]; Resource: string | string[]; Condition?: unknown }
export type PolicyDoc = { Version: string; Statement: Statement[] }

/** Whether an Allow statement of `p` names `bucket`, or objects in it. */
export function reaches(p: PolicyDoc, bucket: string) {
  const names = (resource: string) => new RegExp(`^${resource.split('/')[0]!.replace(/[.+^${}()|[\]\\]/g, '\\$&').replaceAll('*', '.*').replaceAll('?', '.')}$`).test(`arn:aws:s3:::${bucket}`)
  return [p.Statement].flat().some((s) => s.Effect === 'Allow' && [s.Resource ?? []].flat().some(names))
}
export type Anonymous = { prefix: string; access: 'read' | 'write' | 'readwrite' }

const ANON = 'ConsoleAnonymous'
const READ = ['s3:GetObject']
const WRITE = ['s3:PutObject', 's3:DeleteObject', 's3:AbortMultipartUpload', 's3:ListMultipartUploadParts']

export const parsePolicy = (body: string | null | undefined): PolicyDoc => (body ? JSON.parse(body) : { Version: '2012-10-17', Statement: [] })

export function anonymous(p: PolicyDoc): Anonymous[] {
  const found = new Map<string, Set<string>>()
  for (const s of p.Statement) {
    if (!s.Sid?.startsWith(ANON) || s.Effect !== 'Allow') continue
    const actions = new Set([s.Action].flat())
    for (const r of [s.Resource].flat()) {
      const m = /^arn:aws:s3:::[^/]+\/(.*)\*$/.exec(r)
      if (!m) continue
      const set = found.get(m[1]!) ?? new Set()
      if (actions.has('s3:GetObject')) set.add('read')
      if (actions.has('s3:PutObject')) set.add('write')
      found.set(m[1]!, set)
    }
  }
  return [...found].map(([prefix, s]) => ({ prefix, access: s.has('read') && s.has('write') ? 'readwrite' : s.has('read') ? 'read' : 'write' }))
}

export function withAnonymous(p: PolicyDoc, bucket: string, rules: Anonymous[]): PolicyDoc {
  const kept = p.Statement.filter((s) => !s.Sid?.startsWith(ANON))
  const added = rules.flatMap((r, i): Statement[] => {
    const actions = [...(r.access !== 'write' ? READ : []), ...(r.access !== 'read' ? WRITE : [])]
    const list: Statement = {
      Sid: `${ANON}List${i}`,
      Effect: 'Allow',
      Principal: { AWS: ['*'] },
      Action: ['s3:ListBucket'],
      Resource: [`arn:aws:s3:::${bucket}`],
      ...(r.prefix ? { Condition: { StringLike: { 's3:prefix': [`${r.prefix}*`] } } } : {}),
    }
    const objects: Statement = { Sid: `${ANON}Objects${i}`, Effect: 'Allow', Principal: { AWS: ['*'] }, Action: actions, Resource: [`arn:aws:s3:::${bucket}/${r.prefix}*`] }
    return r.access === 'write' ? [objects] : [list, objects]
  })
  return { Version: p.Version || '2012-10-17', Statement: [...kept, ...added] }
}

export type AccessLogging = { target: string; prefix: string; format: 'simple' | 'DeliveryTime' | 'EventTime' }

export function accessLogging(body: string | null | undefined): AccessLogging | null {
  const target = field(body, 'TargetBucket')
  if (!body || !target) return null
  return { target, prefix: field(body, 'TargetPrefix'), format: (field(body, 'PartitionDateSource') as AccessLogging['format']) || 'simple' }
}

export function accessLoggingXml(l: AccessLogging | null) {
  if (!l) return '<BucketLoggingStatus></BucketLoggingStatus>'
  const format = l.format === 'simple' ? '<SimplePrefix></SimplePrefix>' : `<PartitionedPrefix><PartitionDateSource>${l.format}</PartitionDateSource></PartitionedPrefix>`
  return `<BucketLoggingStatus><LoggingEnabled><TargetBucket>${escapeXml(l.target)}</TargetBucket><TargetPrefix>${escapeXml(l.prefix)}</TargetPrefix><TargetObjectKeyFormat>${format}</TargetObjectKeyFormat></LoggingEnabled></BucketLoggingStatus>`
}

/** `p` with a statement letting the logging service write `source`'s logs under `prefix` of `target`. */
export function withLogDelivery(p: PolicyDoc, target: string, prefix: string, source: string): PolicyDoc {
  const sid = `ConsoleLogDelivery-${source}`
  const statement: Statement = {
    Sid: sid,
    Effect: 'Allow',
    Principal: { Service: 'logging.s3.amazonaws.com' },
    Action: 's3:PutObject',
    Resource: `arn:aws:s3:::${target}/${prefix}*`,
    Condition: { ArnLike: { 'aws:SourceArn': `arn:aws:s3:::${source}` } },
  }
  return { Version: p.Version || '2012-10-17', Statement: [...p.Statement.filter((s) => s.Sid !== sid), statement] }
}

export const EVENT_TYPES = [
  ['s3:ObjectCreated:*', 'Any write'],
  ['s3:ObjectCreated:Put', 'Upload'],
  ['s3:ObjectCreated:CompleteMultipartUpload', 'Multipart upload completed'],
  ['s3:ObjectCreated:Copy', 'Copy'],
  ['s3:ObjectRemoved:*', 'Any delete'],
  ['s3:ObjectRemoved:Delete', 'Delete'],
  ['s3:ObjectRemoved:DeleteMarkerCreated', 'Delete marker created'],
  ['s3:ObjectAccessed:*', 'Any read'],
  ['s3:ObjectAccessed:Get', 'Download'],
  ['s3:ObjectAccessed:Head', 'Metadata read'],
] as const

export type InventoryRule = { id: string; enabled: boolean; destination: string; prefix: string; filter: string; allVersions: boolean; fields: string[]; weekly: boolean; format: 'CSV' | 'Parquet' | 'ORC' }

export const INVENTORY_FIELDS = [
  ['Size', 'Size'],
  ['LastModifiedDate', 'Last modified'],
  ['ETag', 'ETag'],
  ['StorageClass', 'Storage class or tier'],
  ['IsMultipartUploaded', 'Uploaded in parts'],
  ['EncryptionStatus', 'Encryption'],
  ['ChecksumAlgorithm', 'Checksum algorithm'],
  ['ObjectLockRetainUntilDate', 'Retained until'],
  ['ObjectLockMode', 'Retention mode'],
  ['ObjectLockLegalHoldStatus', 'Legal hold'],
] as const

export function inventories(body: string | null | undefined): InventoryRule[] {
  const d = doc(body)
  if (!d) return []
  return all(d, 'InventoryConfiguration').map((c) => {
    const dest = child(child(c, 'Destination') ?? c, 'S3BucketDestination')
    return {
      id: childText(c, 'Id'),
      enabled: childText(c, 'IsEnabled') === 'true',
      destination: childText(dest, 'Bucket').replace(/^arn:aws:s3:::/, ''),
      prefix: childText(dest, 'Prefix'),
      filter: childText(child(c, 'Filter'), 'Prefix'),
      allVersions: childText(c, 'IncludedObjectVersions') === 'All',
      fields: all(c, 'Field').map((f) => f.textContent ?? ''),
      weekly: childText(child(c, 'Schedule'), 'Frequency') === 'Weekly',
      format: childText(dest, 'Format') as InventoryRule['format'],
    }
  })
}

export const inventoryXml = (r: InventoryRule) =>
  `<InventoryConfiguration><Destination><S3BucketDestination><Bucket>arn:aws:s3:::${escapeXml(r.destination)}</Bucket><Format>${r.format}</Format>${r.prefix ? `<Prefix>${escapeXml(r.prefix)}</Prefix>` : ''}</S3BucketDestination></Destination>` +
  `<IsEnabled>${r.enabled}</IsEnabled>${r.filter ? `<Filter><Prefix>${escapeXml(r.filter)}</Prefix></Filter>` : ''}<Id>${escapeXml(r.id)}</Id>` +
  `<IncludedObjectVersions>${r.allVersions ? 'All' : 'Current'}</IncludedObjectVersions>` +
  (r.fields.length ? `<OptionalFields>${r.fields.map((f) => `<Field>${f}</Field>`).join('')}</OptionalFields>` : '') +
  `<Schedule><Frequency>${r.weekly ? 'Weekly' : 'Daily'}</Frequency></Schedule></InventoryConfiguration>`
