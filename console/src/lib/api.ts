import { type Credentials, UNSIGNED, presign, sha256Hex, sign, uriEncode } from './sigv4'

export type { Credentials }

const PREFIX = 'objelith.console.'
const KEY = PREFIX + 'credentials'

export class ApiError extends Error {
  status: number
  code: string
  constructor(status: number, code: string, message: string) {
    super(message)
    this.status = status
    this.code = code
  }
}

export type Bucket = { name: string; created: string }
export type ObjectEntry = { key: string; size: number; modified: string; etag: string; deleted?: string; version?: string }
export type Listing = { folders: string[]; objects: ObjectEntry[]; next: string | null }
export type Pool = {
  pool: string
  disks: string[]
  online: number
  data_shards: number
  parity_shards: number
  free_bytes: number | null
  total_bytes: number | null
  decommissioning: boolean
  removal: string | null
  blobs: number
  blob_bytes: number
}
export type Disk = { disk: string; node: string | null; pool: string | null; online: boolean; free_bytes: number | null; total_bytes: number | null; error: string | null }
type NodeStatus = { version: string; started: string; applied: number }
export type Cluster = { status: NodeStatus; leads: boolean; leader: string | null; nodes: { node: string; reachable: boolean; leader: boolean; status: NodeStatus | null }[]; disks: Disk[] }
export type Usage = {
  bucket: string
  bytes: number
  objects: number
  quota: number | null
  rate: number | null
  limits: Limits
  versioning: 'Enabled' | 'Suspended' | 'Unversioned'
  object_lock: boolean
  encrypted: boolean
  replicated: boolean
  lifecycle: number
  events: number
  public: boolean
}
/** Rate limits besides the request rate, each a second; null for none. */
export type Limits = { reads: number | null; writes: number | null; lists: number | null; deletes: number | null; read_bytes: number | null; write_bytes: number | null }
export type AccessKey = { access_key: string; name: string; created: string; expires: string | null; policies: string[] | null; rate: number | null; limits: Limits }
export type User = { id: string; email: string | null; access_key: string; policies: string[]; groups: string[]; keys: AccessKey[]; from: 'admin' | 'startup'; disabled: boolean; rate: number | null; limits: Limits }
export type Group = { name: string; members: string[]; policies: string[] }
export type Policy = { name: string; builtin: boolean; policy: unknown }
export type Version = { key: string; id: string; latest: boolean; marker: boolean; size: number; modified: string; etag: string }
export type VersionListing = { folders: string[]; versions: Version[]; next: { key: string; id: string } | null }
export type Tags = { key: string; value: string }[]
export type Retention = { mode: 'GOVERNANCE' | 'COMPLIANCE'; until: string } | null
export type Config = {
  version: string
  started: string
  settings: { name: string; value: string; from: From }[]
  targets: { arn: string; id: string; kind: 'webhook' | 'kafka' | 'nats' | 'mqtt' | 'redis' | 'postgres' | 'amqp'; where: string; from: From }[]
  remotes: { id: string; arn: string; host: string; from: From }[]
  tiers: { class: string; remote: string; bucket: string; from: From }[]
  general: General[]
}
/** Site replication: the remote this server mirrors to, if any, and how far it has got. */
export type Site = { site: null } | { site: string; host: string | null; users_synced: boolean; buckets: number; waiting: number; parked: number; last_sync: string | null; error: string | null }
/** A general setting the admin API changes; `value` is null while the default applies. */
export type General = { name: string; about: string; default: string; live: boolean; number: boolean; secret: boolean; value: string | null; from: From | 'default' }
/** Where a setting comes from: the server's environment, or the admin API (this console). */
export type From = 'environment' | 'admin'
export type BucketSub = 'versioning' | 'object-lock' | 'encryption' | 'tagging' | 'policy' | 'publicAccessBlock' | 'cors' | 'website' | 'lifecycle' | 'notification' | 'replication' | 'logging' | 'inventory'

export const saved = (): Credentials | null => JSON.parse(sessionStorage.getItem(KEY) ?? 'null')

export function forget() {
  for (const k of Object.keys(sessionStorage)) if (k.startsWith(PREFIX)) sessionStorage.removeItem(k)
}

export const bucketPath = (bucket: string) => '/' + uriEncode(bucket)

function objectPath(bucket: string, key: string) {
  if (key === '.' || key === '..') throw new ApiError(0, 'UnaddressableKey', `A browser cannot address the key "${key}": use an S3 client for it.`)
  return `${bucketPath(bucket)}/${uriEncode(key)}`
}

type Query = Record<string, string | number | null | undefined>

function url(path: string, query: Query = {}, origin = location.origin) {
  const q = Object.entries(query)
    .filter(([, v]) => v != null)
    .map(([k, v]) => `${uriEncode(k)}=${uriEncode(String(v))}`)
  return origin + path + (q.length ? '?' + q.join('&') : '')
}

/** One element a line. Never breaks inside an empty element: `<Prefix></Prefix>` would become a newline. */
export const prettyXml = (s: string) => s.replace(/>(?=<[^/])/g, '>\n')

export const xml = (text: string) => new DOMParser().parseFromString(text, 'application/xml')
export const all = (node: Document | Element, tag: string) => Array.from(node.getElementsByTagName(tag))
export const text = (node: Document | Element, tag: string) => node.getElementsByTagName(tag)[0]?.textContent ?? ''

const name = (node: Document | Element, tag: string) => decodeURIComponent(text(node, tag))

function failure(status: number, statusText: string, body: string) {
  const doc = body ? xml(body) : null
  const pick = (tag: string) => (doc ? text(doc, tag) : '')
  return new ApiError(status, pick('Code') || statusText || 'Error', pick('Message') || body || `The server answered ${status} ${statusText}.`)
}

export const escapeXml = (s: string) => s.replace(/[<>&'"]/g, (c) => `&#${c.charCodeAt(0)};`)

const PART = 64 << 20

export class Client {
  credentials: Credentials

  constructor(credentials: Credentials) {
    this.credentials = credentials
  }

  remember() {
    sessionStorage.setItem(KEY, JSON.stringify(this.credentials))
  }

  async request(method: string, path: string, { query, body, headers = {}, signal }: { query?: Query; body?: string | Blob; headers?: Record<string, string>; signal?: AbortSignal } = {}) {
    const u = url(path, query)
    const payloadHash = body instanceof Blob ? UNSIGNED : await sha256Hex(body ?? '')
    const signed = await sign({ method, url: u, headers, payloadHash, credentials: this.credentials })
    let res: Response
    try {
      res = await fetch(u, { method, headers: signed, body, cache: 'no-store', signal })
    } catch (e) {
      if (signal?.aborted) throw e
      throw new ApiError(0, 'NetworkError', `The server can't be reached: ${(e as Error).message}`)
    }
    if (!res.ok) throw failure(res.status, res.statusText, await res.text())
    return res
  }

  async admin<T>(method: string, path: string, json?: unknown): Promise<T> {
    const res = await this.request(method, `/_admin/v1/${path}`, json === undefined ? {} : { body: JSON.stringify(json) })
    const body = await res.text()
    return body ? JSON.parse(body) : (null as T)
  }

  async metrics(path = 'metrics') {
    return (await this.request('GET', `/_admin/v1/${path}`)).text()
  }

  async buckets(): Promise<Bucket[]> {
    const doc = xml(await (await this.request('GET', '/')).text())
    return all(doc, 'Bucket').map((b) => ({ name: text(b, 'Name'), created: text(b, 'CreationDate') }))
  }

  createBucket(name: string, lock = false) {
    return this.request('PUT', bucketPath(name), { headers: lock ? { 'x-amz-bucket-object-lock-enabled': 'true' } : {} })
  }

  deleteBucket(name: string) {
    return this.request('DELETE', bucketPath(name))
  }

  /** A page of keys, which come URL-encoded: XML cannot carry every character of a key. */
  private async listing(bucket: string, query: Query) {
    const doc = xml(await (await this.request('GET', bucketPath(bucket), { query: { ...query, 'encoding-type': 'url' } })).text())
    if (doc.getElementsByTagName('parsererror').length) throw new Error(`The server's list of ${bucket} is not well-formed XML.`)
    return doc
  }

  async list(bucket: string, prefix: string, token: string | null): Promise<Listing> {
    const query = { 'list-type': 2, delimiter: '/', prefix, 'max-keys': 1000, 'continuation-token': token }
    const doc = await this.listing(bucket, query)
    return {
      folders: all(doc, 'CommonPrefixes').map((p) => name(p, 'Prefix')),
      objects: all(doc, 'Contents').map((c) => ({ key: name(c, 'Key'), size: Number(text(c, 'Size')), modified: text(c, 'LastModified'), etag: text(c, 'ETag') })),
      next: text(doc, 'NextContinuationToken') || null,
    }
  }

  /** Every object under `prefix`, in any folder below it. */
  async objectsUnder(bucket: string, prefix: string) {
    const found: { key: string; size: number; modified: string }[] = []
    let token: string | null = null
    do {
      const query = { 'list-type': 2, prefix, 'max-keys': 1000, 'continuation-token': token }
      const doc = await this.listing(bucket, query)
      for (const c of all(doc, 'Contents')) found.push({ key: name(c, 'Key'), size: Number(text(c, 'Size')), modified: text(c, 'LastModified') })
      token = text(doc, 'NextContinuationToken') || null
    } while (token)
    return found
  }

  async sizeUnder(bucket: string, prefix: string) {
    const found = await this.objectsUnder(bucket, prefix)
    return { bytes: found.reduce((t, o) => t + o.size, 0), objects: found.length }
  }

  /** A page of one key's versions. Other keys may share it as a prefix, and are listed after it. */
  async versionsOf(bucket: string, key: string, after: VersionListing['next']): Promise<VersionListing> {
    const page = await this.versions(bucket, key, after, '')
    return { ...page, versions: page.versions.filter((v) => v.key === key), next: page.next?.key === key ? page.next : null }
  }

  async readAll(bucket: string, key: string) {
    return new Uint8Array(await (await this.request('GET', objectPath(bucket, key))).arrayBuffer())
  }

  async listWithDeleted(bucket: string, prefix: string, after: { key: string; id: string } | null) {
    const page = await this.versions(bucket, prefix, after)
    const objects: ObjectEntry[] = page.versions
      .filter((v) => v.latest)
      .map((v) => ({ key: v.key, size: v.size, modified: v.modified, etag: v.etag, ...(v.marker ? { deleted: v.id } : {}) }))
    return { folders: page.folders, objects, next: page.next }
  }

  async listAt(bucket: string, prefix: string, after: { key: string; id: string; decided: string } | null, at: Date) {
    const page = await this.versions(bucket, prefix, after)
    let decided = after?.decided ?? ''
    const objects: ObjectEntry[] = []
    for (const v of page.versions) {
      if (v.key === decided || Date.parse(v.modified) > at.getTime()) continue
      decided = v.key
      if (!v.marker) objects.push({ key: v.key, size: v.size, modified: v.modified, etag: v.etag, version: v.id })
    }
    return { folders: page.folders, objects, next: page.next && { ...page.next, decided } }
  }

  async *keysUnder(bucket: string, prefix: string) {
    let token: string | null = null
    do {
      const query = { 'list-type': 2, prefix, 'max-keys': 1000, 'continuation-token': token }
      const doc = await this.listing(bucket, query)
      yield all(doc, 'Contents').map((c) => name(c, 'Key'))
      token = text(doc, 'NextContinuationToken') || null
    } while (token)
  }

  async deleteObjects(bucket: string, keys: (string | { key: string; id: string })[], bypass = false) {
    const failed: { key: string; code: string; message: string }[] = []
    const one = (k: string | { key: string; id: string }) =>
      typeof k === 'string' ? `<Object><Key>${escapeXml(k)}</Key></Object>` : `<Object><Key>${escapeXml(k.key)}</Key><VersionId>${escapeXml(k.id)}</VersionId></Object>`
    for (let i = 0; i < keys.length; i += 1000) {
      const objects = keys.slice(i, i + 1000).map(one)
      const body = `<Delete><Quiet>true</Quiet>${objects.join('')}</Delete>`
      const headers: Record<string, string> = bypass ? { 'x-amz-bypass-governance-retention': 'true' } : {}
      const doc = xml(await (await this.request('POST', bucketPath(bucket), { query: { delete: '' }, body, headers })).text())
      for (const e of all(doc, 'Error')) failed.push({ key: text(e, 'Key'), code: text(e, 'Code'), message: text(e, 'Message') || text(e, 'Code') })
    }
    return failed
  }

  async head(bucket: string, key: string) {
    return [...(await this.request('HEAD', objectPath(bucket, key))).headers]
  }

  exists(bucket: string, key: string) {
    return this.head(bucket, key).then(
      () => true,
      (e: ApiError) => (e.status === 404 ? false : Promise.reject(e)),
    )
  }

  deleteObject(bucket: string, key: string, versionId?: string, bypass = false) {
    return this.request('DELETE', objectPath(bucket, key), { query: { versionId }, headers: bypass ? { 'x-amz-bypass-governance-retention': 'true' } : {} })
  }

  downloadUrl(bucket: string, key: string, versionId?: string) {
    const name = key.split('/').at(-1) ?? key
    const u = url(objectPath(bucket, key), { 'response-content-disposition': `attachment; filename*=UTF-8''${uriEncode(name)}`, versionId })
    return presign({ url: u, credentials: this.credentials, expires: 300 })
  }

  /** A presigned GET. `origin` is where its reader reaches the server; `type` overrides the content type served. */
  shareUrl(bucket: string, key: string, seconds: number, { versionId, origin, type }: { versionId?: string; origin?: string; type?: string } = {}) {
    return presign({ url: url(objectPath(bucket, key), { versionId, 'response-content-type': type }, origin), credentials: this.credentials, expires: seconds })
  }

  async read(bucket: string, key: string, limit: number, versionId?: string) {
    const res = await this.request('GET', objectPath(bucket, key), { query: { versionId }, headers: { range: `bytes=0-${limit - 1}` } })
    return res.arrayBuffer()
  }

  async versions(bucket: string, prefix: string, after: { key: string; id: string } | null, delimiter = '/'): Promise<VersionListing> {
    const query = { versions: '', prefix, delimiter: delimiter || null, 'max-keys': 1000, 'key-marker': after?.key, 'version-id-marker': after?.id }
    const doc = await this.listing(bucket, query)
    const entry = (e: Element, marker: boolean): Version => ({
      key: name(e, 'Key'),
      id: text(e, 'VersionId'),
      latest: text(e, 'IsLatest') === 'true',
      marker,
      size: Number(text(e, 'Size') || 0),
      modified: text(e, 'LastModified'),
      etag: text(e, 'ETag'),
    })
    const versions = Array.from(doc.documentElement.children).flatMap((e) => (e.tagName === 'Version' ? [entry(e, false)] : e.tagName === 'DeleteMarker' ? [entry(e, true)] : []))
    return {
      folders: all(doc, 'CommonPrefixes').map((p) => name(p, 'Prefix')),
      versions,
      next: text(doc, 'IsTruncated') === 'true' ? { key: name(doc, 'NextKeyMarker'), id: text(doc, 'NextVersionIdMarker') } : null,
    }
  }

  restore(bucket: string, key: string, versionId: string) {
    const source = `${bucketPath(bucket)}/${uriEncode(key)}?versionId=${uriEncode(versionId)}`
    return this.request('PUT', objectPath(bucket, key), { headers: { 'x-amz-copy-source': source } })
  }

  async getConfig(bucket: string, sub: BucketSub): Promise<string | null> {
    try {
      return await (await this.request('GET', bucketPath(bucket), { query: { [sub]: '' } })).text()
    } catch (e) {
      if (e instanceof ApiError && e.status === 404 && e.code !== 'NoSuchBucket') return null
      throw e
    }
  }

  putConfig(bucket: string, sub: BucketSub, body: string) {
    return this.request('PUT', bucketPath(bucket), { query: { [sub]: '' }, body })
  }

  deleteConfig(bucket: string, sub: BucketSub) {
    return this.request('DELETE', bucketPath(bucket), { query: { [sub]: '' } })
  }

  async objectTags(bucket: string, key: string, versionId?: string): Promise<Tags> {
    const doc = xml(await (await this.request('GET', objectPath(bucket, key), { query: { tagging: '', versionId } })).text())
    return all(doc, 'Tag').map((t) => ({ key: text(t, 'Key'), value: text(t, 'Value') }))
  }

  putObjectTags(bucket: string, key: string, tags: Tags, versionId?: string) {
    if (!tags.length) return this.request('DELETE', objectPath(bucket, key), { query: { tagging: '', versionId } })
    return this.request('PUT', objectPath(bucket, key), { query: { tagging: '', versionId }, body: tagsXml(tags) })
  }

  async retention(bucket: string, key: string, versionId?: string): Promise<Retention> {
    try {
      const doc = xml(await (await this.request('GET', objectPath(bucket, key), { query: { retention: '', versionId } })).text())
      return { mode: text(doc, 'Mode') as 'GOVERNANCE' | 'COMPLIANCE', until: text(doc, 'RetainUntilDate') }
    } catch (e) {
      if (e instanceof ApiError && (e.status === 404 || e.code === 'NoSuchObjectLockConfiguration' || e.code === 'InvalidRequest')) return null
      throw e
    }
  }

  putRetention(bucket: string, key: string, r: NonNullable<Retention>, versionId?: string, bypass = false) {
    const body = `<Retention><Mode>${r.mode}</Mode><RetainUntilDate>${r.until}</RetainUntilDate></Retention>`
    return this.request('PUT', objectPath(bucket, key), { query: { retention: '', versionId }, body, headers: bypass ? { 'x-amz-bypass-governance-retention': 'true' } : {} })
  }

  async legalHold(bucket: string, key: string, versionId?: string) {
    try {
      return text(xml(await (await this.request('GET', objectPath(bucket, key), { query: { 'legal-hold': '', versionId } })).text()), 'Status') === 'ON'
    } catch (e) {
      if (e instanceof ApiError && (e.status === 404 || e.code === 'InvalidRequest')) return false
      throw e
    }
  }

  putLegalHold(bucket: string, key: string, on: boolean, versionId?: string) {
    return this.request('PUT', objectPath(bucket, key), { query: { 'legal-hold': '', versionId }, body: `<LegalHold><Status>${on ? 'ON' : 'OFF'}</Status></LegalHold>` })
  }

  async upload(bucket: string, key: string, file: File, onProgress: (sent: number, total: number) => void, replace = false, signal?: AbortSignal) {
    signal?.throwIfAborted()
    const path = objectPath(bucket, key)
    const condition: Record<string, string> = replace ? {} : { 'if-none-match': '*' }
    if (file.size <= PART) return void (await this.put(url(path), file, file.type, (sent) => onProgress(sent, file.size), condition, signal))
    if (!replace && (await this.exists(bucket, key))) throw new ApiError(412, 'PreconditionFailed', `${key} exists`)
    signal?.throwIfAborted()
    const headers: Record<string, string> = file.type ? { 'content-type': file.type } : {}
    const id = text(xml(await (await this.request('POST', path, { query: { uploads: '' }, headers })).text()), 'UploadId')
    // Not passed to the request above: cut off there, the upload it started could not be aborted.
    try {
      const parts = []
      const part = Math.max(PART, Math.ceil(file.size / 10_000)) // S3 takes 10,000 parts
      for (let n = 1, start = 0; start < file.size; n++, start += part) {
        const from = start
        const etag = await this.put(url(path, { partNumber: n, uploadId: id }), file.slice(from, from + part), null, (sent) => onProgress(from + sent, file.size), {}, signal)
        parts.push(`<Part><PartNumber>${n}</PartNumber><ETag>${etag}</ETag></Part>`)
      }
      signal?.throwIfAborted()
      await this.request('POST', path, { query: { uploadId: id }, headers: condition, body: `<CompleteMultipartUpload>${parts.join('')}</CompleteMultipartUpload>` })
    } catch (e) {
      await this.request('DELETE', path, { query: { uploadId: id } }).catch((abort) => console.warn('Aborting the upload failed too:', abort))
      throw e
    }
  }

  private async put(u: string, body: Blob, type: string | null, onProgress: (sent: number) => void, extra: Record<string, string> = {}, signal?: AbortSignal) {
    const headers = await sign({ method: 'PUT', url: u, payloadHash: UNSIGNED, credentials: this.credentials })
    signal?.throwIfAborted()
    return new Promise<string | null>((resolve, reject) => {
      const xhr = new XMLHttpRequest()
      const abort = () => xhr.abort()
      signal?.addEventListener('abort', abort, { once: true })
      xhr.onabort = () => reject(signal?.reason)
      xhr.onloadend = () => signal?.removeEventListener('abort', abort)
      xhr.open('PUT', u)
      for (const [k, v] of Object.entries(headers)) xhr.setRequestHeader(k, v)
      if (type) xhr.setRequestHeader('content-type', type)
      for (const [k, v] of Object.entries(extra)) xhr.setRequestHeader(k, v)
      xhr.upload.onprogress = (e) => onProgress(e.loaded)
      xhr.onload = () => (xhr.status < 300 ? resolve(xhr.getResponseHeader('etag')) : reject(failure(xhr.status, xhr.statusText, xhr.responseText)))
      xhr.onerror = () => reject(new ApiError(0, 'NetworkError', 'The upload was cut off before the server answered.'))
      xhr.send(body)
    })
  }
}

export const tagsXml = (tags: Tags) => `<Tagging><TagSet>${tags.map((t) => `<Tag><Key>${escapeXml(t.key)}</Key><Value>${escapeXml(t.value)}</Value></Tag>`).join('')}</TagSet></Tagging>`
