export type Credentials = {
  accessKey: string
  secretKey: string
  region: string
  sessionToken?: string
  expires?: string
  user?: string
}

const utf8 = new TextEncoder()
const hex = (buf: ArrayBuffer) => Array.from(new Uint8Array(buf), (b) => b.toString(16).padStart(2, '0')).join('')

export const UNSIGNED = 'UNSIGNED-PAYLOAD'

export async function sha256Hex(data: string | BufferSource) {
  return hex(await crypto.subtle.digest('SHA-256', typeof data === 'string' ? utf8.encode(data) : data))
}

async function hmac(key: string | ArrayBuffer, msg: string) {
  const k = await crypto.subtle.importKey('raw', typeof key === 'string' ? utf8.encode(key) : key, { name: 'HMAC', hash: 'SHA-256' }, false, ['sign'])
  return crypto.subtle.sign('HMAC', k, utf8.encode(msg))
}

export function uriEncode(s: string) {
  return encodeURIComponent(s).replace(/[!'()*]/g, (c) => '%' + c.charCodeAt(0).toString(16).toUpperCase())
}

const amzDate = (date: Date) => date.toISOString().replace(/[-:]|\.\d{3}/g, '')

const canonicalUri = (path: string) => decodeURIComponent(path).split('/').map(uriEncode).join('/')

function canonicalQuery(search: string) {
  return search
    .replace(/^\?/, '')
    .split('&')
    .filter(Boolean)
    .map((p) => {
      const i = p.indexOf('=')
      const [k, v] = i < 0 ? [p, ''] : [p.slice(0, i), p.slice(i + 1)]
      return [uriEncode(decodeURIComponent(k)), uriEncode(decodeURIComponent(v))] as const
    })
    .filter(([k]) => k !== 'X-Amz-Signature')
    .sort(([a, x], [b, y]) => (a < b ? -1 : a > b ? 1 : x < y ? -1 : x > y ? 1 : 0))
    .map(([k, v]) => `${k}=${v}`)
    .join('&')
}

type Signing = { method: string; url: URL; headers: Record<string, string>; payloadHash: string; credentials: Credentials; amz: string }

async function signature({ method, url, headers, payloadHash, credentials, amz }: Signing) {
  const names = Object.keys(headers).sort()
  const canonical = [
    method,
    canonicalUri(url.pathname),
    canonicalQuery(url.search),
    names.map((n) => `${n}:${String(headers[n]).trim().replace(/\s+/g, ' ')}\n`).join(''),
    names.join(';'),
    payloadHash,
  ].join('\n')
  const scope = `${amz.slice(0, 8)}/${credentials.region}/s3/aws4_request`
  const toSign = `AWS4-HMAC-SHA256\n${amz}\n${scope}\n${await sha256Hex(canonical)}`
  let key = await hmac('AWS4' + credentials.secretKey, amz.slice(0, 8))
  for (const part of [credentials.region, 's3', 'aws4_request']) key = await hmac(key, part)
  return { scope, signedHeaders: names.join(';'), signature: hex(await hmac(key, toSign)) }
}

export async function sign(opts: { method: string; url: string; headers?: Record<string, string>; payloadHash: string; credentials: Credentials; date?: Date }) {
  const { method, payloadHash, credentials, date = new Date() } = opts
  const u = new URL(opts.url)
  const amz = amzDate(date)
  const all: Record<string, string> = { host: u.host, 'x-amz-date': amz, 'x-amz-content-sha256': payloadHash }
  for (const [k, v] of Object.entries(opts.headers ?? {})) all[k.toLowerCase()] = v
  if (credentials.sessionToken) all['x-amz-security-token'] = credentials.sessionToken
  const s = await signature({ method, url: u, headers: all, payloadHash, credentials, amz })
  delete all.host
  all.authorization = `AWS4-HMAC-SHA256 Credential=${credentials.accessKey}/${s.scope}, SignedHeaders=${s.signedHeaders}, Signature=${s.signature}`
  return all
}

export async function presign(opts: { method?: string; url: string; credentials: Credentials; expires: number; date?: Date }) {
  const { method = 'GET', credentials, expires, date = new Date() } = opts
  const u = new URL(opts.url)
  const amz = amzDate(date)
  const params: Record<string, string> = {
    'X-Amz-Algorithm': 'AWS4-HMAC-SHA256',
    'X-Amz-Credential': `${credentials.accessKey}/${amz.slice(0, 8)}/${credentials.region}/s3/aws4_request`,
    'X-Amz-Date': amz,
    'X-Amz-Expires': String(expires),
    'X-Amz-SignedHeaders': 'host',
  }
  if (credentials.sessionToken) params['X-Amz-Security-Token'] = credentials.sessionToken
  const extra = Object.entries(params).map(([k, v]) => `${k}=${uriEncode(v)}`)
  u.search = [u.search.replace(/^\?/, ''), ...extra].filter(Boolean).join('&')
  const s = await signature({ method, url: u, headers: { host: u.host }, payloadHash: UNSIGNED, credentials, amz })
  u.search += `&X-Amz-Signature=${s.signature}`
  return u.toString()
}
