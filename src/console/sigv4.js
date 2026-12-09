// AWS Signature Version 4 for S3, on WebCrypto. Pure: no DOM, so it runs in node as well.
// https://docs.aws.amazon.com/IAM/latest/UserGuide/create-signed-request.html

const utf8 = new TextEncoder();
const hex = (buf) => Array.from(new Uint8Array(buf), (b) => b.toString(16).padStart(2, '0')).join('');

export const UNSIGNED = 'UNSIGNED-PAYLOAD';

export async function sha256Hex(data) {
  return hex(await crypto.subtle.digest('SHA-256', typeof data === 'string' ? utf8.encode(data) : data));
}

async function hmac(key, msg) {
  const k = await crypto.subtle.importKey('raw', typeof key === 'string' ? utf8.encode(key) : key, { name: 'HMAC', hash: 'SHA-256' }, false, ['sign']);
  return crypto.subtle.sign('HMAC', k, utf8.encode(msg));
}

/** RFC 3986 encoding: everything but A-Z a-z 0-9 - . _ ~ is escaped, as SigV4 wants. */
export function uriEncode(s) {
  return encodeURIComponent(s).replace(/[!'()*]/g, (c) => '%' + c.charCodeAt(0).toString(16).toUpperCase());
}

const amzDate = (date) => date.toISOString().replace(/[-:]|\.\d{3}/g, '');

const serverCanonicalUri = (path) => decodeURIComponent(path).split('/').map(uriEncode).join('/');

// Split by hand: URLSearchParams would read '+' as a space, which S3 does not.
function canonicalQuery(search) {
  return search
    .replace(/^\?/, '')
    .split('&')
    .filter(Boolean)
    .map((p) => {
      const i = p.indexOf('=');
      const [k, v] = i < 0 ? [p, ''] : [p.slice(0, i), p.slice(i + 1)];
      return [uriEncode(decodeURIComponent(k)), uriEncode(decodeURIComponent(v))];
    })
    .filter(([k]) => k !== 'X-Amz-Signature')
    .sort(([a, x], [b, y]) => (a < b ? -1 : a > b ? 1 : x < y ? -1 : x > y ? 1 : 0))
    .map(([k, v]) => `${k}=${v}`)
    .join('&');
}

async function signature({ method, url, headers, payloadHash, credentials, region, amz }) {
  const names = Object.keys(headers).sort();
  const canonical = [
    method,
    serverCanonicalUri(url.pathname),
    canonicalQuery(url.search),
    names.map((n) => `${n}:${String(headers[n]).trim().replace(/\s+/g, ' ')}\n`).join(''),
    names.join(';'),
    payloadHash,
  ].join('\n');
  const scope = `${amz.slice(0, 8)}/${region}/s3/aws4_request`;
  const toSign = `AWS4-HMAC-SHA256\n${amz}\n${scope}\n${await sha256Hex(canonical)}`;
  let key = await hmac('AWS4' + credentials.secretKey, amz.slice(0, 8));
  for (const part of [region, 's3', 'aws4_request']) key = await hmac(key, part);
  return { scope, signedHeaders: names.join(';'), signature: hex(await hmac(key, toSign)) };
}

/**
 * Signs a request in the Authorization header. `payloadHash` is the body's hex SHA-256 or
 * UNSIGNED-PAYLOAD; `headers` are signed as given, plus host, x-amz-date and x-amz-content-sha256.
 * Returns the headers to send: all of those but host, which the browser sets, plus authorization.
 */
export async function sign({ method, url, headers = {}, payloadHash, credentials, region, date = new Date() }) {
  const u = new URL(url);
  const amz = amzDate(date);
  const all = { host: u.host, 'x-amz-date': amz, 'x-amz-content-sha256': payloadHash };
  for (const [k, v] of Object.entries(headers)) all[k.toLowerCase()] = v;
  // Temporary keys, as from single sign-on, prove themselves with their session token.
  if (credentials.sessionToken) all['x-amz-security-token'] = credentials.sessionToken;
  const s = await signature({ method, url: u, headers: all, payloadHash, credentials, region, amz });
  delete all.host;
  all.authorization = `AWS4-HMAC-SHA256 Credential=${credentials.accessKey}/${s.scope}, SignedHeaders=${s.signedHeaders}, Signature=${s.signature}`;
  return all;
}

/** A presigned URL, valid for `expires` seconds from `date`, that signs only the host. */
export async function presign({ method = 'GET', url, credentials, region, date = new Date(), expires }) {
  const u = new URL(url);
  const amz = amzDate(date);
  const params = {
    'X-Amz-Algorithm': 'AWS4-HMAC-SHA256',
    'X-Amz-Credential': `${credentials.accessKey}/${amz.slice(0, 8)}/${region}/s3/aws4_request`,
    'X-Amz-Date': amz,
    'X-Amz-Expires': String(expires),
    'X-Amz-SignedHeaders': 'host',
  };
  if (credentials.sessionToken) params['X-Amz-Security-Token'] = credentials.sessionToken;
  const extra = Object.entries(params).map(([k, v]) => `${k}=${uriEncode(v)}`);
  u.search = [u.search.replace(/^\?/, ''), ...extra].filter(Boolean).join('&');
  const s = await signature({ method, url: u, headers: { host: u.host }, payloadHash: UNSIGNED, credentials, region, amz });
  u.search += `&X-Amz-Signature=${s.signature}`;
  return u.toString();
}
