// The console's client for this server: S3 and the admin API, every request signed in the browser.
// The keys live in this tab's sessionStorage only, and leave it only as signatures.

import { UNSIGNED, presign, sha256Hex, sign, uriEncode } from './sigv4.js';

// Everything the console keeps in sessionStorage starts with this.
const PREFIX = 'objelith.console.';
const KEY = PREFIX + 'credentials';

export class ApiError extends Error {
  constructor(status, code, message) {
    super(message);
    this.status = status;
    this.code = code;
  }
}

export const saved = () => JSON.parse(sessionStorage.getItem(KEY) ?? 'null');
/** Clears the keys and everything else the console kept in this tab. */
export function forget() {
  for (const k of Object.keys(sessionStorage)) if (k.startsWith(PREFIX)) sessionStorage.removeItem(k);
}

const bucketPath = (bucket) => '/' + uriEncode(bucket);
// One segment, slashes encoded: URL parsing would resolve a key's '.' and '..' segments (even
// encoded ones) and address another object. A key of only one of them stays such a segment.
function objectPath(bucket, key) {
  if (key === '.' || key === '..') throw new ApiError(0, 'UnaddressableKey', `A browser cannot address the key "${key}": use an S3 client for it.`);
  return `${bucketPath(bucket)}/${uriEncode(key)}`;
}

function url(path, query = {}) {
  const q = Object.entries(query).filter(([, v]) => v != null).map(([k, v]) => `${uriEncode(k)}=${uriEncode(String(v))}`);
  return location.origin + path + (q.length ? '?' + q.join('&') : '');
}

async function failure(status, statusText, text) {
  const doc = text ? new DOMParser().parseFromString(text, 'application/xml') : null;
  const pick = (tag) => doc?.getElementsByTagName(tag)[0]?.textContent;
  return new ApiError(status, pick('Code') || statusText || 'Error', pick('Message') || text || `The server answered ${status} ${statusText}.`);
}

const xml = (text) => new DOMParser().parseFromString(text, 'application/xml');

const PART = 64 << 20;
const all = (node, tag) => Array.from(node.getElementsByTagName(tag));
const text = (node, tag) => node.getElementsByTagName(tag)[0]?.textContent ?? '';

export class Client {
  /** `credentials`: { accessKey, secretKey, region }, plus { sessionToken, expires, user } for single sign-on. */
  constructor(credentials) {
    this.credentials = credentials;
  }

  remember() {
    sessionStorage.setItem(KEY, JSON.stringify(this.credentials));
  }

  /** A signed request; resolves to the Response, or throws an ApiError with the server's reason. */
  async request(method, path, { query, body, headers = {} } = {}) {
    const u = url(path, query);
    const payloadHash = body instanceof Blob ? UNSIGNED : await sha256Hex(body ?? '');
    const signed = await sign({ method, url: u, headers, payloadHash, credentials: this.credentials, region: this.credentials.region });
    let res;
    try {
      res = await fetch(u, { method, headers: signed, body, cache: 'no-store' });
    } catch (e) {
      throw new ApiError(0, 'NetworkError', `The server can't be reached: ${e.message}`);
    }
    if (!res.ok) throw await failure(res.status, res.statusText, await res.text());
    return res;
  }

  /** An admin API call: parsed JSON, or null for an empty answer. */
  async admin(method, path, json) {
    const res = await this.request(method, `/_admin/v1/${path}`, json === undefined ? {} : { body: JSON.stringify(json) });
    const body = await res.text();
    return body ? JSON.parse(body) : null;
  }

  async metrics() {
    return (await this.request('GET', '/_admin/v1/metrics')).text();
  }

  async buckets() {
    const doc = xml(await (await this.request('GET', '/')).text());
    return all(doc, 'Bucket').map((b) => ({ name: text(b, 'Name'), created: text(b, 'CreationDate') }));
  }

  createBucket(name) {
    return this.request('PUT', bucketPath(name));
  }

  deleteBucket(name) {
    return this.request('DELETE', bucketPath(name));
  }

  /** One page of a listing: folders under `prefix`, objects, and the token for the next page. */
  async list(bucket, prefix, token) {
    const query = { 'list-type': 2, delimiter: '/', prefix, 'max-keys': 200, 'continuation-token': token };
    const doc = xml(await (await this.request('GET', bucketPath(bucket), { query })).text());
    return {
      folders: all(doc, 'CommonPrefixes').map((p) => text(p, 'Prefix')),
      objects: all(doc, 'Contents').map((c) => ({ key: text(c, 'Key'), size: Number(text(c, 'Size')), modified: text(c, 'LastModified'), etag: text(c, 'ETag') })),
      next: text(doc, 'NextContinuationToken') || null,
    };
  }

  /** The object's headers, as [name, value] pairs. */
  async head(bucket, key) {
    return [...(await this.request('HEAD', objectPath(bucket, key))).headers];
  }

  exists(bucket, key) {
    return this.head(bucket, key).then(() => true, (e) => (e.status === 404 ? false : Promise.reject(e)));
  }

  deleteObject(bucket, key) {
    return this.request('DELETE', objectPath(bucket, key));
  }

  /** A link that downloads the object for the next five minutes, streamed by the browser. */
  downloadUrl(bucket, key) {
    const name = key.split('/').at(-1);
    const u = url(objectPath(bucket, key), { 'response-content-disposition': `attachment; filename*=UTF-8''${uriEncode(name)}` });
    return presign({ url: u, credentials: this.credentials, region: this.credentials.region, expires: 300 });
  }

  /**
   * Uploads a file, reporting progress as (sent, total) bytes: with one PUT, or in parts of
   * 64 MiB when larger, so that no request is huge and no single-PUT size limit applies.
   */
  async upload(bucket, key, file, onProgress, replace = false) {
    const path = objectPath(bucket, key);
    const condition = replace ? {} : { 'if-none-match': '*' };
    if (file.size <= PART) return this.put(url(path), file, file.type, (sent) => onProgress(sent, file.size), condition);
    if (!replace && (await this.exists(bucket, key))) {
      throw new ApiError(412, 'PreconditionFailed', `${key} exists`);
    }
    const headers = file.type ? { 'content-type': file.type } : {};
    const id = text(xml(await (await this.request('POST', path, { query: { uploads: '' }, headers })).text()), 'UploadId');
    try {
      const parts = [];
      for (let n = 1, start = 0; start < file.size; n++, start += PART) {
        const etag = await this.put(url(path, { partNumber: n, uploadId: id }), file.slice(start, start + PART), null, (sent) => onProgress(start + sent, file.size));
        parts.push(`<Part><PartNumber>${n}</PartNumber><ETag>${etag}</ETag></Part>`);
      }
      await this.request('POST', path, { query: { uploadId: id }, headers: condition, body: `<CompleteMultipartUpload>${parts.join('')}</CompleteMultipartUpload>` });
    } catch (e) {
      // The upload's own failure is the one to report; a failed abort leaves parts that the
      // bucket's lifecycle rules or a later abort clean up.
      await this.request('DELETE', path, { query: { uploadId: id } }).catch((abort) => console.warn('Aborting the upload failed too:', abort));
      throw e;
    }
  }

  /** One PUT of `body` to the URL `u` with `extra` headers, reporting the bytes sent; resolves to the ETag. */
  async put(u, body, type, onProgress, extra = {}) {
    const headers = await sign({ method: 'PUT', url: u, payloadHash: UNSIGNED, credentials: this.credentials, region: this.credentials.region });
    return new Promise((resolve, reject) => {
      const xhr = new XMLHttpRequest();
      xhr.open('PUT', u);
      for (const [k, v] of Object.entries(headers)) xhr.setRequestHeader(k, v);
      if (type) xhr.setRequestHeader('content-type', type);
      for (const [k, v] of Object.entries(extra)) xhr.setRequestHeader(k, v);
      xhr.upload.onprogress = (e) => onProgress(e.loaded);
      xhr.onload = async () => (xhr.status < 300 ? resolve(xhr.getResponseHeader('etag')) : reject(await failure(xhr.status, xhr.statusText, xhr.responseText)));
      xhr.onerror = () => reject(new ApiError(0, 'NetworkError', 'The upload was cut off before the server answered.'));
      xhr.send(body);
    });
  }
}
