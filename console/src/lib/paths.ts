const enc = encodeURIComponent

export const bucketHref = (bucket: string, prefix = '') => `/buckets/${enc(bucket)}/${prefix.split('/').map(enc).join('/')}`

export function parseBucketPath(path: string) {
  const rest = path.replace(/^\/buckets\//, '')
  const cut = rest.indexOf('/')
  const bucket = decodeURIComponent(cut < 0 ? rest : rest.slice(0, cut))
  const prefix = cut < 0 ? '' : rest.slice(cut + 1).split('/').map(decodeURIComponent).join('/')
  return { bucket, prefix }
}

/** The last folder of a prefix. A folder may have an empty name, as in `a//b`. */
export const folderName = (prefix: string) => prefix.split('/').at(-2) || '/'

export function folders(prefix: string) {
  const names = prefix.split('/').slice(0, -1)
  return names.map((_, i) => names.slice(0, i + 1).join('/') + '/').map((p) => ({ label: folderName(p), prefix: p }))
}

export const BUCKET_TABS = [
  ['objects', 'Objects'],
  ['settings', 'Settings'],
  ['access', 'Access'],
  ['lifecycle', 'Lifecycle'],
  ['events', 'Events'],
  ['replication', 'Replication'],
  ['activity', 'Activity'],
] as const
export type BucketTab = (typeof BUCKET_TABS)[number][0]
/** The tabs a user sees: only root may follow the server's live changes. */
export const bucketTabs = (root: boolean) => BUCKET_TABS.filter(([t]) => root || t !== 'activity')

export const manageHref = (bucket: string, tab: BucketTab) => (tab === 'objects' ? bucketHref(bucket) : `/manage/${enc(bucket)}/${tab}`)

export function parseManagePath(path: string) {
  const [bucket = '', tab = 'settings'] = path.replace(/^\/manage\//, '').split('/')
  return { bucket: decodeURIComponent(bucket), tab: (BUCKET_TABS.some(([t]) => t === tab) ? tab : 'settings') as BucketTab }
}
