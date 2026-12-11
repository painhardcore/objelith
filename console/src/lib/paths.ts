const enc = encodeURIComponent

export const bucketHref = (bucket: string, prefix = '') => `/buckets/${enc(bucket)}/${prefix.split('/').map(enc).join('/')}`

export function parseBucketPath(path: string) {
  const rest = path.replace(/^\/buckets\//, '')
  const cut = rest.indexOf('/')
  const bucket = decodeURIComponent(cut < 0 ? rest : rest.slice(0, cut))
  const prefix = cut < 0 ? '' : rest.slice(cut + 1).split('/').map(decodeURIComponent).join('/')
  return { bucket, prefix }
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
