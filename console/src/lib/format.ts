import type { Limits } from '@/lib/api'

const nf = new Intl.NumberFormat()
export const count = (n: number) => nf.format(n)
export const plural = (n: number, one: string, many = one + 's') => `${count(n)} ${n === 1 ? one : many}`

const UNITS = ['B', 'KiB', 'MiB', 'GiB', 'TiB', 'PiB', 'EiB']

export function bytes(n: number | null | undefined) {
  if (n == null || !Number.isFinite(n)) return 'unknown'
  let i = 0
  while (n >= 1024 && i < UNITS.length - 1) [n, i] = [n / 1024, i + 1]
  return `${i === 0 ? Math.round(n) : n.toFixed(n < 10 ? 2 : n < 100 ? 1 : 0)} ${UNITS[i]}`
}

export const perSecond = (n: number) => (n < 10 ? n.toFixed(1) : count(Math.round(n))) + '/s'
export const byteRate = (n: number) => bytes(n) + '/s'
export const seconds = (t: number) => (t < 1 ? `${(t * 1000).toFixed(t < 0.01 ? 1 : 0)} ms` : `${t.toFixed(2)} s`)

const df = new Intl.DateTimeFormat(undefined, { dateStyle: 'medium', timeStyle: 'short' })
export const date = (iso: string | number) => (iso ? df.format(new Date(iso)) : '')

const tf = new Intl.DateTimeFormat(undefined, { dateStyle: 'medium', timeStyle: 'medium' })
/** A date with seconds, for logs and records. */
export const dateTime = (iso: string | number) => (iso ? tf.format(new Date(iso)) : '')

const cf = new Intl.DateTimeFormat(undefined, { hour: '2-digit', minute: '2-digit', second: '2-digit', fractionalSecondDigits: 3, hourCycle: 'h23' })
/** The local time of day, to the millisecond, for live streams. */
export const clock = (iso: string) => cf.format(new Date(iso))

export function duration(secs: number) {
  const [d, hr, m] = [Math.floor(secs / 86400), Math.floor((secs % 86400) / 3600), Math.floor((secs % 3600) / 60)]
  return d ? `${d} d ${hr} h` : hr ? `${hr} h ${m} min` : m ? `${m} min` : `${Math.floor(secs)} s`
}

export const host = (u: string) => u.replace(/^https?:\/\//, '')

/** Rate limits in words, such as "100 requests, 1 MiB read a second", or "None". */
export function rateText(rate: number | null | undefined, l?: Limits | null) {
  const parts = [
    rate && plural(rate, 'request'),
    l?.reads && plural(l.reads, 'read'),
    l?.writes && plural(l.writes, 'write'),
    l?.lists && plural(l.lists, 'listing'),
    l?.deletes && plural(l.deletes, 'delete'),
    l?.read_bytes && `${bytes(l.read_bytes)} read`,
    l?.write_bytes && `${bytes(l.write_bytes)} written`,
  ].filter(Boolean)
  return parts.length ? `${parts.join(', ')} a second` : 'None'
}
