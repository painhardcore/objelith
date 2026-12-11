import { useEffect, useState } from 'react'
import { WINDOW } from '@/components/line-chart'
import { parse, quantile, sum, type Sample } from './prom'
import { useSession } from './session'

export const EVERY = 3000

const app = (l: Record<string, string>) => l.api !== 'Admin'

export type Live = {
  requests: (number | null)[][]
  bytes: (number | null)[][]
  errors: (number | null)[][]
  latency: (number | null)[][]
  last: Sample[] | null
  error: unknown
}

const empty = (k: number) => Array.from({ length: k }, () => [] as (number | null)[])
const push = (series: (number | null)[][], values: (number | null)[]) => series.map((list, k) => [...list, values[k] ?? null].slice(-WINDOW))

export function useLive(): Live {
  const { client } = useSession()
  const [live, setLive] = useState<Live>({ requests: empty(1), bytes: empty(2), errors: empty(2), latency: empty(2), last: null, error: null })

  useEffect(() => {
    let prev: { t: number; m: Sample[] } | null = null
    let on = true
    let timer: ReturnType<typeof setTimeout>
    const tick = async () => {
      try {
        const now = { t: performance.now() / 1000, m: parse(await client.metrics()) }
        const before = prev
        prev = now
        if (on)
          setLive((l) => {
            if (!before) return { ...l, last: now.m, error: null }
            const dt = now.t - before.t
            const rate = (name: string, keep?: (l: Record<string, string>) => boolean) => {
              const d = sum(now.m, name, keep) - sum(before.m, name, keep)
              return d >= 0 ? d / dt : null
            }
            return {
              requests: push(l.requests, [rate('objelith_requests_total', app)]),
              bytes: push(l.bytes, [rate('objelith_received_bytes_total'), rate('objelith_sent_bytes_total')]),
              errors: push(l.errors, [
                rate('objelith_requests_total', (x) => app(x) && x.code!.startsWith('4')),
                rate('objelith_requests_total', (x) => app(x) && x.code!.startsWith('5')),
              ]),
              latency: push(l.latency, [0.5, 0.99].map((q) => quantile(q, before.m, now.m, 'objelith_request_duration_seconds_bucket', app))),
              last: now.m,
              error: null,
            }
          })
      } catch (error) {
        if (on) setLive((l) => ({ ...l, error }))
      }
      if (on) timer = setTimeout(tick, EVERY)
    }
    tick()
    return () => {
      on = false
      clearTimeout(timer)
    }
  }, [client])

  return live
}
