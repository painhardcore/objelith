import { useEffect, useState } from 'react'
import { adminPath, ALL_NODES, useClusterState } from './cluster'
import { parse, type Sample } from './prom'
import { useSession } from './session'

export const EVERY = 3000

type Series = (number | null)[]

export type Live = {
  requests: Series[]
  bytes: Series[]
  errors: Series[]
  latency: Series[]
  last: Sample[] | null
  missing: string[]
  error: unknown
}

// Each node samples these every 3 seconds and keeps the last 3 minutes, so graphs open full.
type History = { requests: Series; received: Series; sent: Series; client_errors: Series; server_errors: Series; p50: Series; p99: Series; missing?: string[] }

const NONE: Live = { requests: [[]], bytes: [[], []], errors: [[], []], latency: [[], []], last: null, missing: [], error: null }

const FROM_THIS_NODE_ONLY = /^objelith_(uptime_seconds|buckets|bucket_\w+|events_(queued|parked)|commit_(ops|batches)_total)$/

export function useLive(node: string): Live {
  const { client } = useSession()
  const [live, setLive] = useState(NONE)
  const { data, error } = useClusterState(10000)
  const others = node === ALL_NODES ? data?.cluster.nodes.map((n) => n.node).join() : ''

  useEffect(() => {
    if (others === undefined) return
    const one = async () => {
      const [h, text] = await Promise.all([client.admin<History>('GET', adminPath(node, 'metrics/history')), client.metrics(adminPath(node, 'metrics'))])
      return { h, last: parse(text), missing: [] }
    }
    const all = async () => {
      const missing = new Set<string>()
      const other = async (n: string) => {
        try {
          return parse(await client.metrics(adminPath(n, 'metrics')))
        } catch {
          missing.add(n)
          return []
        }
      }
      const [h, here, ...rest] = await Promise.all([client.admin<History>('GET', 'metrics/history/all'), client.metrics(), ...others.split(',').filter(Boolean).map(other)])
      for (const n of h.missing ?? []) missing.add(n)
      return { h, last: [...parse(here), ...rest.flat().filter((s) => !FROM_THIS_NODE_ONLY.test(s.name))], missing: [...missing] }
    }
    let on = true
    let timer: ReturnType<typeof setTimeout>
    const tick = async () => {
      try {
        const { h, last, missing } = await (node === ALL_NODES ? all() : one())
        if (on)
          setLive({
            requests: [h.requests],
            bytes: [h.received, h.sent],
            errors: [h.client_errors, h.server_errors],
            latency: [h.p50, h.p99],
            last,
            missing,
            error: null,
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
  }, [client, node, others])
  useEffect(() => () => setLive(NONE), [node])

  return error ? { ...live, error } : live
}
