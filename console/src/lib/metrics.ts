import { useEffect, useState } from 'react'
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
  error: unknown
}

// The node samples these every 3 seconds and keeps the last 3 minutes, so graphs open full.
type History = { requests: Series; received: Series; sent: Series; client_errors: Series; server_errors: Series; p50: Series; p99: Series }

export function useLive(): Live {
  const { client } = useSession()
  const [live, setLive] = useState<Live>({ requests: [[]], bytes: [[], []], errors: [[], []], latency: [[], []], last: null, error: null })

  useEffect(() => {
    let on = true
    let timer: ReturnType<typeof setTimeout>
    const tick = async () => {
      try {
        const [h, text] = await Promise.all([client.admin<History>('GET', 'metrics/history'), client.metrics()])
        if (on)
          setLive({
            requests: [h.requests],
            bytes: [h.received, h.sent],
            errors: [h.client_errors, h.server_errors],
            latency: [h.p50, h.p99],
            last: parse(text),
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
  }, [client])

  return live
}
