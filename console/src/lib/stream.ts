import { useEffect, useRef, useState } from 'react'
import { useSession } from '@/lib/session'

/** The JSON lines an admin stream sends, newest first, up to `keep`; none are added while `paused`. */
export function useStream<T>(path: string, paused: boolean, keep: number, accept: (r: T) => boolean = () => true) {
  const { client } = useSession()
  const [records, setRecords] = useState<T[]>([])
  const [skipped, setSkipped] = useState(0)
  const [error, setError] = useState<unknown>(null)
  const pausedRef = useRef(paused)
  const acceptRef = useRef(accept)
  useEffect(() => {
    pausedRef.current = paused
    acceptRef.current = accept
  }, [paused, accept])

  useEffect(() => {
    const stop = new AbortController()
    const run = async () => {
      const res = await client.request('GET', path, { signal: stop.signal })
      const reader = res.body!.pipeThrough(new TextDecoderStream()).getReader()
      let rest = ''
      for (;;) {
        const { value, done } = await reader.read()
        if (done) return
        const lines = (rest + value).split('\n')
        rest = lines.pop() ?? ''
        const fresh: T[] = []
        for (const line of lines) {
          if (!line) continue
          const r = JSON.parse(line)
          if ('skipped' in r) setSkipped((n) => n + r.skipped)
          else if (acceptRef.current(r)) fresh.push(r)
        }
        if (fresh.length && !pausedRef.current) setRecords((old) => [...fresh.reverse(), ...old].slice(0, keep))
      }
    }
    run().catch((e) => !stop.signal.aborted && setError(e))
    return () => stop.abort()
  }, [client, path, keep])

  return { records, skipped, error, clear: () => setRecords([]) }
}
