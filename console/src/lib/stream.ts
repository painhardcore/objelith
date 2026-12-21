import { useEffect, useRef, useState } from 'react'
import { ApiError } from '@/lib/api'
import { useSession } from '@/lib/session'

const refused = (e: unknown) => e instanceof ApiError && e.status >= 400 && e.status < 500

/** The JSON lines an admin stream sends, newest first, up to `keep`; none are added while `paused`. */
export function useStream<T>(path: string, paused: boolean, keep: number, { accept = () => true, clearOnReopen = false }: { accept?: (r: T) => boolean; clearOnReopen?: boolean } = {}) {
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
    const read = async (again: boolean) => {
      const res = await client.request('GET', path, { signal: stop.signal })
      setError(null)
      if (again && clearOnReopen && !pausedRef.current) setRecords([])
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
    const run = async () => {
      for (let again = false; !stop.signal.aborted; again = true) {
        const e = await read(again).then(
          () => new ApiError(0, 'NetworkError', 'The server ended the stream.'),
          (e) => (e instanceof TypeError ? new ApiError(0, 'NetworkError', `The stream broke off: ${e.message}`) : e),
        )
        if (stop.signal.aborted) return
        setError(e)
        if (refused(e)) return
        await new Promise((r) => setTimeout(r, 1000))
      }
    }
    run()
    return () => stop.abort()
  }, [client, path, keep, clearOnReopen])

  return { records, skipped, error, clear: () => setRecords([]) }
}
