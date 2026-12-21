import { bytes, host } from '@/lib/format'
import type { RequestRecord } from '@/lib/requests'
import { cn } from '@/lib/utils'

const tone = (s: number) => (s >= 500 ? 'text-destructive' : s >= 400 ? 'text-warn' : 'text-ok')

export function RequestTable({ records, time }: { records: RequestRecord[]; time: (iso: string) => string }) {
  const nodes = records.some((r) => r.node)
  return (
    <div className="overflow-x-auto rounded-lg border bg-card">
      <table className="w-full text-sm" aria-label="Requests">
        <thead className="border-b text-left text-muted-foreground">
          <tr className="h-9 [&>th]:px-3 [&>th]:font-medium">
            <th>Time</th>
            <th>Status</th>
            <th>API</th>
            <th>Bucket and key</th>
            <th className="text-right">Took</th>
            <th className="text-right">In</th>
            <th className="text-right">Out</th>
            <th>User</th>
            <th>From</th>
            {nodes && <th>Node</th>}
          </tr>
        </thead>
        <tbody className="font-mono text-xs">
          {records.map((r) => (
            <tr key={r.requestID} className="h-8 border-b last:border-0 hover:bg-muted/60 [&>td]:px-3 [&>td]:whitespace-nowrap">
              <td className="text-muted-foreground" title={r.time}>
                {time(r.time)}
              </td>
              <td className={cn('font-semibold', tone(r.status))}>{r.status}</td>
              <td className="max-w-56 truncate" title={r.api}>
                {r.api}
              </td>
              <td className="max-w-60 truncate" title={`${r.bucket ?? ''}/${r.object ?? ''}`}>
                {r.bucket ?? ''}
                {r.object ? `/${r.object}` : ''}
              </td>
              <td className={cn('text-right', r.timeToResponseMs > 100 && 'text-warn')}>{r.timeToResponseMs.toFixed(1)} ms</td>
              <td className="text-right">{r.requestBytes ? bytes(r.requestBytes) : ''}</td>
              <td className="text-right">{r.responseBytes ? bytes(r.responseBytes) : ''}</td>
              <td className="max-w-28 truncate" title={r.accessKey ?? 'anonymous'}>
                {r.accessKey ?? 'anonymous'}
              </td>
              <td className="text-muted-foreground">{r.remoteIP}</td>
              {nodes && <td className="text-muted-foreground">{r.node ? host(r.node) : 'This node'}</td>}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}
