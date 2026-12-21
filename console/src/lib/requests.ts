/** An audit record: one S3 request, as the trace streams it and the audit log keeps it. */
export type RequestRecord = {
  time: string
  api: string
  method: string
  bucket: string | null
  object: string | null
  status: number
  accessKey: string | null
  remoteIP: string
  requestBytes: number
  responseBytes: number
  timeToResponseMs: number
  requestID: string
  node?: string
  userAgent: string | null
}

export type Only = 'all' | 'errors' | 'slow'

export function matching(records: RequestRecord[], filter: string, only: Only) {
  const needle = filter.toLowerCase()
  return records
    .filter((r) => (only === 'errors' ? r.status >= 400 : only === 'slow' ? r.timeToResponseMs > 100 : true))
    .filter((r) => !needle || `${r.api} ${r.bucket ?? ''}/${r.object ?? ''} ${r.accessKey ?? ''} ${r.remoteIP} ${r.status}`.toLowerCase().includes(needle))
}
