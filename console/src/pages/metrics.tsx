import { useState } from 'react'
import { LineChart } from '@/components/line-chart'
import { MissingNodes, NodePicker } from '@/components/node-picker'
import { ALL_NODES } from '@/lib/cluster'
import { Facts, Section } from '@/components/kit'
import { Page, PageHeader } from '@/components/page'
import { Problem } from '@/components/problem'
import { Status } from '@/components/status'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table'
import { EVERY, useLive } from '@/lib/metrics'
import { sum, type Sample } from '@/lib/prom'
import { byteRate, bytes, count, duration, perSecond, seconds } from '@/lib/format'

function byApi(m: Sample[]) {
  const rows = new Map<string, { requests: number; errors: number; time: number; timed: number }>()
  const row = (api: string) => rows.get(api) ?? rows.set(api, { requests: 0, errors: 0, time: 0, timed: 0 }).get(api)!
  for (const s of m) {
    const api = s.labels.api
    if (!api || api === 'Admin') continue
    if (s.name === 'objelith_requests_total') {
      row(api).requests += s.value
      if (Number(s.labels.code) >= 400) row(api).errors += s.value
    } // 404s, but no failures: the console reads every setting of a bucket, made or not.
    else if (s.name === 'objelith_unset_settings_total') row(api).errors -= s.value
    else if (s.name === 'objelith_request_duration_seconds_sum') row(api).time += s.value
    else if (s.name === 'objelith_request_duration_seconds_count') row(api).timed += s.value
  }
  return [...rows].sort((a, b) => b[1].requests - a[1].requests)
}

export default function Metrics() {
  const [node, setNode] = useState(ALL_NODES)
  const live = useLive(node)
  const m = live.last
  const v = (name: string) => (m ? sum(m, name) : 0)
  const beyond = v('objelith_blobs_beyond_repair_total')
  const dropped = v('objelith_audit_dropped_total') + v('objelith_access_log_dropped_total')
  return (
    <Page wide>
      <PageHeader title="Metrics" lead={`What the nodes are doing, sampled every ${EVERY / 1000} seconds. Prometheus scrapes the same numbers from /_metrics on each.`} actions={<NodePicker allowAll value={node} onChange={setNode} />} />
      {live.error != null && <Problem error={live.error} />}
      <MissingNodes nodes={live.missing} />
      <div className="grid gap-4 md:grid-cols-2">
        <LineChart title="S3 requests" heading="h2" fmt={perSecond} names={['Requests']} series={live.requests} every={EVERY} />
        <LineChart title="Throughput" heading="h2" fmt={byteRate} names={['In', 'Out']} series={live.bytes} every={EVERY} />
        <LineChart title="Errors" heading="h2" fmt={perSecond} names={['4xx', '5xx']} series={live.errors} every={EVERY} />
        <LineChart title="Time to first byte" heading="h2" fmt={seconds} names={['Median', '99th percentile']} series={live.latency} every={EVERY} />
      </div>
      <div className="grid grid-cols-1 gap-4 lg:grid-cols-[2fr_1fr]">
        <Section title="By API" description="Totals since each node started.">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>API</TableHead>
                <TableHead className="text-right">Requests</TableHead>
                <TableHead className="text-right">Failed</TableHead>
                <TableHead className="text-right">Mean time</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {m &&
                byApi(m).map(([api, r]) => (
                  <TableRow key={api}>
                    <TableCell>{api}</TableCell>
                    <TableCell className="text-right">{count(r.requests)}</TableCell>
                    <TableCell className="text-right">{r.errors ? `${count(r.errors)} (${((r.errors / r.requests) * 100).toFixed(1)}%)` : '0'}</TableCell>
                    <TableCell className="text-right">{r.timed ? seconds(r.time / r.timed) : ''}</TableCell>
                  </TableRow>
                ))}
            </TableBody>
          </Table>
        </Section>
        <Section title="Health" description="Counters since each node started.">
          {m && (
            <Facts
              items={[
                [node === ALL_NODES ? 'This node up for' : 'Up for', duration(v('objelith_uptime_seconds'))],
                ['Memory', bytes(v('objelith_resident_memory_bytes'))],
                ['Received', bytes(v('objelith_received_bytes_total'))],
                ['Sent', bytes(v('objelith_sent_bytes_total'))],
                ['Shards rebuilt', count(v('objelith_shards_rebuilt_total'))],
                ['Scrubs', count(v('objelith_scrubs_total'))],
                ['Beyond repair', beyond ? <Status level="fault">{count(beyond)} blobs</Status> : '0'],
                ['Throttled', count(v('objelith_requests_throttled_total'))],
                ['Events waiting', count(v('objelith_events_queued'))],
                ['Events set aside', v('objelith_events_parked') ? <Status level="fault">{count(v('objelith_events_parked'))}</Status> : '0'],
                ['Log records dropped', dropped ? <Status level="warn">{count(dropped)}</Status> : '0'],
                ['Metadata commits', `${count(v('objelith_commit_ops_total'))} in ${count(v('objelith_commit_batches_total'))} batches`],
              ]}
            />
          )}
        </Section>
      </div>
    </Page>
  )
}
