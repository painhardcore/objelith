import { useQuery } from '@tanstack/react-query'
import { RotateCcwIcon, Trash2Icon } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Empty, EmptyDescription, EmptyHeader, EmptyTitle } from '@/components/ui/empty'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table'
import { Section } from '@/components/kit'
import { Page, PageHeader } from '@/components/page'
import { Problem } from '@/components/problem'
import { Status } from '@/components/status'
import { useServerConfig } from '@/lib/bucket'
import { useAction, useConfirm } from '@/lib/feedback'
import { count, date, plural } from '@/lib/format'
import { useSession } from '@/lib/session'

type Queue = {
  waiting: Record<string, number>
  parked: Record<string, number>
  errors: Record<string, string>
  jobs: { target: string; number: number; key: string | null; attempts: number; error: string; parked: string }[]
}

export default function QueuePage() {
  const { client } = useSession()
  const confirm = useConfirm()
  const cfg = useServerConfig()
  const q = useQuery({ queryKey: ['queue'], queryFn: () => client.admin<Queue>('GET', 'queue'), refetchInterval: 5000 })
  const act = useAction((a: { action: 'retry' | 'drop'; target?: string; number?: number }) => client.admin('POST', `queue/${a.action}`, { target: a.target, number: a.number }), {
    done: (a) => (a.action === 'retry' ? 'Put back in the queue.' : 'Dropped.'),
    invalidate: [['queue']],
  })
  const name = (target: string) => {
    const t = cfg.data?.targets.find((x) => x.arn === target)
    if (t) return `${t.kind} ${target.split(':')[4]}: ${t.where}`
    const r = cfg.data?.remotes.find((x) => x.arn === target)
    return r ? `Replication to ${r.id}: ${r.host}` : target
  }
  const targets = [...new Set([...Object.keys(q.data?.waiting ?? {}), ...Object.keys(q.data?.parked ?? {}), ...(cfg.data?.targets.map((t) => t.arn) ?? []), ...(cfg.data?.remotes.map((r) => r.arn) ?? [])])]
  const drop = async (target?: string, number?: number) => {
    if (await confirm({ title: number != null ? `Drop job ${number}?` : target ? 'Drop every job set aside for this target?' : 'Drop every job set aside?', detail: 'The records are deleted and never delivered.', action: 'Drop' }))
      act.mutate({ action: 'drop', target, number })
  }
  return (
    <Page>
      <PageHeader title="Queue" lead="Event records and replication copies wait here until their target takes them. Ones the target refused for good are set aside, with why." />
      {q.error && <Problem error={q.error} retry={() => q.refetch()} />}
      <Section title="Targets" description="Every configured target, with what waits for it.">
        {targets.length === 0 ? (
          <p className="text-sm text-muted-foreground">No event targets or remote servers are configured.</p>
        ) : (
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Target</TableHead>
                <TableHead className="text-right">Waiting</TableHead>
                <TableHead className="text-right">Set aside</TableHead>
                <TableHead className="w-48"><span className="sr-only">Actions</span></TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {targets.map((t) => {
                const parked = q.data?.parked[t] ?? 0
                const waiting = q.data?.waiting[t] ?? 0
                return (
                  <TableRow key={t}>
                    <TableCell className="whitespace-normal">
                      <span className="block">{name(t)}</span>
                      <span className="font-mono text-xs text-muted-foreground">{t}</span>
                      {q.data?.errors[t] && <span className="block text-xs text-warn">Waiting: {q.data.errors[t]}</span>}
                    </TableCell>
                    <TableCell className="text-right">{waiting ? <Status level="drain">{count(waiting)}</Status> : '0'}</TableCell>
                    <TableCell className="text-right">{parked ? <Status level="fault">{count(parked)}</Status> : '0'}</TableCell>
                    <TableCell className="text-right">
                      {parked > 0 && (
                        <>
                          <Button variant="ghost" size="sm" disabled={act.isPending} onClick={() => act.mutate({ action: 'retry', target: t })}>
                            Retry all
                          </Button>
                          <Button variant="ghost" size="sm" disabled={act.isPending} onClick={() => drop(t)}>
                            Drop all
                          </Button>
                        </>
                      )}
                    </TableCell>
                  </TableRow>
                )
              })}
            </TableBody>
          </Table>
        )}
      </Section>
      <Section title="Set aside" description={q.data && q.data.jobs.length ? `The first ${plural(q.data.jobs.length, 'job')}. Retry once the target is fixed.` : undefined}>
        {q.data && q.data.jobs.length === 0 ? (
          <Empty>
            <EmptyHeader>
              <EmptyTitle>Nothing set aside</EmptyTitle>
              <EmptyDescription>Every target took what it was sent.</EmptyDescription>
            </EmptyHeader>
          </Empty>
        ) : (
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Job</TableHead>
                <TableHead>Key</TableHead>
                <TableHead>Why</TableHead>
                <TableHead>Set aside</TableHead>
                <TableHead className="w-24"><span className="sr-only">Actions</span></TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {q.data?.jobs.map((j) => (
                <TableRow key={`${j.target}-${j.number}`}>
                  <TableCell>
                    <span className="block">{j.number}</span>
                    <span className="text-xs text-muted-foreground">{plural(j.attempts, 'attempt')}</span>
                  </TableCell>
                  <TableCell className="max-w-48 truncate font-mono text-xs">{j.key}</TableCell>
                  <TableCell className="max-w-md text-xs whitespace-normal text-destructive">{j.error}</TableCell>
                  <TableCell className="text-xs">{date(j.parked)}</TableCell>
                  <TableCell className="text-right">
                    <Button variant="ghost" size="icon-sm" aria-label={`Retry job ${j.number}`} onClick={() => act.mutate({ action: 'retry', target: j.target, number: j.number })}>
                      <RotateCcwIcon />
                    </Button>
                    <Button variant="ghost" size="icon-sm" aria-label={`Drop job ${j.number}`} onClick={() => drop(j.target, j.number)}>
                      <Trash2Icon />
                    </Button>
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        )}
      </Section>
    </Page>
  )
}
