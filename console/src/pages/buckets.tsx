import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { Link, useLocation } from 'wouter'
import { DatabaseIcon, EllipsisIcon, FolderOpenIcon, GaugeIcon, PlusIcon, SettingsIcon, Trash2Icon } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { DropdownMenu, DropdownMenuContent, DropdownMenuGroup, DropdownMenuItem, DropdownMenuSeparator, DropdownMenuTrigger } from '@/components/ui/dropdown-menu'
import { Empty, EmptyContent, EmptyDescription, EmptyHeader, EmptyMedia, EmptyTitle } from '@/components/ui/empty'
import { Field, FieldDescription, FieldLabel } from '@/components/ui/field'
import { Input } from '@/components/ui/input'
import { Skeleton } from '@/components/ui/skeleton'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table'
import { CreateBucket } from '@/components/create-bucket'
import { QuotaDialog } from '@/components/quota'
import { Page, PageHeader } from '@/components/page'
import { Problem } from '@/components/problem'
import { Search } from '@/components/search'
import { SortHead, sorted, useSort } from '@/components/sort'
import type { Usage } from '@/lib/api'
import { isDenied } from '@/lib/errors'
import { useAction, useConfirm } from '@/lib/feedback'
import { bytes, count, date, plural } from '@/lib/format'
import { useMay } from '@/lib/may'
import { bucketHref, bucketTabs, manageHref } from '@/lib/paths'
import { useSession } from '@/lib/session'
import { cn } from '@/lib/utils'

/** What a bucket has switched on, in a few words; public access stands out. */
function Features({ u }: { u: Usage }) {
  const on = [
    u.versioning === 'Enabled' ? 'Versioned' : u.versioning === 'Suspended' ? 'Versioning paused' : null,
    u.object_lock && 'Locked',
    u.encrypted && 'Encrypted',
    u.replicated && 'Replicated',
    u.lifecycle > 0 && plural(u.lifecycle, 'lifecycle rule'),
    u.events > 0 && plural(u.events, 'event rule'),
  ].filter((x): x is string => !!x)
  return (
    <div className="flex flex-wrap gap-1">
      {u.public && <span className="rounded-md border border-warn/50 px-1.5 text-xs text-warn">Public</span>}
      {on.map((f) => (
        <span key={f} className="rounded-md border px-1.5 text-xs text-muted-foreground">
          {f}
        </span>
      ))}
    </div>
  )
}

function QuotaMeter({ u }: { u: Usage }) {
  if (u.quota == null) return <span className="text-muted-foreground">None</span>
  const used = u.quota ? Math.min(u.bytes / u.quota, 1) : 1
  return (
    <span className="flex items-center gap-2">
      {bytes(u.quota)}
      <span className="h-1.5 w-16 overflow-hidden rounded-full bg-muted" role="img" aria-label={`${Math.round(used * 100)}% of the quota used`}>
        <span className={cn('block h-full rounded-full', used > 0.9 ? 'bg-destructive' : 'bg-data')} style={{ width: `${(used * 100).toFixed(1)}%` }} />
      </span>
    </span>
  )
}

function OpenByName({ lead }: { lead: string }) {
  const [, navigate] = useLocation()
  const [name, setName] = useState('')
  return (
    <form
      className="flex flex-wrap items-end gap-2 rounded-lg border bg-card p-4"
      onSubmit={(e) => {
        e.preventDefault()
        navigate(bucketHref(name))
      }}
    >
      <Field className="max-w-xs">
        <FieldLabel htmlFor="open-bucket">Open a bucket by name</FieldLabel>
        <FieldDescription>{lead}</FieldDescription>
        <Input id="open-bucket" required spellCheck={false} value={name} onChange={(e) => setName(e.target.value)} />
      </Field>
      <Button type="submit" variant="outline">
        Open bucket
      </Button>
    </form>
  )
}

// Of its own, so what these keys may do in a bucket is asked only once its menu opens.
function DeleteItem({ bucket, onClick }: { bucket: string; onClick: () => void }) {
  const may = useMay(bucket)
  return (
    <DropdownMenuItem variant="destructive" disabled={!may('s3:DeleteBucket')} onClick={onClick}>
      <Trash2Icon />
      Delete
    </DropdownMenuItem>
  )
}

type Key = 'name' | 'objects' | 'bytes' | 'created'

export default function Buckets() {
  const { client, root } = useSession()
  const confirm = useConfirm()
  const [, navigate] = useLocation()
  const may = useMay()
  const [creating, setCreating] = useState(false)
  const [quotaFor, setQuotaFor] = useState<Usage | null>(null)
  const [filter, setFilter] = useState('')
  const [sort, toggle] = useSort<Key>('name')
  const buckets = useQuery({ queryKey: ['buckets'], queryFn: () => client.buckets().catch((e) => (isDenied(e) ? null : Promise.reject(e))) })
  const usage = useQuery({ queryKey: ['usage'], queryFn: () => client.admin<Usage[]>('GET', 'usage'), enabled: root })
  const remove = useAction((name: string) => client.deleteBucket(name), { done: (n) => `Deleted bucket ${n}.`, invalidate: [['buckets'], ['usage']] })

  const use = new Map((usage.data ?? []).map((u) => [u.bucket, u]))
  const list = buckets.data ?? []
  const rows = sorted(
    list.filter((b) => b.name.includes(filter.trim().toLowerCase())),
    sort,
    (b, k) => (k === 'name' ? b.name : k === 'created' ? b.created : (use.get(b.name)?.[k] ?? -1)),
  )

  const actions = may('s3:CreateBucket') && (
    <Button onClick={() => setCreating(true)}>
      <PlusIcon data-icon="inline-start" />
      Create bucket
    </Button>
  )

  return (
    <Page>
      <PageHeader title="Buckets" lead={root ? undefined : 'Usage and quotas show for the root user only.'} actions={actions} />
      <CreateBucket open={creating} onOpenChange={setCreating} />
      {quotaFor && <QuotaDialog usage={quotaFor} onClose={() => setQuotaFor(null)} />}
      {buckets.error ? (
        <Problem error={buckets.error} retry={() => buckets.refetch()} />
      ) : buckets.isPending ? (
        <Skeleton className="h-64 w-full" />
      ) : buckets.data === null ? (
        <OpenByName lead="These keys may not list buckets, but their policies may still allow some." />
      ) : !list.length ? (
        <Empty className="border">
          <EmptyHeader>
            <EmptyMedia variant="icon">
              <DatabaseIcon />
            </EmptyMedia>
            <EmptyTitle>No buckets yet</EmptyTitle>
            <EmptyDescription>{actions ? 'Create one, then drop files into it.' : 'These keys may not create one.'}</EmptyDescription>
          </EmptyHeader>
          <EmptyContent>{actions}</EmptyContent>
        </Empty>
      ) : (
        <div className="flex flex-col gap-3">
          <Search value={filter} onChange={setFilter} label="Filter buckets" />
          <div className="rounded-lg border bg-card">
            <Table>
              <TableHeader>
                <TableRow>
                  <SortHead k="name" sort={sort} toggle={toggle}>
                    Name
                  </SortHead>
                  {root && (
                    <>
                      <SortHead k="objects" sort={sort} toggle={toggle} className="text-right">
                        Object versions
                      </SortHead>
                      <SortHead k="bytes" sort={sort} toggle={toggle} className="text-right">
                        Size
                      </SortHead>
                      <TableHead>Quota</TableHead>
                      <TableHead>Features</TableHead>
                    </>
                  )}
                  <SortHead k="created" sort={sort} toggle={toggle}>
                    Created
                  </SortHead>
                  <TableHead className="w-10">
                    <span className="sr-only">Actions</span>
                  </TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {rows.map((b) => {
                  const u = use.get(b.name)
                  return (
                    <TableRow key={b.name} className="cursor-pointer" onClick={(e) => !(e.target as HTMLElement).closest('button, a, [role=menu]') && navigate(bucketHref(b.name))}>
                      <TableCell className="font-medium">
                        <Link href={bucketHref(b.name)} className="hover:underline">
                          {b.name}
                        </Link>
                      </TableCell>
                      {root && (
                        <>
                          <TableCell className="text-right">{u ? count(u.objects) : ''}</TableCell>
                          <TableCell className="text-right">{u ? bytes(u.bytes) : ''}</TableCell>
                          <TableCell>{u && <QuotaMeter u={u} />}</TableCell>
                          <TableCell className="whitespace-normal">{u && <Features u={u} />}</TableCell>
                        </>
                      )}
                      <TableCell className="text-muted-foreground">{date(b.created)}</TableCell>
                      <TableCell>
                        <DropdownMenu>
                          <DropdownMenuTrigger render={<Button variant="ghost" size="icon-sm" aria-label={`Actions for ${b.name}`} />}>
                            <EllipsisIcon />
                          </DropdownMenuTrigger>
                          <DropdownMenuContent align="end">
                            <DropdownMenuGroup>
                              <DropdownMenuItem onClick={() => navigate(bucketHref(b.name))}>
                                <FolderOpenIcon />
                                Open
                              </DropdownMenuItem>
                              {bucketTabs(root).slice(1).map(([t, l]) => (
                                <DropdownMenuItem key={t} onClick={() => navigate(manageHref(b.name, t))}>
                                  <SettingsIcon />
                                  {l}
                                </DropdownMenuItem>
                              ))}
                              {u && (
                                <DropdownMenuItem onClick={() => setQuotaFor(u)}>
                                  <GaugeIcon />
                                  Set quota
                                </DropdownMenuItem>
                              )}
                            </DropdownMenuGroup>
                            <DropdownMenuSeparator />
                            <DropdownMenuGroup>
                              <DeleteItem
                                bucket={b.name}
                                onClick={async () => {
                                  if (await confirm({ title: `Delete bucket ${b.name}?`, detail: 'The bucket must be empty. Its name becomes free for anyone to take.', action: 'Delete bucket' })) remove.mutate(b.name)
                                }}
                              />
                            </DropdownMenuGroup>
                          </DropdownMenuContent>
                        </DropdownMenu>
                      </TableCell>
                    </TableRow>
                  )
                })}
                {!rows.length && (
                  <TableRow>
                    <TableCell colSpan={root ? 7 : 3} className="py-8 text-center text-muted-foreground">
                      No bucket matches "{filter}".
                    </TableCell>
                  </TableRow>
                )}
              </TableBody>
            </Table>
          </div>
          {!root && <OpenByName lead="A bucket shared with these keys is not listed here." />}
        </div>
      )}
    </Page>
  )
}
