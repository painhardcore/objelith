import { useEffect, useMemo, useRef, useState } from 'react'
import { useInfiniteQuery, useQueryClient } from '@tanstack/react-query'
import { useWindowVirtualizer } from '@tanstack/react-virtual'
import { Link, useLocation } from 'wouter'
import { ArrowUpIcon, CalculatorIcon, CopyIcon, DownloadIcon, EllipsisIcon, FileIcon, FileXIcon, FolderIcon, FolderPlusIcon, FolderUpIcon, HistoryIcon, InboxIcon, LinkIcon, RotateCcwIcon, RotateCwIcon, Trash2Icon, UploadIcon, XIcon } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Checkbox } from '@/components/ui/checkbox'
import { ContextMenu, ContextMenuContent, ContextMenuGroup, ContextMenuItem, ContextMenuSeparator, ContextMenuTrigger } from '@/components/ui/context-menu'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '@/components/ui/dialog'
import { DropdownMenu, DropdownMenuContent, DropdownMenuGroup, DropdownMenuItem, DropdownMenuSeparator, DropdownMenuTrigger } from '@/components/ui/dropdown-menu'
import { Empty, EmptyDescription, EmptyHeader, EmptyMedia, EmptyTitle } from '@/components/ui/empty'
import { Field, FieldDescription, FieldLabel } from '@/components/ui/field'
import { Input } from '@/components/ui/input'
import { Skeleton } from '@/components/ui/skeleton'
import { Spinner } from '@/components/ui/spinner'
import { BucketHeader } from '@/components/bucket-header'
import { ObjectDetails, Share, download } from '@/components/object-details'
import { Page } from '@/components/page'
import { Switch } from '@/components/ui/switch'
import { Problem } from '@/components/problem'
import { Search } from '@/components/search'
import { ApiError, type ObjectEntry } from '@/lib/api'
import { useMay } from '@/lib/may'
import { MissingBucket } from '@/components/missing-bucket'
import { SortHead, sorted, useSort } from '@/components/sort'
import { notify, useConfirm } from '@/lib/feedback'
import { bytes, count, date, plural } from '@/lib/format'
import { zip } from '@/lib/zip'
import { bucketHref, folderName } from '@/lib/paths'
import { exclusions, useBucketConfig, versioning } from '@/lib/bucket'
import { useSession } from '@/lib/session'
import { enqueue, filesFromDrop, filesFromPicker } from '@/lib/uploads'
import { cn } from '@/lib/utils'

type Row = { kind: 'folder'; name: string; prefix: string } | { kind: 'object'; name: string; o: ObjectEntry }
// Zipping holds every object in memory, so it stops at what a browser tab takes comfortably.
const ZIP_MAX = 2 * 1024 ** 3
type Key = 'name' | 'size' | 'modified'
const rowId = (r: Row) => (r.kind === 'folder' ? r.prefix : r.o.key)

type Cursor = string | { key: string; id: string; decided?: string } | null

const localTime = (ms: number) => new Date(ms - new Date(ms).getTimezoneOffset() * 60_000).toISOString().slice(0, 19)

function useBrowser(bucket: string, prefix: string, withDeleted: boolean, at: string | null) {
  const { client } = useSession()
  return useInfiniteQuery({
    queryKey: ['list', bucket, prefix, withDeleted, at],
    queryFn: ({ pageParam }: { pageParam: Cursor }): Promise<{ folders: string[]; objects: ObjectEntry[]; next: Cursor }> =>
      at
        ? client.listAt(bucket, prefix, pageParam as { key: string; id: string; decided: string } | null, new Date(at))
        : withDeleted
          ? client.listWithDeleted(bucket, prefix, pageParam as { key: string; id: string } | null)
          : client.list(bucket, prefix, pageParam as string | null),
    initialPageParam: null as Cursor,
    getNextPageParam: (last): Cursor => last.next,
  })
}

function NewFolder({ open, onOpenChange, onCreate }: { open: boolean; onOpenChange: (o: boolean) => void; onCreate: (name: string) => void }) {
  const [name, setName] = useState('')
  const clean = name.replace(/^\/+|\/+$/g, '')
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent>
        <form
          className="flex flex-col gap-6"
          onSubmit={(e) => {
            e.preventDefault()
            onCreate(clean)
            setName('')
          }}
        >
          <DialogHeader>
            <DialogTitle>New folder</DialogTitle>
            <DialogDescription>S3 has no empty folders: this one opens now, and stays once you upload into it.</DialogDescription>
          </DialogHeader>
          <Field>
            <FieldLabel htmlFor="folder-name">Name</FieldLabel>
            <Input id="folder-name" autoFocus required spellCheck={false} value={name} onChange={(e) => setName(e.target.value)} />
            <FieldDescription>Slashes make nested folders, as in 2026/12. A folder can’t be named . or ..</FieldDescription>
          </Field>
          <DialogFooter>
            <Button type="submit" disabled={!clean || clean.split('/').some((s) => s === '.' || s === '..')}>
              Open folder
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  )
}

export default function Browse({ bucket, prefix }: { bucket: string; prefix: string }) {
  const { client } = useSession()
  const qc = useQueryClient()
  const confirm = useConfirm()
  const [, navigate] = useLocation()
  const v = useBucketConfig(bucket, 'versioning')
  const versioned = versioning(v.data) !== 'Off'
  const left = exclusions(v.data)
  // Whether a write or delete surely leaves what it replaces as an earlier version.
  const keeps = versioning(v.data) === 'Enabled' && !left.prefixes.length && !left.folders
  const [withDeleted, setWithDeleted] = useState(false)
  const [at, setAt] = useState<string | null>(null)
  const rewound = versioned && at ? at : null
  const list = useBrowser(bucket, prefix, withDeleted && versioned, rewound)
  const [sizes, setSizes] = useState<Map<string, { bytes: number; objects: number } | null>>(new Map())
  const [sharing, setSharing] = useState<ObjectEntry | null>(null)
  const [filter, setFilter] = useState('')
  const [sort, toggleSort] = useSort<Key>('name')
  // Select all covers the whole folder, so it waits for every page of it: the folder it waits for.
  const [awaited, setAwaited] = useState<string | null>(null)
  const wantAll = awaited === prefix
  const [selected, setSelected] = useState<Set<string>>(new Set())
  const [open, setOpen] = useState<ObjectEntry | null>(null)
  const [folderDialog, setFolderDialog] = useState(false)
  const [dropping, setDropping] = useState(false)
  const [busy, setBusy] = useState(false)
  const filePicker = useRef<HTMLInputElement>(null)
  const folderPicker = useRef<HTMLInputElement>(null)
  const tableRef = useRef<HTMLTableElement>(null)

  useEffect(() => {
    setSelected(new Set())
    setAwaited(null)
    setFilter('')
    setOpen(null)
    setSizes(new Map())
  }, [bucket, prefix])
  useEffect(() => setAwaited(null), [withDeleted, at])

  const measure = async (prefixes: string[]) => {
    setSizes((m) => new Map([...m, ...prefixes.map((p) => [p, null] as const)]))
    for (const p of prefixes) {
      try {
        const size = await client.sizeUnder(bucket, p)
        setSizes((m) => new Map(m).set(p, size))
      } catch (e) {
        setSizes((m) => {
          const next = new Map(m)
          next.delete(p)
          return next
        })
        notify.error(e)
        return
      }
    }
  }

  const undelete = async (o: ObjectEntry) => {
    try {
      await client.deleteObject(bucket, o.key, o.deleted)
      notify.ok(`Restored ${o.key.slice(prefix.length)}.`)
    } catch (e) {
      notify.error(e)
    }
    refresh()
  }

  const rows = useMemo<Row[]>(() => {
    const pages = list.data?.pages ?? []
    const needle = filter.trim().toLowerCase()
    const all: Row[] = [
      ...pages.flatMap((p) => p.folders.map((f) => ({ kind: 'folder' as const, name: folderName(f), prefix: f }))),
      ...pages.flatMap((p) => p.objects.filter((o) => o.key !== prefix).map((o) => ({ kind: 'object' as const, name: o.key.slice(prefix.length), o }))),
    ]
    const found = needle ? all.filter((r) => r.name.toLowerCase().includes(needle)) : all
    // Folders stay first: they have no size or date of their own.
    const [folders, objects] = [found.filter((r) => r.kind === 'folder'), found.filter((r) => r.kind === 'object')]
    // By name, in the order the server lists keys.
    if (sort.key === 'name') return sort.desc ? [...folders.toReversed(), ...objects.toReversed()] : [...folders, ...objects]
    return [...folders, ...sorted(objects, sort, (r) => (sort.key === 'size' ? r.o.size : Date.parse(r.o.modified)))]
  }, [list.data, prefix, filter, sort])

  // Filtering, sorting and selecting all answer for the whole folder, not only what has loaded.
  // So does an empty list: a page of versions may hold none to show, with some on later pages.
  const needAll = !rows.length || !!filter.trim() || wantAll || sort.key !== 'name' || sort.desc
  const loadingAll = needAll && !!list.hasNextPage && !list.isFetchNextPageError
  useEffect(() => {
    if (!wantAll || list.isPending || list.hasNextPage) return
    setSelected(new Set(rows.map(rowId)))
    setAwaited(null)
  }, [wantAll, list.isPending, list.hasNextPage, rows])

  const virtual = useWindowVirtualizer({ count: rows.length, estimateSize: () => 41, overscan: 12, scrollMargin: tableRef.current?.offsetTop ?? 0 })
  const items = virtual.getVirtualItems()
  const last = items.at(-1)
  const nearEnd = !!last && last.index >= rows.length - 30
  useEffect(() => {
    // Not during a refresh, which asking for a page would cut off, leaving the old rows.
    if ((loadingAll || nearEnd) && list.hasNextPage && !list.isFetchNextPageError && !list.isFetching) list.fetchNextPage()
  }, [loadingAll, nearEnd, list])

  const refresh = () => {
    qc.invalidateQueries({ queryKey: ['list', bucket] })
    qc.invalidateQueries({ queryKey: ['usage'] })
  }

  const may = useMay(bucket, prefix)
  const canPut = may('s3:PutObject')
  const canDelete = may('s3:DeleteObject')
  const canUndelete = may('s3:DeleteObjectVersion')

  const upload = (jobs: { file: File; key: string }[]) => {
    if (!jobs.length) return
    enqueue(
      client,
      bucket,
      jobs.map((j) => ({ ...j, key: prefix + j.key })),
      (key, signal) => {
        const lost = versioned ? 'Versioning is suspended or leaves out some keys here, so its contents may be lost.' : 'Its contents are lost.'
        return confirm({ title: `Replace ${key}?`, detail: `An object with this key exists. ${keeps ? 'It stays as an earlier version.' : lost}`, action: 'Replace', signal })
      },
      refresh,
    )
  }

  const remove = async (targets: Row[]) => {
    const folders = targets.filter((r) => r.kind === 'folder')
    const objects = targets.filter((r) => r.kind === 'object')
    const what = targets.length === 1 ? targets[0]!.name : [objects.length && plural(objects.length, 'object'), folders.length && plural(folders.length, 'folder')].filter(Boolean).join(' and ')
    const ok = await confirm({
      title: `Delete ${what}?`,
      detail: `${folders.length ? 'Everything under a folder goes with it. ' : ''}${keeps ? 'Earlier versions stay, and a delete marker hides each object.' : versioned ? 'Versioning is suspended or leaves out some keys here, so this may not be undone.' : 'This cannot be undone.'}`,
      action: 'Delete',
    })
    if (!ok) return
    setBusy(true)
    try {
      const keys = objects.map((r) => (r.kind === 'object' ? r.o.key : ''))
      for (const f of folders) for await (const batch of client.keysUnder(bucket, f.kind === 'folder' ? f.prefix : '')) keys.push(...batch)
      const failed = await client.deleteObjects(bucket, keys)
      if (failed.length) notify.error(new ApiError(0, failed[0]!.code, `${plural(failed.length, 'object')} could not be deleted, as ${failed[0]!.key}: ${failed[0]!.message}`))
      else notify.ok(`Deleted ${keys.length === 1 ? keys[0] : plural(keys.length, 'object')}.`)
      setSelected(new Set())
      setOpen(null)
    } catch (e) {
      notify.error(e)
    } finally {
      setBusy(false)
      refresh()
    }
  }

  const chosen = rows.filter((r) => selected.has(rowId(r)))
  const [zipping, setZipping] = useState(false)
  const zipped = !rewound && (chosen.length > 1 || chosen.some((r) => r.kind === 'folder'))
  // Several objects or folders come as one ZIP, built here; a rewound listing downloads each version.
  const downloadChosen = async () => {
    const objects = chosen.flatMap((r) => (r.kind === 'object' ? [r.o] : []))
    if (!zipped) return Promise.all(objects.map((o) => download(client, bucket, [o.key], o.version)))
    setZipping(true)
    try {
      const folders = await Promise.all(chosen.flatMap((r) => (r.kind === 'folder' ? [client.objectsUnder(bucket, r.prefix)] : [])))
      const all = [...objects, ...folders.flat()]
      const total = all.reduce((t, o) => t + o.size, 0)
      if (total > ZIP_MAX || all.length > 65535) throw new Error(`${plural(all.length, 'object')} with ${bytes(total)} is too much to zip in the browser, which takes up to ${bytes(ZIP_MAX)}: download them with an S3 client.`)
      const files: Parameters<typeof zip>[0] = []
      for (let i = 0; i < all.length; i += 4)
        files.push(...(await Promise.all(all.slice(i, i + 4).map(async (o) => ({ name: o.key.slice(prefix.length), data: await client.readAll(bucket, o.key), modified: new Date(o.modified) })))))
      const a = document.createElement('a')
      a.href = URL.createObjectURL(zip(files))
      a.download = `${prefix.split('/').at(-2) || bucket}.zip`
      a.click()
      setTimeout(URL.revokeObjectURL, 60_000, a.href)
    } finally {
      setZipping(false)
    }
  }
  const allChosen = rows.length > 0 && chosen.length === rows.length && !list.hasNextPage
  // Actions cover what is shown: rows a filter hides stay selected, and are counted apart.
  const hidden = filter.trim() ? selected.size - chosen.length : 0
  const toggle = (r: Row) => {
    setAwaited(null)
    setSelected((s) => {
      const next = new Set(s)
      if (!next.delete(rowId(r))) next.add(rowId(r))
      return next
    })
  }
  const makeCurrent = async (o: ObjectEntry) => {
    try {
      await client.restore(bucket, o.key, o.version!)
      notify.ok(`${o.key.slice(prefix.length)} is now as it was then.`)
    } catch (e) {
      notify.error(e)
    }
    refresh()
  }
  const activate = (r: Row) =>
    r.kind === 'folder' ? navigate(bucketHref(bucket, r.prefix)) : r.o.version ? download(client, bucket, [r.o.key], r.o.version).catch(notify.error) : !r.o.deleted ? setOpen(r.o) : canUndelete ? undelete(r.o) : undefined
  const parent = prefix ? prefix.slice(0, prefix.slice(0, -1).lastIndexOf('/') + 1) : null

  const menu = (r: Row, Item: typeof DropdownMenuItem | typeof ContextMenuItem, Sep: typeof DropdownMenuSeparator | typeof ContextMenuSeparator, Group: typeof DropdownMenuGroup | typeof ContextMenuGroup) => (
    <>
      <Group>
        {r.kind === 'object' && r.o.version ? (
          <>
            <Item onClick={() => activate(r)}>
              <DownloadIcon />
              Download this version
            </Item>
            <Item disabled={!canPut} onClick={() => makeCurrent(r.o)}>
              <RotateCcwIcon />
              Make this version current
            </Item>
          </>
        ) : r.kind === 'object' && r.o.deleted ? (
          <Item disabled={!canUndelete} onClick={() => undelete(r.o)}>
            <RotateCcwIcon />
            Restore
          </Item>
        ) : (
          <Item onClick={() => activate(r)}>{r.kind === 'folder' ? <FolderIcon /> : <FileIcon />}Open</Item>
        )}
        {r.kind === 'object' && !r.o.deleted && !r.o.version && (
          <>
            <Item onClick={() => download(client, bucket, [r.o.key]).catch(notify.error)}>
              <DownloadIcon />
              Download
            </Item>
            <Item onClick={() => setSharing(r.o)}>
              <LinkIcon />
              Share
            </Item>
          </>
        )}
        {r.kind === 'folder' && (
          <Item onClick={() => measure([r.prefix])}>
            <CalculatorIcon />
            Calculate size
          </Item>
        )}
        <Item onClick={() => navigator.clipboard.writeText(rowId(r)).then(() => notify.ok('Key copied.'))}>
          <CopyIcon />
          Copy key
        </Item>
      </Group>
      {!rewound && canDelete && (
        <>
          <Sep />
          <Group>
            <Item variant="destructive" onClick={() => remove([r])}>
              <Trash2Icon />
              Delete
            </Item>
          </Group>
        </>
      )}
    </>
  )

  const loading = list.isPending
  const empty = !loading && !loadingAll && !list.error && rows.length === 0 && !filter

  if (v.error instanceof ApiError && v.error.code === 'NoSuchBucket') return <MissingBucket bucket={bucket} error={v.error} />

  return (
    <Page wide>
      <BucketHeader bucket={bucket} current="objects" />
      <section
        aria-label={`Objects in ${bucket}`}
        className="relative flex flex-col gap-4"
        onDragOver={(e) => {
          if (rewound || !canPut || ![...e.dataTransfer.types].includes('Files')) return
          e.preventDefault()
          setDropping(true)
        }}
        onDragLeave={(e) => !e.currentTarget.contains(e.relatedTarget as Node) && setDropping(false)}
        onDrop={(e) => {
          e.preventDefault()
          setDropping(false)
          if (!rewound && canPut) filesFromDrop(e.dataTransfer.items).then(upload, notify.error)
        }}
      >
        <header className="flex flex-wrap items-center gap-2">
          <h2 className="mr-auto min-w-0 truncate text-lg font-semibold">{prefix ? folderName(prefix) : 'All objects'}</h2>
          {selected.size > 0 ? (
            <>
              <span className="text-sm text-muted-foreground">
                {plural(chosen.length, 'item')} selected
                {hidden > 0 && `, ${count(hidden)} more hidden by the filter`}
              </span>
              <Button variant="outline" disabled={zipping || (!zipped && !chosen.some((r) => r.kind === 'object'))} onClick={() => downloadChosen().catch(notify.error)}>
                {zipping ? <Spinner data-icon="inline-start" /> : <DownloadIcon data-icon="inline-start" />}
                {zipping ? 'Zipping…' : zipped ? 'Download as ZIP' : 'Download'}
              </Button>
              {!rewound && canDelete && (
                <Button variant="destructive" disabled={busy || !chosen.length} onClick={() => remove(chosen)}>
                  {busy ? <Spinner data-icon="inline-start" /> : <Trash2Icon data-icon="inline-start" />}
                  Delete
                </Button>
              )}
              <Button variant="ghost" size="icon" aria-label="Clear selection" onClick={() => (setAwaited(null), setSelected(new Set()))}>
                <XIcon />
              </Button>
            </>
          ) : rewound ? (
            <>
              <label className="flex items-center gap-2 text-sm text-muted-foreground">
                As it was on
                <Input type="datetime-local" step={1} className="w-auto" value={rewound} max={localTime(Date.now())} onChange={(e) => e.target.value && setAt(e.target.value)} />
              </label>
              <Button variant="ghost" size="icon" aria-label="Refresh" onClick={refresh}>
                <RotateCwIcon className={cn(list.isFetching && 'animate-spin')} />
              </Button>
              <Button variant="outline" onClick={() => setAt(null)}>
                <XIcon data-icon="inline-start" />
                Back to now
              </Button>
            </>
          ) : (
            <>
              {versioned && (
                <Button variant="ghost" size="icon" aria-label="Rewind" title="See the bucket as it was at an earlier time" onClick={() => setAt(localTime(Date.now() - 3_600_000))}>
                  <HistoryIcon />
                </Button>
              )}
              {versioned && (
                <label className="mr-2 flex items-center gap-2 text-sm text-muted-foreground">
                  <Switch checked={withDeleted} onCheckedChange={setWithDeleted} />
                  Show deleted
                </label>
              )}
              {rows.some((r) => r.kind === 'folder') && (
                <Button variant="ghost" size="icon" aria-label="Calculate folder sizes" title="Calculate folder sizes" onClick={() => measure(rows.flatMap((r) => (r.kind === 'folder' ? [r.prefix] : [])))}>
                  <CalculatorIcon />
                </Button>
              )}
              <Button variant="ghost" size="icon" aria-label="Refresh" onClick={refresh}>
                <RotateCwIcon className={cn(list.isFetching && 'animate-spin')} />
              </Button>
              {canPut && (
                <>
                  <Button variant="outline" onClick={() => setFolderDialog(true)}>
                    <FolderPlusIcon data-icon="inline-start" />
                    New folder
                  </Button>
                  <Button variant="outline" onClick={() => folderPicker.current?.click()}>
                    <FolderUpIcon data-icon="inline-start" />
                    Upload folder
                  </Button>
                  <Button onClick={() => filePicker.current?.click()}>
                    <UploadIcon data-icon="inline-start" />
                    Upload files
                  </Button>
                </>
              )}
            </>
          )}
          <input ref={filePicker} type="file" multiple hidden onChange={(e) => (upload(filesFromPicker(e.target.files!)), (e.target.value = ''))} />
          <input ref={folderPicker} type="file" multiple hidden {...{ webkitdirectory: '' }} onChange={(e) => (upload(filesFromPicker(e.target.files!)), (e.target.value = ''))} />
        </header>

        <NewFolder
          open={folderDialog}
          onOpenChange={setFolderDialog}
          onCreate={(name) => {
            setFolderDialog(false)
            navigate(bucketHref(bucket, `${prefix}${name}/`))
          }}
        />

        {list.error ? (
          <Problem error={list.error} retry={() => list.refetch()} />
        ) : empty ? (
          <Empty className="border border-dashed">
            <EmptyHeader>
              <EmptyMedia variant="icon">
                <InboxIcon />
              </EmptyMedia>
              <EmptyTitle>{rewound ? 'Nothing was here then' : prefix ? 'Nothing in this folder yet' : 'This bucket is empty'}</EmptyTitle>
              <EmptyDescription>{rewound ? 'Choose a later time, or go back to now.' : canPut ? 'Drop files or folders here, or choose Upload files.' : 'These keys may not upload here.'}</EmptyDescription>
            </EmptyHeader>
          </Empty>
        ) : (
          <>
            <Search value={filter} onChange={setFilter} label="Filter this folder" />
            <div className="rounded-lg border bg-card">
              <table ref={tableRef} className="w-full table-fixed text-sm">
                <thead className="border-b text-left text-muted-foreground">
                  <tr className="h-10">
                    <th className="w-10 px-3">
                      <Checkbox
                        aria-label="Select all"
                        checked={allChosen}
                        indeterminate={wantAll || (!allChosen && chosen.length > 0)}
                        onCheckedChange={() => {
                          if (allChosen || wantAll) {
                            setAwaited(null)
                            setSelected(new Set())
                          } else setAwaited(prefix)
                        }}
                      />
                    </th>
                    <SortHead k="name" sort={sort} toggle={toggleSort} className="px-2 font-medium text-muted-foreground">
                      Name
                    </SortHead>
                    <SortHead k="size" sort={sort} toggle={toggleSort} className="hidden w-28 px-2 text-right font-medium text-muted-foreground sm:table-cell">
                      Size
                    </SortHead>
                    <SortHead k="modified" sort={sort} toggle={toggleSort} className="hidden w-48 px-2 font-medium text-muted-foreground md:table-cell">
                      Modified
                    </SortHead>
                    <th className="w-12 px-2">
                      <span className="sr-only">Actions</span>
                    </th>
                  </tr>
                </thead>
                <tbody>
                  {parent != null && (
                    <tr className="h-10 border-b">
                      <td />
                      <td colSpan={4} className="px-2">
                        <Link href={bucketHref(bucket, parent)} className="inline-flex items-center gap-2 text-muted-foreground hover:text-foreground">
                          <ArrowUpIcon className="size-4" />
                          Up to {parent ? folderName(parent) : bucket}
                        </Link>
                      </td>
                    </tr>
                  )}
                  {loading &&
                    Array.from({ length: 6 }, (_, i) => (
                      <tr key={i} className="h-10 border-b">
                        <td colSpan={5} className="px-3">
                          <Skeleton className="h-4 w-1/2" />
                        </td>
                      </tr>
                    ))}
                  {items[0] && <tr style={{ height: items[0].start - virtual.options.scrollMargin }} />}
                  {items.map((v) => {
                    const r = rows[v.index]!
                    const id = rowId(r)
                    const isSel = selected.has(id)
                    return (
                      <ContextMenu key={id}>
                        <ContextMenuTrigger
                          render={
                            <tr
                              data-index={v.index}
                              ref={virtual.measureElement}
                              aria-selected={isSel}
                              className={cn('h-10 border-b last:border-0 hover:bg-muted/60', isSel && 'bg-accent')}
                              onDoubleClick={() => activate(r)}
                            />
                          }
                        >
                          <td className="px-3">
                            <Checkbox aria-label={`Select ${r.name}`} checked={isSel} onCheckedChange={() => toggle(r)} />
                          </td>
                          <td className="truncate px-2 max-md:py-1">
                            <button type="button" disabled={r.kind === 'object' && !!r.o.deleted && !canUndelete} onClick={() => activate(r)} className="inline-flex max-w-full items-center gap-2 truncate text-left enabled:hover:underline">
                              {r.kind === 'folder' ? (
                                <FolderIcon className="size-4 shrink-0 fill-data/15 text-data" />
                              ) : r.o.deleted ? (
                                <FileXIcon className="size-4 shrink-0 text-warn" />
                              ) : (
                                <FileIcon className="size-4 shrink-0 text-muted-foreground" />
                              )}
                              <span className={cn('truncate', r.kind === 'object' && r.o.deleted && 'text-muted-foreground line-through')}>{r.name}</span>
                            </button>
                            {/* Where the size and date columns are hidden. */}
                            {r.kind === 'object' && !r.o.deleted && (
                              <span className="block truncate pl-6 text-xs text-muted-foreground md:hidden">
                                <span className="sm:hidden">{bytes(r.o.size)}, </span>
                                {date(r.o.modified)}
                              </span>
                            )}
                          </td>
                          <td className="hidden px-2 text-right text-muted-foreground sm:table-cell">
                            {r.kind === 'object' ? (r.o.deleted ? 'deleted' : bytes(r.o.size)) : sizes.has(r.prefix) ? (sizes.get(r.prefix) ? <span title={plural(sizes.get(r.prefix)!.objects, 'object')}>{bytes(sizes.get(r.prefix)!.bytes)}</span> : <Spinner className="ml-auto" />) : ''}
                          </td>
                          <td className="hidden px-2 text-muted-foreground md:table-cell">{r.kind === 'object' ? date(r.o.modified) : ''}</td>
                          <td className="px-2">
                            <DropdownMenu>
                              <DropdownMenuTrigger render={<Button variant="ghost" size="icon-sm" aria-label={`Actions for ${r.name}`} />}>
                                <EllipsisIcon />
                              </DropdownMenuTrigger>
                              <DropdownMenuContent align="end">{menu(r, DropdownMenuItem, DropdownMenuSeparator, DropdownMenuGroup)}</DropdownMenuContent>
                            </DropdownMenu>
                          </td>
                        </ContextMenuTrigger>
                        <ContextMenuContent>{menu(r, ContextMenuItem, ContextMenuSeparator, ContextMenuGroup)}</ContextMenuContent>
                      </ContextMenu>
                    )
                  })}
                  {last && <tr style={{ height: virtual.getTotalSize() - (last.end - virtual.options.scrollMargin) }} />}
                  {!loading && !rows.length && (
                    <tr>
                      <td colSpan={5} className="py-8 text-center text-muted-foreground">
                        {loadingAll ? 'Searching…' : `Nothing here matches "${filter}".`}
                      </td>
                    </tr>
                  )}
                </tbody>
              </table>
            </div>
            <p className="text-sm text-muted-foreground">
              {plural(rows.length, 'item')}
              {loadingAll ? ' so far; loading the rest of the folder' : list.hasNextPage ? ' loaded; more load as you scroll' : ''}
              {list.isFetchingNextPage && <Spinner className="ml-2 inline" />}
            </p>
          </>
        )}

        {dropping && (
          <div className="pointer-events-none absolute inset-0 z-10 flex items-center justify-center rounded-xl border-2 border-dashed border-data bg-data/10">
            <p className="rounded-md bg-card px-4 py-2 font-medium shadow">Drop to upload to {prefix || bucket + '/'}</p>
          </div>
        )}
      </section>
      {open && <ObjectDetails bucket={bucket} o={open} onClose={() => setOpen(null)} onDelete={() => remove([{ kind: 'object', name: open.key.slice(prefix.length), o: open }])} />}
      {sharing && <Share bucket={bucket} o={sharing} onClose={() => setSharing(null)} />}
    </Page>
  )
}
