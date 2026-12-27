import { useState, type ReactNode } from 'react'
import { useInfiniteQuery, useQuery, useQueryClient } from '@tanstack/react-query'
import { CopyIcon, DownloadIcon, HardDriveIcon, ExternalLinkIcon, LinkIcon, RotateCcwIcon, Trash2Icon } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Checkbox } from '@/components/ui/checkbox'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '@/components/ui/dialog'
import { Field, FieldDescription, FieldLabel } from '@/components/ui/field'
import { Input } from '@/components/ui/input'
import { Sheet, SheetContent, SheetDescription, SheetFooter, SheetHeader, SheetTitle } from '@/components/ui/sheet'
import { Skeleton } from '@/components/ui/skeleton'
import { Switch } from '@/components/ui/switch'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs'
import { Facts, Loading, Lock, LockedNote, NativeSelect, TagEditor } from '@/components/kit'
import { Problem } from '@/components/problem'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table'
import { Status } from '@/components/status'
import type { Client, ObjectEntry, Retention, VersionListing } from '@/lib/api'
import { lock, useBucketConfig, versioning } from '@/lib/bucket'
import { notify, useAction, useConfirm } from '@/lib/feedback'
import { bytes, count, date } from '@/lib/format'
import { useMay, type May } from '@/lib/may'
import { useSession } from '@/lib/session'

export async function download(client: Client, bucket: string, keys: string[], versionId?: string) {
  for (const key of keys) {
    const a = document.createElement('a')
    a.href = await client.downloadUrl(bucket, key, versionId)
    a.download = ''
    document.body.append(a)
    a.click()
    a.remove()
    if (keys.length > 1) await new Promise((r) => setTimeout(r, 250))
  }
}

const HIDDEN = new Set(['x-amz-request-id', 'content-length', 'accept-ranges', 'content-security-policy', 'x-content-type-options', 'connection', 'date', 'vary', 'server', 'keep-alive', 'last-modified'])
const TEXT = /^(text\/|application\/(json|xml|yaml|x-yaml|javascript|toml|x-sh|sql|csv|x-ndjson))|\+(json|xml)$/
const TEXT_EXT = /\.(txt|md|csv|tsv|json|ndjson|xml|ya?ml|toml|ini|conf|cfg|log|sh|py|rs|go|ts|tsx|js|jsx|css|html?|sql|env)$/i
const IMAGE_EXT = /\.(png|jpe?g|gif|webp|avif|svg|bmp)$/i
const PREVIEW_BYTES = 128 << 10

function Preview({ bucket, o, type }: { bucket: string; o: ObjectEntry; type: string }) {
  const { client } = useSession()
  // Many uploads carry no type, so an image is also known by its name and served as what it is.
  const ext = IMAGE_EXT.exec(o.key)?.[1]?.toLowerCase()
  const imageType = /^$|octet-stream$/.test(type) && ext ? `image/${ext === 'jpg' ? 'jpeg' : ext === 'svg' ? 'svg+xml' : ext}` : undefined
  const kind = type.startsWith('image/') || imageType ? 'image' : type.startsWith('video/') ? 'video' : type.startsWith('audio/') ? 'audio' : type === 'application/pdf' ? 'pdf' : TEXT.test(type) || TEXT_EXT.test(o.key) ? 'text' : null
  const url = useQuery({ queryKey: ['inline', bucket, o.key, o.etag, imageType], queryFn: () => client.shareUrl(bucket, o.key, 900, { type: imageType }), enabled: kind != null && kind !== 'text', staleTime: 600_000 })
  const body = useQuery({
    queryKey: ['peek', bucket, o.key, o.etag],
    queryFn: async () => new TextDecoder().decode(await client.read(bucket, o.key, PREVIEW_BYTES)),
    enabled: kind === 'text' && o.size > 0,
    staleTime: 600_000,
  })
  if (!kind) return <p className="text-sm text-muted-foreground">No preview for {type || 'this type'}. Download it to open it.</p>
  if (kind === 'text') {
    if (o.size === 0) return <p className="text-sm text-muted-foreground">Empty.</p>
    return (
      <Loading query={body}>
        {(text) => (
          <>
            <pre className="max-h-[50vh] overflow-auto rounded-md border bg-muted/50 p-3 font-mono text-xs whitespace-pre-wrap">{text}</pre>
            {o.size > PREVIEW_BYTES && <p className="text-xs text-muted-foreground">The first {bytes(PREVIEW_BYTES)} of {bytes(o.size)}.</p>}
          </>
        )}
      </Loading>
    )
  }
  if (!url.data) return <Skeleton className="h-48 w-full" />
  if (kind === 'image') return <img src={url.data} alt={o.key} className="max-h-[50vh] w-full rounded-md border bg-[repeating-conic-gradient(var(--color-muted)_0_25%,transparent_0_50%)] bg-[length:16px_16px] object-contain" />
  if (kind === 'video') return <video src={url.data} controls className="max-h-[50vh] w-full rounded-md border bg-black" />
  if (kind === 'audio') return <audio src={url.data} controls className="w-full" />
  return (
    <Button variant="outline" render={<a href={url.data} target="_blank" rel="noreferrer" />}>
      <ExternalLinkIcon data-icon="inline-start" />
      Open the PDF in a new tab
    </Button>
  )
}

const EXPIRY = [
  [3600, '1 hour'],
  [86400, '1 day'],
  [604800, '7 days, the longest a signature lasts'],
] as const

const SHARE_ADDRESS = 'share-address'

function Share({ bucket, o, versionId, onClose }: { bucket: string; o: ObjectEntry; versionId?: string; onClose: () => void }) {
  const { client } = useSession()
  const [seconds, setSeconds] = useState<number>(86400)
  // The console may be on another port or host than the one those given the link can reach.
  const [address, setAddress] = useState(() => localStorage.getItem(SHARE_ADDRESS) || location.origin)
  const origin = URL.canParse(address) && /^https?:$/.test(new URL(address).protocol) ? new URL(address).origin : null
  const link = useQuery({
    queryKey: ['share', bucket, o.key, versionId, seconds, origin],
    queryFn: async () => ({ url: await client.shareUrl(bucket, o.key, seconds, { versionId, origin: origin! }), until: new Date(Date.now() + seconds * 1000).toISOString() }),
    enabled: origin != null,
    staleTime: Infinity,
  })
  return (
    <Dialog open onOpenChange={(open) => !open && onClose()}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>Share {o.key.split('/').at(-1)}</DialogTitle>
          <DialogDescription>Anyone with the link can download it until it expires, without keys. The link is signed with your keys: changing them revokes it.</DialogDescription>
        </DialogHeader>
        <Field>
          <FieldLabel htmlFor="share-expiry">Expires after</FieldLabel>
          <NativeSelect id="share-expiry" value={seconds} onChange={(e) => setSeconds(Number(e.target.value))}>
            {EXPIRY.map(([s, l]) => (
              <option key={s} value={s}>
                {l}
              </option>
            ))}
          </NativeSelect>
          {link.data && <FieldDescription>Until {date(link.data.until)}.</FieldDescription>}
        </Field>
        <Field data-invalid={!origin || undefined}>
          <FieldLabel htmlFor="share-address">Server address</FieldLabel>
          <Input
            id="share-address"
            value={address}
            aria-invalid={!origin}
            spellCheck={false}
            onChange={(e) => {
              setAddress(e.target.value)
              localStorage.setItem(SHARE_ADDRESS, e.target.value)
            }}
            className="font-mono text-xs"
          />
          <FieldDescription>Where those you share with reach the S3 API, such as https://s3.example.com.</FieldDescription>
        </Field>
        <Field>
          <FieldLabel htmlFor="share-link">Link</FieldLabel>
          <Input id="share-link" readOnly value={link.data?.url ?? ''} onFocus={(e) => e.currentTarget.select()} className="font-mono text-xs" />
        </Field>
        <DialogFooter>
          <Button disabled={!link.data} onClick={() => navigator.clipboard.writeText(link.data!.url).then(() => notify.ok('Link copied.'))}>
            <CopyIcon data-icon="inline-start" />
            Copy link
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  )
}

function Versions({ bucket, o, locked, may }: { bucket: string; o: ObjectEntry; locked: boolean; may: May }) {
  const { client } = useSession()
  const qc = useQueryClient()
  const confirm = useConfirm()
  const q = useInfiniteQuery({
    queryKey: ['versions', bucket, o.key],
    queryFn: ({ pageParam }) => client.versionsOf(bucket, o.key, pageParam),
    initialPageParam: null as VersionListing['next'],
    getNextPageParam: (last) => last.next,
  })
  const refresh = () => {
    qc.invalidateQueries({ queryKey: ['versions', bucket, o.key] })
    qc.invalidateQueries({ queryKey: ['list', bucket] })
  }
  const restore = useAction((id: string) => client.restore(bucket, o.key, id), { done: () => 'Restored: it is the current version now.', invalidate: [['versions', bucket, o.key], ['list', bucket]] })
  const remove = async (id: string, marker: boolean) => {
    const ok = await confirm({ title: marker ? 'Remove this delete marker?' : 'Delete this version for good?', detail: marker ? 'The version before it becomes current again.' : 'It cannot be brought back.', action: marker ? 'Remove marker' : 'Delete version' })
    if (!ok) return
    try {
      await client.deleteObject(bucket, o.key, id, locked)
      notify.ok(marker ? 'Delete marker removed.' : 'Version deleted.')
    } catch (e) {
      notify.error(e)
    }
    refresh()
  }
  return (
    <Loading query={q}>
      {({ pages }) =>
        pages[0]!.versions.length === 0 ? (
          <p className="text-sm text-muted-foreground">No versions: the bucket keeps none.</p>
        ) : (
          <div className="flex flex-col gap-3">
            <ol className="flex flex-col divide-y rounded-md border">
              {pages.flatMap((p) => p.versions).map((v) => (
                <li key={v.id} className="flex flex-col gap-1 px-3 py-2 text-sm">
                  <div className="flex items-center gap-2">
                    <span className="min-w-0 font-mono text-xs break-all">
                      {v.id === 'null' ? 'unversioned' : v.id}
                    </span>
                    {v.latest && <Status level="ok">Current</Status>}
                    {v.marker && <Status level="warn">Deleted</Status>}
                    <span className="ml-auto text-muted-foreground">{v.marker ? '' : bytes(v.size)}</span>
                  </div>
                  <div className="flex items-center gap-1 text-muted-foreground">
                    <span className="mr-auto text-xs">{date(v.modified)}</span>
                    {!v.marker && (
                      <Button variant="ghost" size="icon-sm" aria-label="Download this version" onClick={() => download(client, bucket, [o.key], v.id).catch(notify.error)}>
                        <DownloadIcon />
                      </Button>
                    )}
                    {!v.marker && !v.latest && (
                      <Button variant="ghost" size="icon-sm" aria-label="Make this version current" disabled={restore.isPending || !may('s3:PutObject')} onClick={() => restore.mutate(v.id)}>
                        <RotateCcwIcon />
                      </Button>
                    )}
                    <Button variant="ghost" size="icon-sm" aria-label={v.marker ? 'Remove delete marker' : 'Delete this version'} disabled={!may('s3:DeleteObjectVersion')} onClick={() => remove(v.id, v.marker)}>
                      <Trash2Icon />
                    </Button>
                  </div>
                </li>
              ))}
            </ol>
            {q.hasNextPage && (
              <Button variant="outline" disabled={q.isFetchingNextPage} onClick={() => q.fetchNextPage()}>
                Show older versions
              </Button>
            )}
          </div>
        )
      }
    </Loading>
  )
}

function Tags({ bucket, o, may }: { bucket: string; o: ObjectEntry; may: May }) {
  const { client } = useSession()
  const q = useQuery({ queryKey: ['object-tags', bucket, o.key], queryFn: () => client.objectTags(bucket, o.key) })
  const save = useAction((t: { key: string; value: string }[]) => client.putObjectTags(bucket, o.key, t), { done: () => 'Tags saved.', invalidate: [['object-tags', bucket, o.key]] })
  return (
    <Lock locked={!may('s3:PutObjectTagging')}>
      <Loading query={q}>{(tags) => <TagEditor key={JSON.stringify(tags)} value={tags} onSave={(t) => save.mutate(t)} busy={save.isPending} />}</Loading>
    </Lock>
  )
}

const localInput = (iso: string) => {
  const d = new Date(iso)
  return new Date(d.getTime() - d.getTimezoneOffset() * 60000).toISOString().slice(0, 16)
}

function Retain({ bucket, o, may }: { bucket: string; o: ObjectEntry; may: May }) {
  const { client } = useSession()
  const r = useQuery({ queryKey: ['retention', bucket, o.key], queryFn: () => client.retention(bucket, o.key) })
  const hold = useQuery({ queryKey: ['legal-hold', bucket, o.key], queryFn: () => client.legalHold(bucket, o.key) })
  const [draft, setDraft] = useState<NonNullable<Retention> | null>(null)
  const [bypass, setBypass] = useState(false)
  const confirm = useConfirm()
  const [month] = useState(() => new Date(Date.now() + 30 * 86400000).toISOString())
  const saveHold = useAction((on: boolean) => client.putLegalHold(bucket, o.key, on), { done: (on) => (on ? 'Legal hold placed.' : 'Legal hold lifted.'), invalidate: [['legal-hold', bucket, o.key]] })
  const saveRet = useAction((x: NonNullable<Retention>) => client.putRetention(bucket, o.key, x, undefined, bypass), { done: () => 'Retention saved.', invalidate: [['retention', bucket, o.key]] })
  const cur = r.data
  const failed = r.error ?? hold.error
  const d = draft ?? cur ?? { mode: 'GOVERNANCE' as const, until: month }
  // What the server refuses while the lock lasts, governance without the bypass and compliance always.
  const weaker = !!cur && Date.parse(cur.until) > Date.now() && (d.mode !== cur.mode || Date.parse(d.until) < Date.parse(cur.until))
  const refused = weaker && (cur.mode === 'COMPLIANCE' || !bypass)
  return (
    <div className="flex flex-col gap-6">
      {failed && <Problem error={failed} retry={() => (r.refetch(), hold.refetch())} />}
      <Field orientation="horizontal">
        <Switch id="legal-hold" checked={!!hold.data} disabled={!hold.isSuccess || saveHold.isPending || !may('s3:PutObjectLegalHold')} onCheckedChange={(on) => saveHold.mutate(on)} />
        <FieldLabel htmlFor="legal-hold" className="flex flex-col items-start gap-0.5 font-normal">
          <span className="font-medium">Legal hold</span>
          <span className="text-muted-foreground">Keeps this version from deletion until lifted, whatever its retention says.</span>
        </FieldLabel>
      </Field>
      <Lock locked={!may('s3:PutObjectRetention')}>
        <form
          className="flex flex-col gap-3"
          onSubmit={(e) => {
            e.preventDefault()
            const save = () => saveRet.mutate(d, { onSuccess: () => setDraft(null) })
            if (d.mode !== 'COMPLIANCE') return save()
            void confirm({ title: 'Lock this version in compliance mode?', detail: `Nobody, root included, can delete it or shorten the lock until ${date(d.until)}.`, action: 'Lock' }).then((ok) => ok && save())
          }}
        >
          <p className="text-sm font-medium">
            Retention {cur ? <span className="font-normal text-muted-foreground">until {date(cur.until)}, {cur.mode.toLowerCase()} mode</span> : <span className="font-normal text-muted-foreground">{r.isSuccess ? 'none' : r.error ? 'unknown' : ''}</span>}
          </p>
          <div className="flex flex-wrap gap-3">
            <NativeSelect aria-label="Mode" value={d.mode} onChange={(e) => setDraft({ ...d, mode: e.target.value as 'GOVERNANCE' })}>
              <option value="GOVERNANCE">Governance</option>
              <option value="COMPLIANCE">Compliance</option>
            </NativeSelect>
            <Input aria-label="Retain until" type="datetime-local" value={localInput(d.until)} onChange={(e) => e.target.value && setDraft({ ...d, until: new Date(e.target.value).toISOString() })} className="w-auto" />
          </div>
          {cur?.mode === 'GOVERNANCE' && (
            <Field orientation="horizontal">
              <Checkbox id="bypass" disabled={!may('s3:PutObjectRetention')} checked={bypass} onCheckedChange={(v) => setBypass(!!v)} />
              <FieldLabel htmlFor="bypass" className="font-normal">
                Bypass governance, to shorten it or change the mode
              </FieldLabel>
            </Field>
          )}
          {refused && cur.mode === 'COMPLIANCE' && <FieldDescription>A compliance lock can only be made longer.</FieldDescription>}
          <Button type="submit" className="self-start" disabled={refused || !r.isSuccess || (!draft && !!cur) || saveRet.isPending || !may('s3:PutObjectRetention')}>
            Save retention
          </Button>
        </form>
      </Lock>
      {!may('s3:PutObjectRetention') && <LockedNote />}
    </div>
  )
}

type Shard = { shard: number; parity: boolean; disk: string; state: string; file_len: number | null; want: number }
type Inspection = { stored_in: string; version_id: string; blobs: { id: string; len: number; stored: number; compressed: boolean; shards: Shard[] }[]; record: unknown }

const WHERE: Record<string, string> = {
  segment: 'In a segment file, with the metadata, as small objects are: every disk holds a copy.',
  blobs: 'In erasure-coded blobs: each block is split into data and parity shards, one per disk.',
  'remote tier': 'On a remote tier, moved there by a lifecycle rule; only its record is here.',
}

// How the current version is stored, checked on request: the check reads the whole object from
// every disk.
function Storage({ bucket, o }: { bucket: string; o: ObjectEntry }) {
  const { client } = useSession()
  const [asked, setAsked] = useState(false)
  const path = `inspect/latest/${encodeURIComponent(bucket)}/${o.key.split('/').map(encodeURIComponent).join('/')}`
  const q = useQuery({ queryKey: ['inspect', bucket, o.key, o.etag], queryFn: () => client.admin<Inspection>('GET', path), enabled: asked, staleTime: 0 })
  const save = (r: Inspection) => {
    const a = document.createElement('a')
    a.href = URL.createObjectURL(new Blob([JSON.stringify(r, null, 2)], { type: 'application/json' }))
    a.download = `${o.key.split('/').at(-1)}.inspect.json`
    a.click()
    setTimeout(URL.revokeObjectURL, 60_000, a.href)
  }
  if (!asked)
    return (
      <div className="flex flex-col items-start gap-3 text-sm">
        <p className="text-muted-foreground">See where each shard of this object is and whether it is intact. The check reads the whole object from every disk, so it takes a while for a large one.</p>
        <Button variant="outline" onClick={() => setAsked(true)}>
          <HardDriveIcon data-icon="inline-start" />
          Check storage
        </Button>
      </div>
    )
  if (q.isPending) return <Skeleton className="h-40 w-full" />
  if (q.error) return <Problem error={q.error} retry={() => q.refetch()} />
  const r = q.data
  const bad = r.blobs.flatMap((b) => b.shards).filter((s) => s.state !== 'ok').length
  return (
    <div className="flex flex-col gap-4 text-sm">
      <p>{WHERE[r.stored_in] ?? r.stored_in}</p>
      {r.blobs.length > 0 && (
        <p>{bad ? <Status level="fault">{count(bad)} damaged or unreachable shards; healing rebuilds them from the others</Status> : <Status level="ok">Every shard is intact</Status>}</p>
      )}
      {r.blobs.map((b, i) => (
        <div key={b.id} className="flex flex-col gap-2">
          <p className="text-muted-foreground">
            {r.blobs.length > 1 ? `Part ${i + 1}: ` : ''}blob <span className="font-mono text-xs">{b.id}</span>, {bytes(b.len)}
            {b.compressed ? `, compressed to ${bytes(b.stored)}` : ''}
          </p>
          <div className="min-w-0 rounded-lg border">
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Shard</TableHead>
                  <TableHead>Disk</TableHead>
                  <TableHead>State</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {b.shards.toSorted((x, y) => x.shard - y.shard).map((s) => (
                  <TableRow key={s.disk}>
                    <TableCell>
                      {s.shard + 1} <span className="text-muted-foreground">{s.parity ? 'parity' : 'data'}</span>
                    </TableCell>
                    <TableCell className="max-w-48 truncate font-mono text-xs" title={s.disk}>
                      {s.disk}
                    </TableCell>
                    <TableCell>
                      {s.state === 'ok' ? (
                        <Status level="ok">Intact</Status>
                      ) : (
                        <Status level="fault">{s.state === 'wrong size' && s.file_len !== null ? `Wrong size: ${count(s.file_len)} of ${count(s.want)} bytes` : s.state[0]!.toUpperCase() + s.state.slice(1)}</Status>
                      )}
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </div>
        </div>
      ))}
      <details>
        <summary className="cursor-pointer text-muted-foreground">Stored record of version {r.version_id}</summary>
        <pre className="mt-2 max-h-80 overflow-auto rounded-md border bg-muted/40 p-3 font-mono text-xs">{JSON.stringify(r.record, null, 2)}</pre>
      </details>
      <div className="flex gap-2">
        <Button variant="outline" onClick={() => q.refetch()} disabled={q.isFetching}>
          Check again
        </Button>
        <Button variant="outline" onClick={() => save(r)}>
          <DownloadIcon data-icon="inline-start" />
          Download report
        </Button>
      </div>
    </div>
  )
}

export function ObjectDetails({ bucket, o, onClose, onDelete }: { bucket: string; o: ObjectEntry; onClose: () => void; onDelete: () => void }) {
  const { client, root } = useSession()
  const [sharing, setSharing] = useState(false)
  const head = useQuery({ queryKey: ['head', bucket, o.key, o.etag], queryFn: () => client.head(bucket, o.key) })
  const v = useBucketConfig(bucket, 'versioning')
  const l = useBucketConfig(bucket, 'object-lock')
  const locked = lock(l.data).enabled
  const versioned = versioning(v.data) !== 'Off'
  const may = useMay(bucket, o.key)
  const type = head.data?.find(([k]) => k === 'content-type')?.[1] ?? ''
  const meta = head.data?.filter(([k]) => !HIDDEN.has(k)) ?? []
  return (
    <Sheet open onOpenChange={(open) => !open && onClose()}>
      <SheetContent className="data-[side=right]:w-full data-[side=right]:sm:max-w-xl">
        <SheetHeader className="pr-12">
          <SheetTitle className="break-all">{o.key.split('/').at(-1)}</SheetTitle>
          <SheetDescription className="break-all">
            {bucket}/{o.key}
          </SheetDescription>
        </SheetHeader>
        <Tabs defaultValue="details" className="min-h-0 flex-1 px-4">
          <TabsList>
            <TabsTrigger value="details">Details</TabsTrigger>
            {versioned && (
              <TabsTrigger value="versions">Versions</TabsTrigger>
            )}
            <TabsTrigger value="tags">Tags</TabsTrigger>
            {locked && <TabsTrigger value="lock">Retention</TabsTrigger>}
            {root && <TabsTrigger value="storage">Storage</TabsTrigger>}
          </TabsList>
          <TabsContent value="details" className="flex flex-col gap-4 overflow-y-auto pb-4">
            {/* What to show depends on the type, which the head answers. */}
            {!head.isPending && <Preview bucket={bucket} o={o} type={type} />}
            <Facts
              items={[
                ['Size', `${bytes(o.size)} (${count(o.size)} bytes)`],
                ['Modified', date(o.modified)],
                ...meta.map(([k, val]): [string, ReactNode] => [k, <span key={k} className="font-mono text-xs break-all">{val}</span>]),
              ]}
            />
            {head.isPending && <Skeleton className="h-24 w-full" />}
            {head.error && <Problem error={head.error} retry={() => head.refetch()} />}
          </TabsContent>
          {versioned && (
            <TabsContent value="versions" className="overflow-y-auto pb-4">
              <Versions bucket={bucket} o={o} locked={locked} may={may} />
            </TabsContent>
          )}
          <TabsContent value="tags" className="pb-4">
            <Tags bucket={bucket} o={o} may={may} />
          </TabsContent>
          {locked && (
            <TabsContent value="lock" className="pb-4">
              <Retain bucket={bucket} o={o} may={may} />
            </TabsContent>
          )}
          {root && (
            <TabsContent value="storage" className="overflow-y-auto pb-4">
              <Storage bucket={bucket} o={o} />
            </TabsContent>
          )}
        </Tabs>
        <SheetFooter className="flex-row flex-wrap">
          <Button onClick={() => download(client, bucket, [o.key]).catch(notify.error)}>
            <DownloadIcon data-icon="inline-start" />
            Download
          </Button>
          <Button variant="outline" onClick={() => setSharing(true)}>
            <LinkIcon data-icon="inline-start" />
            Share
          </Button>
          <Button variant="outline" onClick={() => navigator.clipboard.writeText(o.key).then(() => notify.ok('Key copied.'))}>
            <CopyIcon data-icon="inline-start" />
            Copy key
          </Button>
          <Button variant="destructive" className="ml-auto" disabled={!may('s3:DeleteObject')} onClick={onDelete}>
            <Trash2Icon data-icon="inline-start" />
            Delete
          </Button>
        </SheetFooter>
        {sharing && <Share bucket={bucket} o={o} onClose={() => setSharing(false)} />}
      </SheetContent>
    </Sheet>
  )
}

export { Share }
