import { useEffect, useState } from 'react'
import { CheckIcon, ChevronDownIcon, ChevronUpIcon, CircleAlertIcon, XIcon } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Progress } from '@/components/ui/progress'
import { Spinner } from '@/components/ui/spinner'
import { bytes, plural } from '@/lib/format'
import { clearFinished, useUploads } from '@/lib/uploads'

export function UploadsPanel() {
  const uploads = useUploads()
  const [open, setOpen] = useState(true)
  const active = uploads.filter((u) => u.state === 'queued' || u.state === 'sending')
  const failed = uploads.filter((u) => u.state === 'failed').length
  const settled = uploads.length > 0 && !active.length && !failed
  useEffect(() => {
    if (!settled) return
    const t = setTimeout(clearFinished, 6000)
    return () => clearTimeout(t)
  }, [settled])
  if (!uploads.length) return null
  const total = uploads.reduce((t, u) => t + u.size, 0)
  const sent = uploads.reduce((t, u) => t + u.sent, 0)
  const title = active.length ? `Uploading ${plural(active.length, 'file')}` : failed ? `${plural(failed, 'upload')} failed` : `${plural(uploads.length, 'upload')} done`

  return (
    <section aria-label="Uploads" className="fixed right-4 bottom-4 z-40 flex w-[min(24rem,calc(100vw-2rem))] flex-col overflow-hidden rounded-lg border bg-popover text-popover-foreground shadow-lg">
      <header className="flex items-center gap-2 border-b px-3 py-2">
        <div className="flex min-w-0 flex-1 flex-col">
          <h2 className="truncate text-sm font-semibold">{title}</h2>
          {active.length > 0 && (
            <p className="text-xs text-muted-foreground">
              {bytes(sent)} of {bytes(total)}
            </p>
          )}
        </div>
        <Button variant="ghost" size="icon-sm" aria-label={open ? 'Collapse uploads' : 'Expand uploads'} aria-expanded={open} onClick={() => setOpen(!open)}>
          {open ? <ChevronDownIcon /> : <ChevronUpIcon />}
        </Button>
        {!active.length && (
          <Button variant="ghost" size="icon-sm" aria-label="Close uploads" onClick={clearFinished}>
            <XIcon />
          </Button>
        )}
      </header>
      {active.length > 0 && <Progress value={total ? (sent / total) * 100 : 0} className="rounded-none" aria-label="Upload progress" />}
      {open && (
        <ul className="max-h-72 overflow-y-auto text-sm">
          {uploads.map((u) => (
            <li key={u.id} className="flex items-center gap-2 border-b px-3 py-2 last:border-0">
              <span className="flex size-4 shrink-0 items-center justify-center">
                {u.state === 'done' ? (
                  <CheckIcon className="size-4 text-ok" />
                ) : u.state === 'failed' ? (
                  <CircleAlertIcon className="size-4 text-destructive" />
                ) : u.state === 'sending' ? (
                  <Spinner className="size-4" />
                ) : (
                  <span className="size-1.5 rounded-full bg-muted-foreground" />
                )}
              </span>
              <div className="flex min-w-0 flex-1 flex-col">
                <span className="truncate" title={u.key}>
                  {u.key.split('/').at(-1)}
                </span>
                <span className={u.state === 'failed' ? 'text-xs text-destructive' : 'text-xs text-muted-foreground'}>
                  {u.state === 'failed' ? u.error : u.state === 'kept' ? 'Kept the existing object' : u.state === 'sending' ? `${bytes(u.sent)} of ${bytes(u.size)}` : u.state === 'queued' ? 'Waiting' : bytes(u.size)}
                </span>
              </div>
            </li>
          ))}
        </ul>
      )}
    </section>
  )
}
