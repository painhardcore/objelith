import { useState, type ComponentProps, type ReactNode } from 'react'
import { CodeIcon, PlusIcon, XIcon } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '@/components/ui/dialog'
import { Field, FieldError } from '@/components/ui/field'
import { Input } from '@/components/ui/input'
import { Skeleton } from '@/components/ui/skeleton'
import { Textarea } from '@/components/ui/textarea'
import { Problem } from '@/components/problem'
import { prettyXml, xml, type Tags } from '@/lib/api'
import { cn } from '@/lib/utils'

// A disabled fieldset disables every native control in it, though not a Switch or Checkbox, which
// need `disabled` of their own. `contents` keeps it out of the layout.
export function Lock({ locked, children }: { locked?: boolean; children: ReactNode }) {
  return (
    <fieldset disabled={locked} className="contents">
      {children}
    </fieldset>
  )
}

export function LockedNote({ removable }: { removable?: boolean }) {
  return <p className="text-sm text-muted-foreground">{removable ? 'Your keys can remove this, but not change it.' : 'Read only: your keys cannot change this.'}</p>
}

/** `open` holds controls that stay usable when the section is locked. */
export function Section({ title, description, status, open, actions, children, className, locked, removable }: { title: string; description?: ReactNode; status?: ReactNode; open?: ReactNode; removable?: boolean; actions?: ReactNode; children?: ReactNode; className?: string; locked?: boolean }) {
  return (
    <section className={cn('flex flex-col gap-4 rounded-lg border bg-card p-5', className)} aria-label={title}>
      <header className="flex flex-wrap items-start justify-between gap-3">
        <div className="flex min-w-0 flex-col gap-1">
          <h2 className="flex items-center gap-2 text-base font-semibold">
            {title}
            {status}
          </h2>
          {description && <p className="max-w-[72ch] text-sm text-muted-foreground">{description}</p>}
        </div>
        {(open || actions) && (
          <div className="flex flex-wrap items-center gap-2">
            {open}
            {actions && <Lock locked={locked}>{actions}</Lock>}
          </div>
        )}
      </header>
      {locked && <LockedNote removable={removable} />}
      {children && <Lock locked={locked}>{children}</Lock>}
    </section>
  )
}

export function Loading<T>({ query, children }: { query: { isPending: boolean; error: unknown; data?: T; refetch: () => unknown }; children: (data: T) => ReactNode }) {
  if (query.isPending) return <Skeleton className="h-16 w-full" />
  if (query.error) return <Problem error={query.error} retry={() => query.refetch()} />
  return <>{children(query.data as T)}</>
}

export function NativeSelect({ className, ...props }: ComponentProps<'select'>) {
  return (
    <select
      className={cn(
        'h-8 rounded-lg border border-input bg-transparent px-2 text-sm [&_option]:bg-popover [&_option]:text-popover-foreground outline-none focus-visible:border-ring focus-visible:ring-3 focus-visible:ring-ring/50 disabled:opacity-50 dark:bg-input/30',
        className,
      )}
      {...props}
    />
  )
}

export function TagEditor({ value, onSave, busy }: { value: Tags; onSave: (tags: Tags) => void; busy?: boolean }) {
  const [rows, setRows] = useState<Tags>(value)
  const [key, setKey] = useState('')
  const [val, setVal] = useState('')
  const dirty = JSON.stringify(rows) !== JSON.stringify(value)
  const add = () => {
    if (!key.trim()) return
    setRows((r) => [...r.filter((t) => t.key !== key.trim()), { key: key.trim(), value: val }])
    setKey('')
    setVal('')
  }
  return (
    <div className="flex flex-col gap-3">
      {rows.length > 0 && (
        <ul className="flex flex-wrap gap-2">
          {rows.map((t) => (
            <li key={t.key} className="inline-flex items-center gap-1 rounded-md border bg-background py-0.5 pr-0.5 pl-2 text-sm">
              <span className="font-medium">{t.key}</span>
              {t.value && <span className="text-muted-foreground">= {t.value}</span>}
              <Button variant="ghost" size="icon-xs" aria-label={`Remove tag ${t.key}`} onClick={() => setRows((r) => r.filter((x) => x.key !== t.key))}>
                <XIcon />
              </Button>
            </li>
          ))}
        </ul>
      )}
      <form
        className="flex flex-wrap gap-2"
        onSubmit={(e) => {
          e.preventDefault()
          add()
        }}
      >
        <Input aria-label="Tag key" placeholder="Key" value={key} onChange={(e) => setKey(e.target.value)} className="w-40" maxLength={128} />
        <Input aria-label="Tag value" placeholder="Value" value={val} onChange={(e) => setVal(e.target.value)} className="w-48" maxLength={256} />
        <Button type="submit" variant="outline" disabled={!key.trim()}>
          <PlusIcon data-icon="inline-start" />
          Add
        </Button>
        <Button type="button" disabled={!dirty || busy} onClick={() => onSave(rows)} className="ml-auto">
          Save tags
        </Button>
      </form>
    </div>
  )
}

function problem(kind: 'xml' | 'json', body: string) {
  if (!body.trim()) return null
  if (kind === 'json') {
    try {
      JSON.parse(body)
      return null
    } catch (e) {
      return (e as Error).message
    }
  }
  const err = xml(body).getElementsByTagName('parsererror')[0]
  return err ? (err.textContent ?? 'Not well-formed XML').split('\n')[0]! : null
}

export function RawEditor({
  title,
  description,
  kind,
  value,
  template,
  onSave,
  onClear,
  busy,
  locked,
}: {
  title: string
  description: string
  kind: 'xml' | 'json'
  value: string | null
  template: string
  onSave: (body: string) => Promise<unknown>
  onClear?: () => Promise<unknown>
  busy?: boolean
  /** Shows the document to keys that may not change it; with `onClear` they may still remove it. */
  locked?: boolean
}) {
  const [open, setOpen] = useState(false)
  const [body, setBody] = useState('')
  const error = problem(kind, body)
  const pretty = (s: string) => (kind === 'json' ? JSON.stringify(JSON.parse(s), null, 2) : prettyXml(s))
  return (
    <>
      <Button
        variant="outline"
        disabled={locked && !value}
        onClick={() => {
          setBody(value ? pretty(value) : template)
          setOpen(true)
        }}
      >
        <CodeIcon data-icon="inline-start" />
        {locked ? 'View' : 'Edit'} {kind.toUpperCase()}
      </Button>
      <Dialog open={open} onOpenChange={setOpen}>
        <DialogContent className="sm:max-w-3xl">
          <DialogHeader>
            <DialogTitle>{title}</DialogTitle>
            <DialogDescription>{description}</DialogDescription>
          </DialogHeader>
          <Field data-invalid={!!error}>
            <Textarea aria-label={title} spellCheck={false} readOnly={locked} value={body} onChange={(e) => setBody(e.target.value)} className="h-[50vh] font-mono text-xs" aria-invalid={!!error} />
            {error && <FieldError>{error}</FieldError>}
          </Field>
          {(!locked || onClear) && (
            <DialogFooter>
              {onClear && value && (
                <Button variant="outline" disabled={busy} onClick={() => onClear().then(() => setOpen(false), () => undefined)} className="mr-auto">
                  Remove configuration
                </Button>
              )}
              {!locked && (
                <Button disabled={!!error || !body.trim() || busy} onClick={() => onSave(body).then(() => setOpen(false), () => undefined)}>
                  Save
                </Button>
              )}
            </DialogFooter>
          )}
        </DialogContent>
      </Dialog>
    </>
  )
}

export function Facts({ items }: { items: [string, ReactNode][] }) {
  return (
    <dl className="grid grid-cols-[auto_1fr] gap-x-6 gap-y-2 text-sm">
      {items.map(([k, v]) => (
        <div key={k} className="contents">
          <dt className="text-muted-foreground">{k}</dt>
          <dd className="min-w-0 break-words">{v}</dd>
        </div>
      ))}
    </dl>
  )
}
