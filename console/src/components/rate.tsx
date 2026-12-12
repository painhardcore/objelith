import { useState } from 'react'
import { Button } from '@/components/ui/button'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '@/components/ui/dialog'
import { Field, FieldDescription, FieldLabel } from '@/components/ui/field'
import { Input } from '@/components/ui/input'
import type { Limits } from '@/lib/api'
import { useAction } from '@/lib/feedback'
import { rateText } from '@/lib/format'
import { useSession } from '@/lib/session'

const MIB = 1 << 20

/** Each limit the dialog edits, and what one unit typed in it is worth through the API. */
const FIELDS = [
  { name: 'rate', label: 'Requests', unit: 1 },
  { name: 'reads', label: 'Reads (GET, HEAD)', unit: 1 },
  { name: 'writes', label: 'Writes', unit: 1 },
  { name: 'lists', label: 'Listings', unit: 1 },
  { name: 'deletes', label: 'Deletes', unit: 1 },
  { name: 'read_bytes', label: 'MiB read', unit: MIB },
  { name: 'write_bytes', label: 'MiB written', unit: MIB },
] as const

type Name = (typeof FIELDS)[number]['name']
type Body = Record<Name, number | null>

/** Sets or removes the rate limits at the admin API's `path`, such as `buckets/b/rate`. */
export function RateDialog({ what, path, rate, limits, invalidate, onClose }: { what: string; path: string; rate: number | null; limits: Limits | null; invalidate: string; onClose: () => void }) {
  const { client } = useSession()
  const now: Body = { rate, reads: null, writes: null, lists: null, deletes: null, read_bytes: null, write_bytes: null, ...limits }
  const [text, setText] = useState(() => Object.fromEntries(FIELDS.map(({ name, unit }) => [name, now[name] == null ? '' : String(now[name] / unit)])) as Record<Name, string>)
  const save = useAction((b: Body) => client.admin('PUT', path, b), {
    done: ({ rate, ...l }) => (rateText(rate, l) === 'None' ? `Removed the rate limits of ${what}.` : `Limited ${what} to ${rateText(rate, l)}.`),
    invalidate: [[invalidate]],
  })
  const body = Object.fromEntries(FIELDS.map(({ name, unit }) => [name, text[name].trim() === '' ? null : Math.round(Number(text[name]) * unit)])) as Body
  const valid = FIELDS.every(({ name }) => body[name] == null || (Number.isFinite(body[name]) && body[name] >= 1))
  const none: Body = { rate: null, reads: null, writes: null, lists: null, deletes: null, read_bytes: null, write_bytes: null }
  const limited = Object.values(now).some((v) => v != null)
  return (
    <Dialog open onOpenChange={(o) => !o && onClose()}>
      <DialogContent>
        <form
          className="flex flex-col gap-6"
          onSubmit={(e) => {
            e.preventDefault()
            save.mutate(body, { onSuccess: onClose })
          }}
        >
          <DialogHeader>
            <DialogTitle>Rate limits of {what}</DialogTitle>
            <DialogDescription>Requests beyond a limit get 503 SlowDown with a Retry-After, which S3 clients wait out. Leave a limit empty for none.</DialogDescription>
          </DialogHeader>
          <div className="grid grid-cols-2 gap-3">
            {FIELDS.map(({ name, label, unit }) => (
              <Field key={name}>
                <FieldLabel htmlFor={`rate-${name}`}>{label} a second</FieldLabel>
                <Input id={`rate-${name}`} type="number" min={unit === 1 ? 1 : 0.01} step={unit === 1 ? 1 : 0.01} placeholder="None" value={text[name]} onChange={(e) => setText({ ...text, [name]: e.target.value })} />
              </Field>
            ))}
          </div>
          <FieldDescription>Each node counts what it serves, so a cluster of 3 nodes serves up to 3 times as much. A large transfer can exceed a byte limit; later requests then wait until it is paid off.</FieldDescription>
          <DialogFooter>
            {limited && (
              <Button type="button" variant="outline" disabled={save.isPending} onClick={() => save.mutate(none, { onSuccess: onClose })}>
                Remove limits
              </Button>
            )}
            <Button type="submit" disabled={!valid || save.isPending}>
              Set limits
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  )
}
