import { useState } from 'react'
import { Button } from '@/components/ui/button'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '@/components/ui/dialog'
import { Field, FieldLabel } from '@/components/ui/field'
import { Input } from '@/components/ui/input'
import { ToggleGroup, ToggleGroupItem } from '@/components/ui/toggle-group'
import type { Usage } from '@/lib/api'
import { useAction } from '@/lib/feedback'
import { bytes } from '@/lib/format'
import { useSession } from '@/lib/session'

const UNITS = [
  ['MiB', 2 ** 20],
  ['GiB', 2 ** 30],
  ['TiB', 2 ** 40],
] as const

export function QuotaDialog({ usage, onClose }: { usage: Usage; onClose: () => void }) {
  const { client } = useSession()
  const start = usage.quota == null ? UNITS[1] : (UNITS.findLast(([, size]) => usage.quota! % size === 0) ?? UNITS[0])
  const [unit, setUnit] = useState<string>(start[0])
  const [amount, setAmount] = useState(usage.quota != null ? String(usage.quota / start[1]) : '')
  const save = useAction((quota: number | null) => client.admin('PUT', `buckets/${encodeURIComponent(usage.bucket)}/quota`, { quota }), {
    done: (q) => (q == null ? `Quota of ${usage.bucket} cleared.` : `Quota of ${usage.bucket} set to ${bytes(q)}.`),
    invalidate: [['usage']],
  })
  const factor = UNITS.find(([n]) => n === unit)![1]
  const quota = Math.round(Number(amount) * factor)
  return (
    <Dialog open onOpenChange={(o) => !o && onClose()}>
      <DialogContent>
        <form
          className="flex flex-col gap-6"
          onSubmit={(e) => {
            e.preventDefault()
            save.mutate(quota, { onSuccess: onClose })
          }}
        >
          <DialogHeader>
            <DialogTitle>Quota of {usage.bucket}</DialogTitle>
            <DialogDescription>Writes that would take the bucket past its quota fail. It holds {bytes(usage.bytes)} now.</DialogDescription>
          </DialogHeader>
          <Field>
            <FieldLabel htmlFor="quota">Quota</FieldLabel>
            <div className="flex gap-2">
              <Input id="quota" type="number" min="0" step="any" required autoFocus value={amount} onChange={(e) => setAmount(e.target.value)} className="flex-1" />
              <ToggleGroup variant="outline" value={[unit]} onValueChange={(v) => v[0] && setUnit(v[0])} aria-label="Unit">
                {UNITS.map(([n]) => (
                  <ToggleGroupItem key={n} value={n}>
                    {n}
                  </ToggleGroupItem>
                ))}
              </ToggleGroup>
            </div>
          </Field>
          <DialogFooter>
            {usage.quota != null && (
              <Button type="button" variant="outline" disabled={save.isPending} onClick={() => save.mutate(null, { onSuccess: onClose })}>
                Clear quota
              </Button>
            )}
            <Button type="submit" disabled={!(Number(amount) > 0) || save.isPending}>
              Set quota
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  )
}
