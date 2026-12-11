import { useState } from 'react'
import { Button } from '@/components/ui/button'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '@/components/ui/dialog'
import { Field, FieldDescription, FieldLabel } from '@/components/ui/field'
import { Input } from '@/components/ui/input'
import { useAction } from '@/lib/feedback'
import { rateText } from '@/lib/format'
import { useSession } from '@/lib/session'

/** Sets or removes the request rate limit at the admin API's `path`, such as `buckets/b/rate`. */
export function RateDialog({ what, path, rate, invalidate, onClose }: { what: string; path: string; rate: number | null; invalidate: string; onClose: () => void }) {
  const { client } = useSession()
  const [amount, setAmount] = useState(rate != null ? String(rate) : '')
  const save = useAction((r: number | null) => client.admin('PUT', path, { rate: r }), {
    done: (r) => (r == null ? `Removed the rate limit of ${what}.` : `Limited ${what} to ${rateText(r)}.`),
    invalidate: [[invalidate]],
  })
  const n = Number(amount)
  return (
    <Dialog open onOpenChange={(o) => !o && onClose()}>
      <DialogContent>
        <form
          className="flex flex-col gap-6"
          onSubmit={(e) => {
            e.preventDefault()
            save.mutate(n, { onSuccess: onClose })
          }}
        >
          <DialogHeader>
            <DialogTitle>Rate limit of {what}</DialogTitle>
            <DialogDescription>Requests beyond the limit get 503 SlowDown, which S3 clients retry after a pause.</DialogDescription>
          </DialogHeader>
          <Field>
            <FieldLabel htmlFor="rate">Requests per second</FieldLabel>
            <Input id="rate" type="number" min="1" step="1" required autoFocus value={amount} onChange={(e) => setAmount(e.target.value)} />
            <FieldDescription>Each node counts the requests it serves, so a cluster of 3 nodes serves up to 3 times as many.</FieldDescription>
          </Field>
          <DialogFooter>
            {rate != null && (
              <Button type="button" variant="outline" disabled={save.isPending} onClick={() => save.mutate(null, { onSuccess: onClose })}>
                Remove limit
              </Button>
            )}
            <Button type="submit" disabled={!(Number.isInteger(n) && n >= 1) || save.isPending}>
              Set limit
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  )
}
