import { useState } from 'react'
import { useLocation } from 'wouter'
import { Button } from '@/components/ui/button'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '@/components/ui/dialog'
import { Field, FieldDescription, FieldError, FieldGroup, FieldLabel } from '@/components/ui/field'
import { Input } from '@/components/ui/input'
import { Switch } from '@/components/ui/switch'
import { versioningXml } from '@/lib/bucket'
import { useAction } from '@/lib/feedback'
import { bucketHref } from '@/lib/paths'
import { useSession } from '@/lib/session'

const NAME = /^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$/
// As the server has it: no empty or hyphen-edged label, and nothing that reads as an IP address.
const valid = (n: string) => NAME.test(n) && !/\.\.|\.-|-\.|^\d+\.\d+\.\d+\.\d+$/.test(n)

export function CreateBucket({ open, onOpenChange }: { open: boolean; onOpenChange: (open: boolean) => void }) {
  const { client } = useSession()
  const [, navigate] = useLocation()
  const [name, setName] = useState('')
  const [versioned, setVersioned] = useState(false)
  const [locked, setLocked] = useState(false)
  const create = useAction(
    async (n: string) => {
      await client.createBucket(n, locked)
      if (versioned && !locked) await client.putConfig(n, 'versioning', versioningXml(true))
    },
    { done: (n) => `Created bucket ${n}.`, invalidate: [['buckets'], ['usage']] },
  )
  const bad = name !== '' && !valid(name)
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent>
        <form
          className="flex flex-col gap-6"
          onSubmit={(e) => {
            e.preventDefault()
            create.mutate(name, {
              onSuccess: () => {
                onOpenChange(false)
                setName('')
                setVersioned(false)
                setLocked(false)
                navigate(bucketHref(name))
              },
            })
          }}
        >
          <DialogHeader>
            <DialogTitle>Create bucket</DialogTitle>
            <DialogDescription>Buckets hold objects. The name is part of every object's address, so it can't change later.</DialogDescription>
          </DialogHeader>
          <FieldGroup>
            <Field data-invalid={bad || undefined}>
              <FieldLabel htmlFor="bucket-name">Name</FieldLabel>
              <Input id="bucket-name" autoFocus required spellCheck={false} autoComplete="off" placeholder="logs-2026" value={name} aria-invalid={bad} onChange={(e) => setName(e.target.value.toLowerCase())} />
              {bad ? <FieldError>Use 3 to 63 lowercase letters, digits, dots and hyphens, starting and ending with a letter or digit. No dot next to another dot or a hyphen, and not an IP address.</FieldError> : <FieldDescription>3 to 63 lowercase letters, digits, dots and hyphens.</FieldDescription>}
            </Field>
            <Field orientation="horizontal">
              <Switch id="bucket-versioning" checked={versioned || locked} disabled={locked} onCheckedChange={setVersioned} />
              <FieldLabel htmlFor="bucket-versioning" className="flex flex-col items-start gap-0.5 font-normal">
                <span className="font-medium">Versioning</span>
                <span className="text-muted-foreground">Keep every version, so overwrites and deletes can be undone.</span>
              </FieldLabel>
            </Field>
            <Field orientation="horizontal">
              <Switch id="bucket-lock" checked={locked} onCheckedChange={setLocked} />
              <FieldLabel htmlFor="bucket-lock" className="flex flex-col items-start gap-0.5 font-normal">
                <span className="font-medium">Object lock</span>
                <span className="text-muted-foreground">Allow retention and legal holds, for data that must not change. It stays on for good.</span>
              </FieldLabel>
            </Field>
          </FieldGroup>
          <DialogFooter>
            <Button type="submit" disabled={!valid(name) || create.isPending}>
              Create bucket
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  )
}
