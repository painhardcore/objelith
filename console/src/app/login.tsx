import { useState } from 'react'
import { ShieldAlertIcon } from 'lucide-react'
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert'
import { Button } from '@/components/ui/button'
import { Field, FieldGroup, FieldLabel } from '@/components/ui/field'
import { Input } from '@/components/ui/input'
import { Separator } from '@/components/ui/separator'
import { Spinner } from '@/components/ui/spinner'
import { expectSso } from '@/app/boot'
import { Mark } from '@/components/mark'
import { Client } from '@/lib/api'

export function Login({ message, insecure, sso, onSignIn }: { message: string | null; insecure: string | null; sso: boolean; onSignIn: (c: Client) => Promise<void> }) {
  const [busy, setBusy] = useState(false)
  const [showRegion, setShowRegion] = useState(false)
  return (
    <div className="flex min-h-svh items-center justify-center p-4">
      <main className="flex w-full max-w-sm flex-col gap-6">
        <div className="flex items-center gap-3">
          <Mark className="size-10 text-foreground" />
          <span className="font-heading text-3xl font-semibold tracking-tight">objelith</span>
        </div>
        <form
          className="flex flex-col gap-5 rounded-lg border bg-card p-6"
          onSubmit={async (e) => {
            e.preventDefault()
            const f = new FormData(e.currentTarget)
            const get = (k: string) => String(f.get(k) ?? '').trim()
            setBusy(true)
            await onSignIn(new Client({ accessKey: get('accessKey'), secretKey: String(f.get('secretKey') ?? ''), region: get('region') || 'us-east-1' }))
            setBusy(false)
          }}
        >
          <div className="flex flex-col gap-1">
            <h1 className="text-xl font-semibold">Sign in</h1>
            <p className="text-sm text-muted-foreground">Keys stay in this browser tab and are cleared when you close it or sign out.</p>
          </div>
          {insecure ? (
            <Alert variant="destructive">
              <ShieldAlertIcon />
              <AlertTitle>This page needs HTTPS or localhost</AlertTitle>
              <AlertDescription>{insecure}</AlertDescription>
            </Alert>
          ) : (
            message && (
              <Alert variant="destructive" role="alert">
                <AlertDescription>{message}</AlertDescription>
              </Alert>
            )
          )}
          <FieldGroup>
            <Field>
              <FieldLabel htmlFor="accessKey">Access key</FieldLabel>
              <Input id="accessKey" name="accessKey" required autoFocus autoComplete="username" spellCheck={false} />
            </Field>
            <Field>
              <FieldLabel htmlFor="secretKey">Secret key</FieldLabel>
              <Input id="secretKey" name="secretKey" type="password" required autoComplete="current-password" />
            </Field>
            {showRegion ? (
              <Field>
                <FieldLabel htmlFor="region">Region</FieldLabel>
                <Input id="region" name="region" defaultValue="us-east-1" required spellCheck={false} />
              </Field>
            ) : (
              <button type="button" className="self-start text-sm text-muted-foreground underline-offset-4 hover:underline" onClick={() => setShowRegion(true)}>
                Server signs for another region?
              </button>
            )}
          </FieldGroup>
          <Button type="submit" size="lg" disabled={busy || !!insecure}>
            {busy && <Spinner data-icon="inline-start" />}
            Sign in
          </Button>
          {sso && !insecure && (
            <>
              <div className="flex items-center gap-3 text-xs text-muted-foreground">
                <Separator className="flex-1" />
                or
                <Separator className="flex-1" />
              </div>
              <Button variant="outline" size="lg" render={<a href="/_console/oidc/login" onClick={expectSso} />} nativeButton={false}>
                Sign in with single sign-on
              </Button>
            </>
          )}
        </form>
      </main>
    </div>
  )
}
