import { Client, saved, type Credentials } from '@/lib/api'
import { explain } from '@/lib/errors'
import { isRoot } from '@/lib/session'

export const INSECURE = window.isSecureContext
  ? null
  : `On plain HTTP from another host, browsers withhold the signing the console needs. Open it over HTTPS (set OBJELITH_TLS_ACME_DOMAINS, or OBJELITH_TLS_CERT and OBJELITH_TLS_KEY), or through a tunnel: ssh -L 9001:localhost:9001 ${location.hostname}, then http://localhost:9001/_console/.`

export type Signed = { client: Client; root: boolean }
export type Outcome = { signed: Signed | null; message: string | null }

const EXPECTED = 'objelith-sso-expected'

export const expectSso = () => sessionStorage.setItem(EXPECTED, '1')

function fromFragment(): { keys: Credentials | null; error: string | null } {
  const sso = new URLSearchParams(location.hash.slice(1))
  const error = sso.get('sso-error')
  const token = sso.get('sso')
  if (!token && !error) return { keys: saved(), error: null }
  history.replaceState(null, '', location.pathname)
  const expected = sessionStorage.getItem(EXPECTED)
  sessionStorage.removeItem(EXPECTED)
  if (!token) return { keys: null, error: `Single sign-on failed: ${error}` }
  // A link someone else made could sign the user in to that person's account.
  if (!expected) return { keys: saved(), error: 'Start single sign-on from this page.' }
  const keys = { ...JSON.parse(atob(token.replace(/-/g, '+').replace(/_/g, '/'))), region: 'us-east-1' }
  new Client(keys).remember()
  return { keys, error: null }
}

export async function signIn(client: Client): Promise<Outcome> {
  try {
    const root = await isRoot(client)
    client.remember()
    return { signed: { client, root }, message: null }
  } catch (e) {
    const { title, detail } = explain(e)
    return { signed: null, message: detail ? `${title} ${detail}` : title }
  }
}

const boot = fromFragment()
const resumed: Promise<Outcome> = !INSECURE && boot.keys ? signIn(new Client(boot.keys)) : Promise.resolve({ signed: null, message: boot.error })
const ssoEnabled: Promise<boolean> = fetch('/_console/oidc.json', { cache: 'no-store' })
  .then((r) => (r.ok ? r.json() : { enabled: false }))
  .then(
    (o: { enabled: boolean }) => o.enabled,
    (e) => {
      console.warn('Could not tell whether single sign-on is on:', e)
      return false
    },
  )
// The console renders once both are known: suspending its first render instead would hold the
// page back, as React reveals suspended content no sooner than 300 ms later.
export const ready = Promise.all([resumed, ssoEnabled])
