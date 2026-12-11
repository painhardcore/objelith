import { createContext, use } from 'react'
import { ApiError, Client } from './api'

export type Session = { client: Client; root: boolean; signOut: () => void }

export const SessionContext = createContext<Session | null>(null)

export function useSession() {
  const s = use(SessionContext)
  if (!s) throw new Error('useSession outside a signed-in console')
  return s
}

export async function isRoot(client: Client) {
  try {
    await client.admin('GET', 'cluster')
    return true
  } catch (e) {
    if (e instanceof ApiError && e.code === 'AccessDenied') return false
    throw e
  }
}
