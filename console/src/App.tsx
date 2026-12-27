import { useState } from 'react'
import { useQueryClient } from '@tanstack/react-query'
import { Router } from 'wouter'
import { useHashLocation } from 'wouter/use-hash-location'
import { forget, type Client } from '@/lib/api'
import { cancelAll, clearFinished } from '@/lib/uploads'
import { SessionContext } from '@/lib/session'
import { INSECURE, signIn, type Outcome } from '@/app/boot'
import { Login } from '@/app/login'
import { Shell, preloadHome } from '@/app/shell'

export default function App({ first, sso }: { first: Outcome; sso: boolean }) {
  const qc = useQueryClient()
  const [signed, setSigned] = useState(first.signed)
  const [message, setMessage] = useState(first.message)

  const signOut = () => {
    cancelAll()
    clearFinished()
    forget()
    qc.clear()
    setSigned(null)
    setMessage(null)
    history.replaceState(null, '', location.pathname)
  }

  const start = async (client: Client) => {
    const [outcome] = await Promise.all([signIn(client), preloadHome()])
    setSigned(outcome.signed)
    setMessage(outcome.message)
  }

  if (!signed) return <Login message={message} insecure={INSECURE} sso={sso} onSignIn={start} />
  return (
    <SessionContext value={{ ...signed, signOut }}>
      <Router hook={useHashLocation}>
        <Shell />
      </Router>
    </SessionContext>
  )
}
