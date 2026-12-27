import { createContext, use, useCallback, useEffect, useState, type ReactNode } from 'react'
import { useMutation, useQueryClient, type QueryKey } from '@tanstack/react-query'
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from '@/components/ui/alert-dialog'
import { toast } from '@/components/ui/toast'
import { explain } from './errors'

export const notify = {
  ok: (title: string) => toast.add({ title, type: 'success' }),
  error: (e: unknown) => {
    const { title, detail } = explain(e)
    toast.add({ title, description: detail, type: 'error', timeout: 10000 })
  },
}

// An ask with a `signal` is about work in the background: it outlives navigation, and is withdrawn
// when that work is aborted.
type Ask = { title: string; detail?: string; action: string; danger?: boolean; signal?: AbortSignal }
type Confirm = (ask: Ask) => Promise<boolean>

const ConfirmContext = createContext<Confirm>(() => Promise.resolve(false))
export const useConfirm = () => use(ConfirmContext)

export function ConfirmProvider({ children }: { children: ReactNode }) {
  // Asks queue up: several callers may be waiting at once, such as parallel uploads.
  const [asks, setAsks] = useState<(Ask & { resolve: (ok: boolean) => void })[]>([])
  const ask = asks[0]
  const confirm = useCallback<Confirm>(
    (a) =>
      new Promise((resolve) => {
        const asked = { ...a, resolve }
        setAsks((q) => [...q, asked])
        a.signal?.addEventListener('abort', () => {
          resolve(false)
          setAsks((q) => q.filter((x) => x !== asked))
        })
      }),
    [],
  )
  const answer = (ok: boolean) => {
    ask?.resolve(ok)
    setAsks((q) => q.filter((x) => x !== ask))
  }
  // A question about the page being left is answered no.
  useEffect(() => {
    // Answering twice does nothing to a promise, so the updater may safely run twice.
    const leave = () => setAsks((q) => q.filter((a) => a.signal || (a.resolve(false), false)))
    addEventListener('hashchange', leave)
    return () => removeEventListener('hashchange', leave)
  }, [])
  return (
    <ConfirmContext value={confirm}>
      {children}
      <AlertDialog open={ask !== undefined} onOpenChange={(open) => !open && answer(false)}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>{ask?.title}</AlertDialogTitle>
            {ask?.detail && <AlertDialogDescription>{ask.detail}</AlertDialogDescription>}
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>Cancel</AlertDialogCancel>
            <AlertDialogAction variant={ask?.danger === false ? 'default' : 'destructive'} onClick={() => answer(true)}>
              {ask?.action}
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </ConfirmContext>
  )
}

export function useAction<A, R = unknown>(fn: (arg: A) => Promise<R>, { done, invalidate = [] }: { done?: (arg: A) => string; invalidate?: QueryKey[] } = {}) {
  const qc = useQueryClient()
  return useMutation({
    mutationFn: fn,
    onSuccess: (_, arg) => {
      if (done) notify.ok(done(arg))
      for (const key of invalidate) qc.invalidateQueries({ queryKey: key })
    },
    onError: notify.error,
  })
}
