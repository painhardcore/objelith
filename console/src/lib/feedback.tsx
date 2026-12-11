import { createContext, use, useCallback, useRef, useState, type ReactNode } from 'react'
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

type Ask = { title: string; detail?: string; action: string; danger?: boolean }
type Confirm = (ask: Ask) => Promise<boolean>

const ConfirmContext = createContext<Confirm>(() => Promise.resolve(false))
export const useConfirm = () => use(ConfirmContext)

export function ConfirmProvider({ children }: { children: ReactNode }) {
  const [ask, setAsk] = useState<Ask | null>(null)
  const resolver = useRef<(ok: boolean) => void>(() => {})
  const confirm = useCallback<Confirm>((a) => {
    setAsk(a)
    return new Promise((resolve) => (resolver.current = resolve))
  }, [])
  const answer = (ok: boolean) => {
    resolver.current(ok)
    setAsk(null)
  }
  return (
    <ConfirmContext value={confirm}>
      {children}
      <AlertDialog open={ask != null} onOpenChange={(open) => !open && answer(false)}>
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
