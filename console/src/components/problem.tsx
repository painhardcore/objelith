import { RotateCwIcon, TriangleAlertIcon } from 'lucide-react'
import { Alert, AlertAction, AlertDescription, AlertTitle } from '@/components/ui/alert'
import { Button } from '@/components/ui/button'
import { explain } from '@/lib/errors'

export function Problem({ error, retry }: { error: unknown; retry?: () => void }) {
  const { title, detail } = explain(error)
  return (
    <Alert variant="destructive">
      <TriangleAlertIcon />
      <AlertTitle>{title}</AlertTitle>
      {detail && <AlertDescription>{detail}</AlertDescription>}
      {retry && (
        <AlertAction>
          <Button variant="outline" size="sm" onClick={retry}>
            <RotateCwIcon data-icon="inline-start" />
            Try again
          </Button>
        </AlertAction>
      )}
    </Alert>
  )
}
