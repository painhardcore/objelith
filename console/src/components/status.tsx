import { Badge } from '@/components/ui/badge'
import { cn } from '@/lib/utils'
import type { Level } from '@/lib/cluster'

const TONE: Record<Level | 'lead' | 'drain' | 'off', string> = {
  ok: 'border-ok/40 text-ok',
  warn: 'border-warn/50 text-warn',
  fault: 'border-destructive/50 text-destructive',
  lead: 'border-parity/60 text-parity',
  drain: 'border-data/50 text-data',
  off: 'border-border text-muted-foreground',
}

export function Status({ level, children }: { level: keyof typeof TONE; children: React.ReactNode }) {
  return (
    <Badge variant="outline" className={cn('gap-1.5 bg-card', TONE[level])}>
      <span aria-hidden="true" className="size-1.5 rounded-full bg-current" />
      {children}
    </Badge>
  )
}
