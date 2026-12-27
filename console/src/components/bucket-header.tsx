import { useEffect, useRef } from 'react'
import { Link } from 'wouter'
import { Status } from '@/components/status'
import { useBucketConfig, useUsage, versioning, lock } from '@/lib/bucket'
import { bytes, plural } from '@/lib/format'
import { bucketTabs, manageHref, type BucketTab } from '@/lib/paths'
import { useSession } from '@/lib/session'
import { cn } from '@/lib/utils'

export function BucketHeader({ bucket, current }: { bucket: string; current: BucketTab }) {
  const v = useBucketConfig(bucket, 'versioning')
  const l = useBucketConfig(bucket, 'object-lock')
  const u = useUsage(bucket)
  const { root } = useSession()
  const state = v.data !== undefined ? versioning(v.data) : null
  const locked = l.data !== undefined && lock(l.data).enabled
  const usage = u.data
  const tabs = useRef<HTMLElement>(null)
  // On a phone the tabs do not all fit, and the current one may be out of sight.
  useEffect(() => {
    tabs.current?.querySelector('[aria-current]')?.scrollIntoView({ block: 'nearest', inline: 'center' })
  }, [current])
  return (
    <header className="flex flex-col gap-3">
      <div className="flex flex-wrap items-center gap-x-3 gap-y-2">
        <h1 className="min-w-0 truncate text-2xl font-semibold tracking-tight">{bucket}</h1>
        {state === 'Enabled' && <Status level="ok">Versioned</Status>}
        {state === 'Suspended' && <Status level="warn">Versioning suspended</Status>}
        {locked && <Status level="lead">Object lock</Status>}
        {usage && (
          <span className="text-sm text-muted-foreground">
            {bytes(usage.bytes)} in {plural(usage.objects, state === 'Enabled' || state === 'Suspended' ? 'object version' : 'object')}
            {usage.quota != null && ` of a ${bytes(usage.quota)} quota`}
          </span>
        )}
      </div>
      <nav ref={tabs} aria-label={`Sections of ${bucket}`} className="flex gap-1 overflow-x-auto overflow-y-hidden border-b [scrollbar-width:none]">
        {bucketTabs(root).map(([id, label]) => (
          <Link
            key={id}
            href={manageHref(bucket, id)}
            aria-current={current === id ? 'page' : undefined}
            className={cn(
              '-mb-px border-b-2 px-3 py-2 text-sm font-medium whitespace-nowrap transition-colors',
              current === id ? 'border-foreground text-foreground' : 'border-transparent text-muted-foreground hover:text-foreground',
            )}
          >
            {label}
          </Link>
        ))}
      </nav>
    </header>
  )
}
