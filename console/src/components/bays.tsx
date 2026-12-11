import { useId } from 'react'
import type { Disk } from '@/lib/api'
import { bytes } from '@/lib/format'

const [W, H, GAP, GROUP_GAP, PAD] = [30, 84, 8, 26, 5]

export function Bays({ disks }: { disks: Disk[] }) {
  const hatch = useId()
  const groups = Map.groupBy(disks, (d) => d.node ?? 'this node')
  const shapes = []
  const labels = []
  let x = 0
  for (const [node, list] of groups) {
    const start = x
    for (const d of list) {
      const used = d.total_bytes && d.free_bytes != null ? 1 - d.free_bytes / d.total_bytes : null
      const well = H - 2 * PAD - 14
      const tip = `${d.disk}: ${d.online ? 'online' : 'offline'}${d.free_bytes != null ? `, ${bytes(d.free_bytes)} free` : ''}${d.total_bytes != null ? ` of ${bytes(d.total_bytes)}` : ''}`
      shapes.push(
        <g key={d.disk} className={d.online ? 'text-data' : 'text-destructive'}>
          <title>{tip}</title>
          <rect x={x} y={0} width={W} height={H} rx={4} className="fill-card stroke-current" strokeWidth={1.5} fill={d.online ? undefined : `url(#${hatch})`} />
          {d.online ? <circle cx={x + W / 2} cy={PAD + 4} r={3.5} className="fill-ok" /> : <path d={`M${x + 9} ${PAD}l12 12m0 -12l-12 12`} className="stroke-current" strokeWidth={2} />}
          {d.online && used != null && (
            <>
              <rect x={x + PAD} y={PAD + 14} width={W - 2 * PAD} height={well} rx={2} className="fill-muted" />
              <rect x={x + PAD} y={PAD + 14 + well * (1 - used)} width={W - 2 * PAD} height={well * used} rx={2} className={used > 0.95 ? 'fill-destructive' : used > 0.85 ? 'fill-warn' : 'fill-data/70'} />
            </>
          )}
        </g>,
      )
      x += W + GAP
    }
    if (groups.size > 1) {
      const label = node.replace(/^https?:\/\//, '')
      labels.push(
        <text key={node} x={start} y={H + 16} className="fill-muted-foreground text-[11px]">
          {label}
        </text>,
      )
      x = Math.max(x, start + label.length * 6.6 + GAP)
    }
    x += GROUP_GAP - GAP
  }
  const width = Math.max(x - GROUP_GAP + GAP, 1)
  const height = H + (groups.size > 1 ? 22 : 2)
  const online = disks.filter((d) => d.online).length
  return (
    <svg viewBox={`0 0 ${width} ${height}`} width={width} height={height} role="img" aria-label={`${disks.length} disks, ${online} online`} className="max-w-full">
      <defs>
        <pattern id={hatch} width={6} height={6} patternUnits="userSpaceOnUse" patternTransform="rotate(45)">
          <line x1={0} y1={0} x2={0} y2={6} className="stroke-destructive/40" strokeWidth={2} />
        </pattern>
      </defs>
      {shapes}
      {labels}
    </svg>
  )
}

export function ShardSplit({ data, parity }: { data: number; parity: number }) {
  return (
    <span role="img" aria-label={`${data} data and ${parity} parity shards per blob`} className="inline-flex items-center gap-0.5">
      {Array.from({ length: data + parity }, (_, i) => (
        <span key={i} className={`h-3.5 w-1.5 rounded-[1px] ${i < data ? 'bg-data' : 'bg-parity'}`} />
      ))}
    </span>
  )
}
