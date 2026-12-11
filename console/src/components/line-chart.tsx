import { useState } from 'react'

export const WINDOW = 60

const [W, H, L, R, T, B] = [560, 170, 64, 10, 10, 24]
const STROKES = ['stroke-chart-1', 'stroke-chart-2']
const FILLS = ['fill-chart-1', 'fill-chart-2']
const SWATCHES = ['bg-chart-1', 'bg-chart-2']

function niceMax(v: number) {
  if (!(v > 0)) return 1
  const p = 10 ** Math.floor(Math.log10(v))
  return [1, 2, 5, 10].map((m) => m * p).find((m) => m >= v)!
}

// heading: h2 where the chart sits straight under the page title, h3 inside a titled section.
export function LineChart({ title, fmt, names, series, every, heading: Heading = 'h3' }: { title: string; fmt: (v: number) => string; names: string[]; series: (number | null)[][]; every: number; heading?: 'h2' | 'h3' }) {
  const [hover, setHover] = useState<number | null>(null)
  const n = series[0]?.length ?? 0
  const top = niceMax(Math.max(0, ...series.flat().filter((v): v is number => v != null)))
  const xAt = (i: number) => L + (i + WINDOW - n) * ((W - L - R) / (WINDOW - 1))
  const y = (v: number) => T + (H - T - B) * (1 - v / top)
  const at = hover != null && n ? Math.min(n - 1, Math.max(0, Math.round(hover * (WINDOW - 1)) - (WINDOW - n))) : n - 1
  const value = (k: number) => {
    const v = series[k]?.[at]
    return v != null ? fmt(v) : 'no data'
  }
  const paths = series.map((values) => {
    let d = ''
    values.forEach((v, i) => {
      if (v != null) d += `${i && values[i - 1] != null ? 'L' : 'M'}${xAt(i).toFixed(1)} ${y(v).toFixed(1)}`
    })
    return d
  })
  const first = series[0]?.findIndex((v) => v != null) ?? -1

  return (
    <figure className="flex flex-col gap-2 rounded-lg border bg-card p-4">
      <figcaption className="flex flex-wrap items-baseline justify-between gap-x-4 gap-y-1">
        <Heading className="text-base font-semibold">{title}</Heading>
        <ul className="flex gap-4 text-sm text-muted-foreground">
          {names.map((name, k) => (
            <li key={name} className="flex items-center gap-1.5">
              {names.length > 1 && <span aria-hidden="true" className={`size-2.5 rounded-sm ${SWATCHES[k]}`} />}
              {name} <strong className="font-semibold text-foreground">{value(k)}</strong>
            </li>
          ))}
        </ul>
      </figcaption>
      <svg
        viewBox={`0 0 ${W} ${H}`}
        role="img"
        aria-label={`${title}, ${hover != null ? 'at the pointer' : 'now'}: ${names.map((name, k) => `${name} ${value(k)}`).join(', ')}`}
        className="w-full touch-none"
        onPointerMove={(e) => {
          const r = e.currentTarget.getBoundingClientRect()
          setHover(Math.min(1, Math.max(0, (e.clientX - r.left - (L / W) * r.width) / (((W - L - R) / W) * r.width))))
        }}
        onPointerLeave={() => setHover(null)}
      >
        {[0, 0.5, 1].map((f) => (
          <g key={f}>
            <line x1={L} x2={W - R} y1={y(top * f)} y2={y(top * f)} className="stroke-border" />
            <text x={L - 8} y={y(top * f) + 4} textAnchor="end" className="fill-muted-foreground text-[11px]">
              {fmt(top * f)}
            </text>
          </g>
        ))}
        <text x={L} y={H - 6} className="fill-muted-foreground text-[11px]">
          {Math.round((WINDOW * every) / 60000)} min ago
        </text>
        <text x={W - R} y={H - 6} textAnchor="end" className="fill-muted-foreground text-[11px]">
          now
        </text>
        {n < 2 && (
          <text x={(L + W) / 2} y={H / 2} textAnchor="middle" className="fill-muted-foreground stroke-card stroke-[6px] text-xs [paint-order:stroke]">
            Measuring; the first rate comes after two readings.
          </text>
        )}
        {names.length === 1 && paths[0] && first >= 0 && <path d={`${paths[0]}L${xAt(n - 1)} ${y(0)}L${xAt(first)} ${y(0)}Z`} className={`${FILLS[0]} opacity-15`} />}
        {paths.map((d, k) => d && <path key={k} d={d} fill="none" strokeWidth={2} strokeLinejoin="round" className={STROKES[k]} />)}
        {hover != null && n > 0 && (
          <>
            <line x1={xAt(at)} x2={xAt(at)} y1={T} y2={H - B} className="stroke-muted-foreground" strokeDasharray="3 3" />
            {series.map((values, k) => {
              const v = values[at]
              return v != null && <circle key={k} cx={xAt(at)} cy={y(v)} r={4} className={`${FILLS[k]} stroke-card`} strokeWidth={2} />
            })}
          </>
        )}
      </svg>
    </figure>
  )
}
