export type Sample = { name: string; labels: Record<string, string>; value: number }
type Keep = (labels: Record<string, string>) => boolean

const num = (s: string) => ({ '+Inf': Infinity, '-Inf': -Infinity })[s] ?? Number(s)

export function parse(text: string): Sample[] {
  const samples: Sample[] = []
  for (const line of text.split('\n')) {
    if (!line.trim() || line.startsWith('#')) continue
    const m = /^([a-zA-Z_:][\w:]*)(?:\{(.*)\})?\s+(\S+)/.exec(line)
    if (!m) throw new Error(`Unreadable metrics line: ${line}`)
    const labels: Record<string, string> = {}
    for (const [, k, v] of (m[2] ?? '').matchAll(/(\w+)="((?:[^"\\]|\\.)*)"/g)) {
      labels[k!] = v!.replace(/\\(.)/g, (_, c: string) => (c === 'n' ? '\n' : c))
    }
    samples.push({ name: m[1]!, labels, value: num(m[3]!) })
  }
  return samples
}

export function sum(samples: Sample[], name: string, keep: Keep = () => true) {
  return samples.reduce((total, s) => (s.name === name && keep(s.labels) ? total + s.value : total), 0)
}

export function quantile(q: number, before: Sample[], after: Sample[], name: string, keep: Keep = () => true) {
  const byLe = (samples: Sample[]) => {
    const m = new Map<string, number>()
    for (const s of samples) if (s.name === name && keep(s.labels)) m.set(s.labels.le!, (m.get(s.labels.le!) ?? 0) + s.value)
    return m
  }
  const [b, a] = [byLe(before), byLe(after)]
  const buckets = [...a].map(([le, n]) => [num(le), n - (b.get(le) ?? 0)] as const).sort(([x], [y]) => x - y)
  const total = buckets.at(-1)?.[1] ?? 0
  if (total <= 0) return null
  const rank = q * total
  let [lower, below] = [0, 0]
  for (const [le, count] of buckets) {
    if (count >= rank) {
      if (le === Infinity) return lower
      return lower + (le - lower) * ((rank - below) / Math.max(count - below, 1e-9))
    }
    ;[lower, below] = [le, count]
  }
  return lower
}
