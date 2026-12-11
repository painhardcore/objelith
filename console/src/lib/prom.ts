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
