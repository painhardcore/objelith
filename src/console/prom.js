// Reads the Prometheus text format into samples. Pure, so it runs in node as well.

const num = (s) => ({ '+Inf': Infinity, '-Inf': -Infinity })[s] ?? Number(s);

/** Each sample line as { name, labels: { key: value }, value }. */
export function parse(text) {
  const samples = [];
  for (const line of text.split('\n')) {
    if (!line.trim() || line.startsWith('#')) continue;
    const m = /^([a-zA-Z_:][\w:]*)(?:\{(.*)\})?\s+(\S+)/.exec(line);
    if (!m) throw new Error(`Unreadable metrics line: ${line}`);
    const labels = {};
    for (const [, k, v] of (m[2] ?? '').matchAll(/(\w+)="((?:[^"\\]|\\.)*)"/g)) {
      labels[k] = v.replace(/\\(.)/g, (_, c) => (c === 'n' ? '\n' : c));
    }
    samples.push({ name: m[1], labels, value: num(m[3]) });
  }
  return samples;
}

export function sum(samples, name, keep = () => true) {
  return samples.reduce((total, s) => (s.name === name && keep(s.labels) ? total + s.value : total), 0);
}

/**
 * The `q` quantile (0-1) of a histogram's observations between two scrapes, interpolated within
 * its bucket as Prometheus' histogram_quantile does; null with no observations.
 */
export function quantile(q, before, after, name, keep = () => true) {
  const byLe = (samples) => {
    const m = new Map();
    for (const s of samples) if (s.name === name && keep(s.labels)) m.set(s.labels.le, (m.get(s.labels.le) ?? 0) + s.value);
    return m;
  };
  const [b, a] = [byLe(before), byLe(after)];
  const buckets = [...a.keys()].map((le) => [num(le), a.get(le) - (b.get(le) ?? 0)]).sort(([x], [y]) => x - y);
  const total = buckets.at(-1)?.[1] ?? 0;
  if (total <= 0) return null;
  const rank = q * total;
  let [lower, below] = [0, 0];
  for (const [le, count] of buckets) {
    if (count >= rank) {
      // Past the last finite bound, the best guess is that bound.
      if (le === Infinity) return lower;
      return lower + (le - lower) * ((rank - below) / Math.max(count - below, 1e-9));
    }
    [lower, below] = [le, count];
  }
  return lower;
}
