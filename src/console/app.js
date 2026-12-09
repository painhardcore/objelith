// The console page: sign-in, hash routing and the pages. Every request goes through api.js.

import { ApiError, Client, forget, saved } from './api.js';
import { parse, quantile, sum } from './prom.js';

const $ = (sel) => document.querySelector(sel);
let client = null;
/** Whether the keys are root's, so the admin API answers them. */
let root = false;
/** Stops the current page's polling; replaced on every navigation. */
let leave = () => {};

function fill(el, children) {
  for (const c of children.flat(Infinity)) {
    if (c == null || c === false) continue;
    el.append(c instanceof Node ? c : String(c));
  }
  return el;
}

function set(el, props) {
  for (const [k, v] of Object.entries(props)) {
    if (v == null || v === false) continue;
    if (k.startsWith('on')) el.addEventListener(k.slice(2), v);
    else if (k === 'value' || k === 'checked') el[k] = v;
    else el.setAttribute(k, v === true ? '' : v);
  }
  return el;
}

/** An HTML element; children are nodes or text, never markup. */
const h = (tag, props = {}, ...children) => fill(set(document.createElement(tag), props), children);
const s = (tag, props = {}, ...children) => fill(set(document.createElementNS('http://www.w3.org/2000/svg', tag), props), children);

const nf = new Intl.NumberFormat();
const count = (n) => nf.format(n);
const plural = (n, one, many = one + 's') => `${count(n)} ${n === 1 ? one : many}`;

function bytes(n) {
  if (n == null || !Number.isFinite(n)) return 'unknown';
  const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB', 'PiB', 'EiB'];
  let i = 0;
  while (n >= 1024 && i < units.length - 1) [n, i] = [n / 1024, i + 1];
  return `${i === 0 ? n : n.toFixed(n < 10 ? 2 : n < 100 ? 1 : 0)} ${units[i]}`;
}
const perSecond = (n) => (n < 10 ? n.toFixed(1) : count(Math.round(n))) + '/s';
const byteRate = (n) => bytes(n) + '/s';
const seconds = (t) => (t < 1 ? `${(t * 1000).toFixed(t < 0.01 ? 1 : 0)} ms` : `${t.toFixed(2)} s`);
const date = (iso) => (iso ? new Date(iso).toLocaleString(undefined, { dateStyle: 'medium', timeStyle: 'short' }) : '');

function duration(secs) {
  const [d, hr, m] = [Math.floor(secs / 86400), Math.floor((secs % 86400) / 3600), Math.floor((secs % 3600) / 60)];
  return d ? `${d} d ${hr} h` : hr ? `${hr} h ${m} min` : m ? `${m} min` : `${Math.floor(secs)} s`;
}

let toastTimer;
function toast(message, kind = 'ok') {
  const t = $('#toast');
  t.className = `toast show ${kind}`;
  t.textContent = message;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => (t.className = 'toast'), kind === 'error' ? 8000 : 3500);
}

/** Asks before something that can't be undone; resolves to whether to go ahead. */
function confirmAction(text, action) {
  const d = $('#confirm');
  $('#confirm-text').textContent = text;
  $('#confirm-ok').textContent = action;
  d.returnValue = '';
  d.showModal();
  return new Promise((resolve) => d.addEventListener('close', () => resolve(d.returnValue === 'ok'), { once: true }));
}

function explain(e) {
  if (!(e instanceof ApiError)) return { title: 'Something broke in the console', detail: String(e?.message ?? e) };
  const hints = {
    NetworkError: 'Check that the server is running and reachable from this browser.',
    AccessDenied: 'These keys are not allowed to do this. Sign in with keys whose policies allow it.',
    SignatureDoesNotMatch: 'The secret key or the region is wrong. Check both.',
    InvalidAccessKeyId: 'This server has no such access key. Check it.',
    ExpiredToken: 'Your single sign-on session has ended. Sign in again.',
    RequestTimeTooSkewed: "This computer's clock is more than 15 minutes off the server's. Set it right and try again.",
    QuotaExceeded: 'The bucket is at its quota. Raise the quota or delete objects.',
    BucketNotEmpty: 'Delete every object in the bucket first. In a versioned bucket, deleting an object here leaves its earlier versions and a delete marker: remove those with an S3 client, as with aws s3api list-object-versions, then delete-object with each --version-id.',
  };
  return { title: e.message, detail: hints[e.code] ?? `The server answered ${e.status ? e.status + ' ' : ''}${e.code}.` };
}

function failure(e, retry) {
  const { title, detail } = explain(e);
  return h('div', { class: 'state fault', role: 'alert' }, h('p', { class: 'state-title' }, title), h('p', {}, detail), retry && h('button', { type: 'button', onclick: retry }, 'Try again'));
}

const empty = (title, detail) => h('div', { class: 'state' }, h('p', { class: 'state-title' }, title), detail && h('p', {}, detail));

/** Runs `fn` with `button` busy, toasting the outcome; resolves to whether it worked. */
async function act(button, fn, done) {
  button.disabled = true;
  button.setAttribute('aria-busy', 'true');
  try {
    await fn();
    if (done) toast(done);
    return true;
  } catch (e) {
    const { title, detail } = explain(e);
    toast(`${title} ${detail}`, 'error');
    return false;
  } finally {
    button.disabled = false;
    button.removeAttribute('aria-busy');
  }
}

/** Calls `fn` now and every `ms` until the page is left. */
function poll(fn, ms) {
  let on = true;
  let timer;
  const tick = async () => {
    await fn();
    if (on) timer = setTimeout(tick, ms);
  };
  const prev = leave;
  leave = () => {
    prev();
    on = false;
    clearTimeout(timer);
  };
  return tick();
}

const head = (title, lead) => h('header', { class: 'page-head' }, h('h1', {}, title), lead && h('p', { class: 'lead' }, lead));

/** Writes need this many of a pool's disks: K, or K + 1 when K = M. */
const writeQuorum = (p) => p.data_shards + (p.data_shards === p.parity_shards ? 1 : 0);

function health(pools, cluster) {
  if (cluster.nodes.length && !cluster.leads && !cluster.leader) {
    return { level: 'fault', label: 'No leader', text: 'No node leads the cluster: writes and changes to buckets wait until a majority of nodes elect one.' };
  }
  const total = pools.reduce((t, p) => t + p.disks.length, 0);
  const offline = pools.reduce((t, p) => t + p.disks.length - p.online, 0);
  const stopped = pools.filter((p) => p.online < writeQuorum(p));
  if (stopped.length) {
    const p = stopped[0];
    return { level: 'fault', label: 'Writes stopped', text: `Pool ${p.pool} has ${p.online} of ${p.disks.length} disks online; writes need ${writeQuorum(p)}.` };
  }
  if (offline) {
    const room = Math.min(...pools.map((p) => p.online - writeQuorum(p)));
    return { level: 'warn', label: 'Degraded', text: `${plural(offline, 'disk')} of ${total} offline. ${room === 0 ? 'One more failure stops writes.' : `${plural(room, 'more disk')} can fail before writes stop.`}` };
  }
  return { level: 'ok', label: 'Healthy', text: `All ${plural(total, 'disk')} online${pools.length > 1 ? ` across ${pools.length} pools` : ''}.` };
}

const badge = (level, label) => h('span', { class: `badge ${level}` }, h('span', { class: 'glyph', 'aria-hidden': 'true' }), label);

function bays(pool, disks) {
  const groups = new Map();
  for (const d of disks) {
    const node = d.node ?? 'this node';
    if (!groups.has(node)) groups.set(node, []);
    groups.get(node).push(d);
  }
  const [W, H, gap, groupGap] = [22, 58, 6, 22];
  const hatch = `hatch-${pool.pool}`;
  const parts = [];
  let x = 0;
  for (const [node, list] of groups) {
    const start = x;
    for (const d of list) {
      const cls = d.online ? 'bay' : 'bay down';
      parts.push(
        s('g', { class: cls },
          s('title', {}, `${d.disk}: ${d.online ? 'online' : 'offline'}${d.free_bytes != null ? `, ${space(d)}` : ''}`),
          s('rect', { x, y: 0, width: W, height: H, rx: 3, fill: d.online ? null : `url(#${hatch})` }),
          d.online ? s('circle', { class: 'led', cx: x + W / 2, cy: 9, r: 3 }) : s('path', { class: 'cross', d: `M${x + 6} 6l10 10m0 -10l-10 10` }),
          s('line', { class: 'slot', x1: x + 5, x2: x + W - 5, y1: H - 12, y2: H - 12 }),
        ),
      );
      x += W + gap;
    }
    if (groups.size > 1) {
      const label = node.replace(/^https?:\/\//, '');
      parts.push(s('text', { class: 'node-label', x: start, y: H + 16 }, label));
      // Estimated 6.6 px per 11 px character, measure with getComputedTextLength if labels clip
      x = Math.max(x, start + label.length * 6.6 + gap);
    }
    x += groupGap - gap;
  }
  const width = Math.max(x - groupGap + gap, 1);
  const height = H + (groups.size > 1 ? 22 : 2);
  return s('svg', { class: 'bays', viewBox: `0 0 ${width} ${height}`, width, height, role: 'img', 'aria-label': `${disks.length} disks, ${disks.filter((d) => d.online).length} online` },
    s('defs', {}, s('pattern', { id: hatch, width: 6, height: 6, patternUnits: 'userSpaceOnUse', patternTransform: 'rotate(45)' }, s('rect', { class: 'hatch-bg', width: 6, height: 6 }), s('line', { class: 'hatch', x1: 0, y1: 0, x2: 0, y2: 6 }))),
    parts,
  );
}

const space = (d) => `${bytes(d.free_bytes)} free${d.total_bytes != null ? ` of ${bytes(d.total_bytes)}` : ''}`;

/**
 * A bar of the pool's used space against its size, or, from a node that does not tell sizes, of
 * what the pool holds against what still fits in it.
 */
function capacity(p) {
  const total = p.total_bytes ?? p.blob_bytes + (p.free_bytes ?? 0);
  const used = p.total_bytes != null ? Math.max(p.total_bytes - (p.free_bytes ?? p.total_bytes), 0) : p.blob_bytes;
  const share = total ? used / total : 0;
  const label = p.free_bytes == null ? 'free space not measured yet' : p.total_bytes != null ? `${bytes(used)} of ${bytes(p.total_bytes)} used` : `${bytes(p.free_bytes)} more fits`;
  const bar = h('div', { class: 'meter', role: 'img', 'aria-label': `${bytes(p.blob_bytes)} held, ${label}` }, h('span'));
  bar.firstChild.style.width = `${(share * 100).toFixed(2)}%`;
  return h('div', { class: 'capacity' }, bar,
    h('p', { class: 'quiet' },
      p.total_bytes != null && p.free_bytes != null ? `${bytes(used)} of ${bytes(p.total_bytes)} used (${Math.round(share * 100)}%). ` : '',
      `${bytes(p.blob_bytes)} held in ${plural(p.blobs, 'blob')}. `,
      p.free_bytes == null ? 'Free space is measured every 30 s.' : `${bytes(p.free_bytes)} more fits.`));
}

/**
 * Decommission progress. The server says how many blobs are left, not how many there were, so the count starts from the most the tab has seen since it started watching.
 */
function drainProgress(p) {
  const key = `objelith.console.drain.${p.pool}`;
  const seen = JSON.parse(sessionStorage.getItem(key) ?? 'null');
  const now = Date.now() / 1000;
  const first = seen && seen.blobs >= p.blobs ? seen : { blobs: p.blobs, t: now };
  sessionStorage.setItem(key, JSON.stringify(first));
  const moved = first.blobs - p.blobs;
  const speed = moved / Math.max(now - first.t, 1);
  const bar = h('progress', { max: Math.max(first.blobs, 1), value: moved, 'aria-label': `Pool ${p.pool} decommissioning` });
  const eta = p.removal === 'ready' ? 'Empty: restart every node without this pool to remove it.'
    : p.blobs === 0 ? `Not removable yet: ${p.removal}.`
    : speed > 0 ? `About ${duration(p.blobs / speed)} left at ${perSecond(speed)} blobs.` : 'Waiting for the leader to move blobs.';
  return h('div', { class: 'drain' }, bar, h('p', {}, `${plural(p.blobs, 'blob')} (${bytes(p.blob_bytes)}) left; ${count(moved)} moved since this tab started watching. ${eta}`));
}

function poolSummary(p) {
  const n = p.disks.length;
  const readSpare = p.parity_shards - (n - p.online);
  const writeSpare = p.online - writeQuorum(p);
  return `${p.data_shards} data + ${p.parity_shards} parity shards over ${plural(n, 'disk')}. ` +
    (writeSpare < 0 ? 'Too few disks online for writes.' : `${plural(Math.max(readSpare, 0), 'more disk')} can fail and reads go on; ${count(writeSpare)} and writes do.`);
}

/** One pool: bays, capacity, decommission state; with `detail`, its disk table too. */
function poolView(p, diskInfo, { detail = false, actions = null } = {}) {
  const disks = p.disks.map((d) => diskInfo.get(d) ?? { disk: d, online: true, node: null });
  const state = p.online < writeQuorum(p) ? badge('fault', 'Writes stopped') : p.online < disks.length ? badge('warn', 'Degraded') : badge('ok', 'Healthy');
  return h('article', { class: 'pool', 'aria-labelledby': `pool-${p.pool}` },
    h('header', { class: 'pool-head' },
      h('h2', { id: `pool-${p.pool}` }, `Pool ${p.pool}`),
      state,
      p.decommissioning && badge('drain', 'Decommissioning'),
      actions),
    h('p', { class: 'quiet' }, poolSummary(p)),
    h('div', { class: 'bay-row' }, bays(p, disks)),
    capacity(p),
    p.decommissioning && drainProgress(p),
    detail && diskTable(disks),
  );
}

function diskTable(disks) {
  return h('table', { class: 'grid' },
    h('caption', { class: 'sr' }, 'Disks'),
    h('thead', {}, h('tr', {}, h('th', { scope: 'col' }, 'Disk'), h('th', { scope: 'col' }, 'Node'), h('th', { scope: 'col' }, 'State'), h('th', { scope: 'col', class: 'num' }, 'Free'), h('th', { scope: 'col', class: 'num' }, 'Size'))),
    h('tbody', {}, disks.map((d) => h('tr', {},
      h('td', { class: 'mono' }, d.disk.replace(/^https?:\/\/[^/]+/, '')),
      h('td', {}, d.node ?? 'this node'),
      h('td', {}, d.online ? badge('ok', 'Online') : badge('fault', 'Offline')),
      h('td', { class: 'num' }, d.error ? h('span', { class: 'error', title: d.error }, 'Not answering') : d.free_bytes != null ? bytes(d.free_bytes) : d.online ? 'unknown' : ''),
      h('td', { class: 'num' }, d.total_bytes != null ? bytes(d.total_bytes) : ''),
    ))),
  );
}

async function clusterState() {
  const [pools, cluster] = await Promise.all([client.admin('GET', 'pools'), client.admin('GET', 'cluster')]);
  return { pools, cluster, diskInfo: new Map(cluster.disks.map((d) => [d.disk, d])) };
}

const WINDOW = 60; // samples on a chart
const EVERY = 3000; // ms between metrics scrapes

/** Rounds up to 1, 2 or 5 times a power of ten. */
function niceMax(v) {
  if (!(v > 0)) return 1;
  const p = 10 ** Math.floor(Math.log10(v));
  return [1, 2, 5, 10].map((m) => m * p).find((m) => m >= v);
}

/** A line chart over the last WINDOW samples; hover reads a moment off it. One y axis, always. */
function lineChart(title, fmt, names) {
  const [W, H, L, R, T, B] = [560, 170, 64, 10, 10, 24];
  const legend = h('ul', { class: 'legend' });
  const svg = s('svg', { class: 'chart', viewBox: `0 0 ${W} ${H}`, role: 'img' });
  const fig = h('figure', { class: 'chart-card' }, h('figcaption', {}, h('h3', {}, title), legend), svg);
  let series = names.map(() => []);
  let hover = null;
  const xAt = (i) => L + (i + WINDOW - series[0].length) * ((W - L - R) / (WINDOW - 1));

  function draw() {
    const n = series[0].length;
    const top = niceMax(Math.max(0, ...series.flat().filter((v) => v != null)));
    const y = (v) => T + (H - T - B) * (1 - v / top);
    const parts = [];
    for (const f of [0, 0.5, 1]) {
      parts.push(s('line', { class: 'gridline', x1: L, x2: W - R, y1: y(top * f), y2: y(top * f) }));
      parts.push(s('text', { class: 'tick', x: L - 8, y: y(top * f) + 4, 'text-anchor': 'end' }, fmt(top * f)));
    }
    parts.push(s('text', { class: 'tick', x: L, y: H - 6 }, `${Math.round((WINDOW * EVERY) / 60000)} min ago`));
    parts.push(s('text', { class: 'tick', x: W - R, y: H - 6, 'text-anchor': 'end' }, 'now'));
    if (n < 2) parts.push(s('text', { class: 'tick', x: (L + W) / 2, y: H / 2, 'text-anchor': 'middle' }, 'Measuring; the first rate comes after two readings.'));
    series.forEach((values, k) => {
      let d = '';
      values.forEach((v, i) => {
        if (v == null) return;
        d += `${i && values[i - 1] != null ? 'L' : 'M'}${xAt(i).toFixed(1)} ${y(v).toFixed(1)}`;
      });
      if (names.length === 1 && d) parts.push(s('path', { class: `area s${k}`, d: `${d}L${xAt(n - 1)} ${y(0)}L${xAt(values.findIndex((v) => v != null))} ${y(0)}Z` }));
      parts.push(s('path', { class: `line s${k}`, d }));
    });
    let at = n - 1;
    if (hover != null && n) {
      at = Math.min(n - 1, Math.max(0, Math.round(hover * (WINDOW - 1)) - (WINDOW - n)));
      parts.push(s('line', { class: 'crosshair', x1: xAt(at), x2: xAt(at), y1: T, y2: H - B }));
      series.forEach((values, k) => values[at] != null && parts.push(s('circle', { class: `dot s${k}`, cx: xAt(at), cy: y(values[at]), r: 4 })));
    }
    svg.replaceChildren(...parts);
    const value = (k) => (n && series[k][at] != null ? fmt(series[k][at]) : 'no data');
    legend.replaceChildren(...names.map((name, k) => h('li', {}, names.length > 1 && h('span', { class: `swatch s${k}`, 'aria-hidden': 'true' }), `${name} `, h('strong', {}, value(k)))));
    svg.setAttribute('aria-label', `${title}, ${hover != null ? 'at the pointer' : 'now'}: ${names.map((name, k) => `${name} ${value(k)}`).join(', ')}`);
  }

  svg.addEventListener('pointermove', (e) => {
    const r = svg.getBoundingClientRect();
    hover = Math.min(1, Math.max(0, (e.clientX - r.left - (L / W) * r.width) / (((W - L - R) / W) * r.width)));
    draw();
  });
  svg.addEventListener('pointerleave', () => {
    hover = null;
    draw();
  });
  draw();
  return {
    el: fig,
    push(values) {
      series = series.map((list, k) => [...list, values[k]].slice(-WINDOW));
      draw();
    },
  };
}

async function overview(main) {
  const hero = h('header', { class: 'hero' }, h('p', { class: 'quiet' }, 'Reading the cluster…'));
  const poolsEl = h('section', { class: 'pools', 'aria-label': 'Pools' });
  const nodesEl = h('section', { class: 'nodes', 'aria-label': 'Nodes' });
  const app = (l) => l.api !== 'Admin';
  const charts = {
    requests: lineChart('S3 requests', perSecond, ['Requests']),
    bytes: lineChart('Throughput', byteRate, ['In', 'Out']),
    errors: lineChart('Errors', perSecond, ['4xx', '5xx']),
    latency: lineChart('Time to first byte', seconds, ['Median', '99th percentile']),
  };
  const facts = h('dl', { class: 'facts' });
  const metricsError = h('div');
  main.replaceChildren(hero, poolsEl,
    h('section', { class: 'live', 'aria-labelledby': 'live-title' },
      h('div', { class: 'section-head' }, h('h2', { id: 'live-title' }, 'Live'), h('p', { class: 'quiet' }, `This node's traffic, every ${EVERY / 1000} s, leaving out the console's own admin requests.`)),
      metricsError,
      h('div', { class: 'charts' }, Object.values(charts).map((c) => c.el)),
      facts),
    nodesEl);

  let prev = null;
  const metricsTick = async () => {
    let now;
    try {
      now = { t: performance.now() / 1000, m: parse(await client.metrics()) };
      metricsError.replaceChildren();
    } catch (e) {
      metricsError.replaceChildren(failure(e));
      return;
    }
    if (prev) {
      const dt = now.t - prev.t;
      // A counter that went down means the server restarted: no rate for that step.
      const rate = (name, keep) => {
        const d = sum(now.m, name, keep) - sum(prev.m, name, keep);
        return d >= 0 ? d / dt : null;
      };
      charts.requests.push([rate('objelith_requests_total', app)]);
      charts.bytes.push([rate('objelith_received_bytes_total'), rate('objelith_sent_bytes_total')]);
      charts.errors.push([rate('objelith_requests_total', (l) => app(l) && l.code.startsWith('4')), rate('objelith_requests_total', (l) => app(l) && l.code.startsWith('5'))]);
      charts.latency.push([0.5, 0.99].map((q) => quantile(q, prev.m, now.m, 'objelith_request_duration_seconds_bucket', app)));
    }
    prev = now;
    const m = now.m;
    const g = (name) => sum(m, name);
    const batches = g('objelith_commit_batches_total');
    const beyond = g('objelith_blobs_beyond_repair_total');
    const parked = g('objelith_events_parked');
    const fact = (term, value, cls, title) => h('div', {}, h('dt', {}, term), h('dd', { class: cls, title }, value));
    facts.replaceChildren(...[
      fact('Up for', duration(g('objelith_uptime_seconds'))),
      fact('Memory', bytes(g('objelith_resident_memory_bytes'))),
      fact('Buckets', count(g('objelith_buckets'))),
      fact('Object versions', count(g('objelith_bucket_objects'))),
      fact('Stored', bytes(g('objelith_bucket_usage_bytes'))),
      fact('Events waiting', count(g('objelith_events_queued'))),
      fact('Events set aside', count(parked), parked ? 'warn' : null, parked ? 'Event records and replication jobs their target refused for good. List, retry or drop them with objelith admin queue.' : null),
      fact('Changes per log fsync', batches ? (g('objelith_commit_ops_total') / batches).toFixed(1) : 'none yet'),
      fact('Shards rebuilt', count(g('objelith_shards_rebuilt_total'))),
      fact('Blobs beyond repair', count(beyond), beyond ? 'error' : null),
      fact('Scrubs', count(g('objelith_scrubs_total'))),
    ]);
  };

  const clusterTick = async () => {
    let st;
    try {
      st = await clusterState();
    } catch (e) {
      hero.replaceChildren(failure(e, () => route()));
      return;
    }
    const { pools, cluster, diskInfo } = st;
    const hl = health(pools, cluster);
    const unreachable = cluster.nodes.filter((n) => !n.reachable).length;
    const host = (url) => url.replace(/^https?:\/\//, '');
    const lead = !cluster.nodes.length ? 'One node serves everything.' : cluster.leads ? 'This node leads the cluster.'
      : cluster.leader ? `${host(cluster.leader)} leads the cluster; this one follows.` : 'No node leads the cluster at the moment; an election is under way.';
    hero.replaceChildren(
      badge(hl.level, hl.label),
      h('h1', {}, hl.text),
      h('p', { class: 'lead' }, lead, unreachable ? ` ${plural(unreachable, 'node')} did not answer the last Raft message.` : ''),
    );
    poolsEl.replaceChildren(...pools.map((p) => poolView(p, diskInfo)));
    if (!cluster.nodes.length) return nodesEl.replaceChildren();
    const local = cluster.disks.filter((d) => d.node == null);
    const row = (name, role, disks, link) => h('tr', {}, h('th', { scope: 'row' }, name), h('td', {}, role),
      h('td', { class: 'num' }, `${disks.filter((d) => d.online).length} of ${disks.length}`), h('td', {}, link));
    nodesEl.replaceChildren(
      h('div', { class: 'section-head' }, h('h2', {}, 'Nodes'), h('p', { class: 'quiet' }, 'As this node sees them. Only the leader knows every link.')),
      h('table', { class: 'grid' },
        h('thead', {}, h('tr', {}, h('th', { scope: 'col' }, 'Node'), h('th', { scope: 'col' }, 'Role'), h('th', { scope: 'col', class: 'num' }, 'Disks online'), h('th', { scope: 'col' }, 'Raft link'))),
        h('tbody', {},
          row(`${location.host} (this node)`, cluster.leads ? badge('lead', 'Leader') : 'Follower', local, 'n/a'),
          cluster.nodes.map((n) => row(host(n.node), n.leader ? badge('lead', 'Leader') : 'Follower', cluster.disks.filter((d) => d.node === n.node),
            n.reachable ? badge('ok', 'Answered') : badge('fault', 'No answer'))),
        )),
    );
  };

  // GET pools scans every blob reference on the server; poll it less often if stores grow huge.
  poll(clusterTick, 10000);
  await poll(metricsTick, EVERY);
}

async function pools(main) {
  main.replaceChildren(head('Pools', 'Decommission a pool to move its blobs to the others before it leaves the cluster. Progress updates every 5 s.'));
  const list = h('div', { class: 'pools' });
  main.append(list);
  await poll(async () => {
    let st;
    try {
      st = await clusterState();
    } catch (e) {
      return list.replaceChildren(failure(e, () => route()));
    }
    const others = (p) => st.pools.filter((o) => o !== p && !o.decommissioning).length;
    list.replaceChildren(...st.pools.map((p) => {
      const button = p.decommissioning
        ? h('button', { type: 'button', onclick: (e) => act(e.currentTarget, () => client.admin('DELETE', `pools/${p.pool}/decommission`), `Pool ${p.pool} takes new blobs again.`).then(route) }, 'Cancel decommission')
        : h('button', {
            type: 'button',
            class: 'danger',
            disabled: others(p) === 0,
            title: others(p) === 0 ? 'Another pool must take the blobs' : null,
            onclick: async (e) => {
              const b = e.currentTarget;
              if (await confirmAction(`Decommission pool ${p.pool}? It takes no new blobs, and its ${plural(p.blobs, 'blob')} move to the other pools.`, 'Decommission'))
                act(b, () => client.admin('PUT', `pools/${p.pool}/decommission`), `Pool ${p.pool} is being decommissioned.`).then(route);
            },
          }, 'Decommission');
      return poolView(p, st.diskInfo, { detail: true, actions: h('div', { class: 'actions' }, button) });
    }));
  }, 5000);
}

const denied = (e) => {
  if (e instanceof ApiError && e.code === 'AccessDenied') return null;
  throw e;
};

async function buckets(main) {
  const [list, usage] = await Promise.all([client.buckets().catch(denied), root ? client.admin('GET', 'usage') : null]);
  const use = new Map((usage ?? []).map((u) => [u.bucket, u]));
  const name = h('input', { name: 'bucket', required: true, pattern: '[a-z0-9][a-z0-9.\\-]{1,61}[a-z0-9]', spellcheck: 'false', 'aria-describedby': 'bucket-rule', placeholder: 'logs-2026' });
  const form = h('form', { class: 'inline-form', onsubmit: async (e) => {
    e.preventDefault();
    const b = form.querySelector('button');
    if (await act(b, () => client.createBucket(name.value), `Created bucket ${name.value}.`)) route();
  } },
  h('label', {}, 'New bucket', name), h('button', { class: 'primary', type: 'submit' }, 'Create bucket'),
  h('p', { id: 'bucket-rule', class: 'quiet' }, '3 to 63 lowercase letters, digits, dots and hyphens.'));

  main.replaceChildren(head('Buckets', root ? null : 'Usage and quotas show for the root user only.'), form);
  const open = h('input', { name: 'open', required: true, spellcheck: 'false' });
  const opener = h('form', { class: 'inline-form', onsubmit: (e) => {
    e.preventDefault();
    location.hash = `#/browse/${encodeURIComponent(open.value)}/`;
  } }, h('label', {}, 'Bucket', open), h('button', { type: 'submit' }, 'Open bucket'));
  if (!list) {
    return main.append(h('div', { class: 'state' },
      h('p', { class: 'state-title' }, 'These keys may not list buckets'),
      h('p', {}, 'Their policies may still allow some buckets. Open one by name.'),
      opener));
  }
  if (!root) main.append(h('div', { class: 'state' }, h('p', {}, 'A bucket shared with these keys is not listed here. Open it by name.'), opener));
  if (!list.length) return main.append(empty('No buckets yet', 'Create one above, then open it to upload objects.'));
  main.append(h('table', { class: 'grid' },
    h('thead', {}, h('tr', {},
      h('th', { scope: 'col' }, 'Bucket'),
      root && [h('th', { scope: 'col', class: 'num' }, 'Object versions'), h('th', { scope: 'col', class: 'num' }, 'Size'), h('th', { scope: 'col' }, 'Quota')],
      h('th', { scope: 'col' }, 'Created'), h('th', { scope: 'col' }, h('span', { class: 'sr' }, 'Actions')))),
    h('tbody', {}, list.map((b) => {
      const u = use.get(b.name);
      return h('tr', {},
        h('th', { scope: 'row' }, h('a', { href: `#/browse/${encodeURIComponent(b.name)}/` }, b.name)),
        root && [h('td', { class: 'num' }, u ? count(u.objects) : ''), h('td', { class: 'num' }, u ? bytes(u.bytes) : ''), h('td', {}, u && quotaEditor(b.name, u))],
        h('td', {}, date(b.created)),
        h('td', { class: 'end' }, h('button', { type: 'button', class: 'ghost danger', onclick: async (e) => {
          const btn = e.currentTarget;
          if (await confirmAction(`Delete bucket ${b.name}? It must be empty.`, 'Delete bucket')) if (await act(btn, () => client.deleteBucket(b.name), `Deleted bucket ${b.name}.`)) route();
        } }, 'Delete')));
    }))));
}

const UNITS = [['MiB', 2 ** 20], ['GiB', 2 ** 30], ['TiB', 2 ** 40]];

function quotaEditor(bucket, u) {
  const hasQuota = u.quota != null;
  const amount = h('input', { type: 'number', min: '0', step: 'any', required: true, 'aria-label': 'Quota', value: hasQuota ? String(+(u.quota / 2 ** 30).toFixed(3)) : '' });
  const shownGiB = amount.value;
  const unit = h('select', { 'aria-label': 'Unit' }, UNITS.map(([n, v]) => h('option', { value: v, selected: n === 'GiB' }, n)));
  const save = (quota, button, done) => act(button, () => client.admin('PUT', `buckets/${encodeURIComponent(bucket)}/quota`, { quota }), done).then((ok) => ok && route());
  const used = u.quota ? Math.min(u.bytes / u.quota, 1) : 1;
  const meter = hasQuota && h('div', { class: `meter small${used > 0.9 ? ' hot' : ''}`, role: 'img', 'aria-label': `${Math.round(used * 100)}% of the quota used` }, h('span'));
  if (meter) meter.firstChild.style.width = `${(used * 100).toFixed(1)}%`;
  const form = h('form', { class: 'quota-form', onsubmit: (e) => {
    e.preventDefault();
    const unchanged = hasQuota && amount.value === shownGiB && Number(unit.value) === 2 ** 30;
    save(unchanged ? u.quota : Math.round(Number(amount.value) * Number(unit.value)), form.querySelector('[type=submit]'), `Quota of ${bucket} set.`);
  } }, amount, unit, h('button', { type: 'submit' }, 'Set quota'),
  hasQuota && h('button', { type: 'button', class: 'ghost', onclick: (e) => save(null, e.currentTarget, `Quota of ${bucket} cleared.`) }, 'Clear quota'));
  return h('details', { class: 'quota' }, h('summary', {}, hasQuota ? `${bytes(u.quota)}` : 'None', meter), form);
}

async function browse(main, [bucket, prefix = '']) {
  if (!bucket) return void (location.hash = '#/buckets');
  const go = (p) => `#/browse/${encodeURIComponent(bucket)}/${encodeURIComponent(p)}`;
  const crumbs = [h('a', { href: '#/buckets' }, 'Buckets'), h('a', { href: go('') }, bucket)];
  const parts = prefix.split('/').filter(Boolean);
  parts.forEach((part, i) => crumbs.push(h('a', { href: go(parts.slice(0, i + 1).join('/') + '/') }, part)));
  crumbs.at(-1).setAttribute('aria-current', 'page');

  const rows = h('tbody');
  const more = h('button', { type: 'button', hidden: true }, 'Show more');
  const listing = h('div', { class: 'listing' });
  const panel = h('aside', { class: 'meta-panel', hidden: true, 'aria-label': 'Object details' });
  const uploads = h('ul', { class: 'uploads', 'aria-label': 'Uploads' });
  const picker = h('input', { type: 'file', multiple: true, class: 'sr', id: 'picker', onchange: () => {
    const files = [...picker.files];
    picker.value = ''; // so choosing the same file again uploads it again
    upload(files);
  } });
  let token = null;
  let shown = 0;

  const page = async () => {
    const r = await client.list(bucket, prefix, token);
    token = r.next;
    more.hidden = !token;
    for (const f of r.folders) {
      rows.append(h('tr', {}, h('th', { scope: 'row' }, h('a', { href: go(f), class: 'folder' }, f.slice(prefix.length))), h('td', { class: 'num' }), h('td', {}), h('td', {})));
    }
    for (const o of r.objects) rows.append(objectRow(o));
    shown += r.folders.length + r.objects.length;
    if (!shown) listing.replaceChildren(empty(prefix ? 'Nothing under this folder' : 'This bucket is empty', 'Drop files here, or choose Upload files.'));
  };

  const objectRow = (o) => {
    const name = o.key.slice(prefix.length);
    const row = h('tr', {},
      h('th', { scope: 'row' }, h('button', { type: 'button', class: 'link mono', onclick: () => details(o) }, name)),
      h('td', { class: 'num' }, bytes(o.size)),
      h('td', {}, date(o.modified)),
      h('td', { class: 'end' },
        h('button', { type: 'button', class: 'ghost', onclick: (e) => download(o.key, e.currentTarget) }, 'Download'),
        h('button', { type: 'button', class: 'ghost danger', onclick: (e) => remove(o.key, e.currentTarget, row) }, 'Delete')));
    return row;
  };

  const download = (key, button) =>
    act(button, async () => {
      const a = h('a', { href: await client.downloadUrl(bucket, key), download: '' });
      document.body.append(a);
      a.click();
      a.remove();
    });

  /** Resolves to whether the object was deleted. */
  const remove = async (key, button, row) => {
    if (!(await confirmAction(`Delete ${key}? In a versioned bucket, earlier versions stay.`, 'Delete object'))) return false;
    if (!(await act(button, () => client.deleteObject(bucket, key), `Deleted ${key}.`))) return false;
    row?.remove();
    if (panel.dataset.key === key) panel.hidden = true;
    return true;
  };

  const details = async (o) => {
    panel.hidden = false;
    panel.dataset.key = o.key;
    panel.replaceChildren(h('p', { class: 'quiet' }, 'Reading metadata…'));
    try {
      const headers = await client.head(bucket, o.key);
      if (panel.dataset.key !== o.key) return;
      const close = h('button', { type: 'button', class: 'ghost', onclick: () => (panel.hidden = true) }, 'Close');
      panel.replaceChildren(
        h('div', { class: 'section-head' }, h('h2', { class: 'mono' }, o.key.split('/').at(-1)), close),
        h('dl', { class: 'meta' }, headers.filter(([k]) => !['x-amz-request-id', 'content-length', 'accept-ranges'].includes(k)).map(([k, v]) => [h('dt', {}, k), h('dd', { class: 'mono' }, v)]),
          h('dt', {}, 'size'), h('dd', {}, `${bytes(o.size)} (${count(o.size)} bytes)`)),
        h('div', { class: 'row' },
          h('button', { type: 'button', class: 'primary', onclick: (e) => download(o.key, e.currentTarget) }, 'Download'),
          h('button', { type: 'button', class: 'danger', onclick: (e) => remove(o.key, e.currentTarget, null).then((ok) => ok && route()) }, 'Delete')),
      );
      close.focus();
    } catch (e) {
      if (panel.dataset.key === o.key) panel.replaceChildren(failure(e, () => details(o)));
    }
  };

  async function upload(files) {
    for (const file of files) {
      const key = prefix + file.name;
      const bar = h('progress', { max: file.size || 1, value: 0, 'aria-label': `Uploading ${file.name}` });
      const note = h('span', { class: 'quiet' }, bytes(file.size));
      const item = h('li', {}, h('span', { class: 'mono' }, file.name), bar, note);
      uploads.append(item);
      try {
        const send = (replace) => client.upload(bucket, key, file, (sent, total) => {
          bar.max = total || 1;
          bar.value = sent;
          note.textContent = `${bytes(sent)} of ${bytes(total)}`;
        }, replace);
        try {
          await send(false);
        } catch (e) {
          if (!(e instanceof ApiError && e.code === 'PreconditionFailed')) throw e;
          if (!(await confirmAction(`${key} exists. Replace it? Without versioning, its contents are lost.`, 'Replace'))) {
            note.textContent = 'Not uploaded: the object exists';
            continue;
          }
          await send(true);
        }
        bar.value = bar.max;
        note.textContent = 'Uploaded';
        item.classList.add('done');
      } catch (e) {
        const { title, detail } = explain(e);
        note.textContent = `${title} ${detail}`;
        note.className = 'error';
      }
    }
    // Leave the finished list in view until the user looks at the refreshed listing.
    [token, shown] = [null, 0];
    rows.replaceChildren();
    listing.replaceChildren(table);
    await page().catch((e) => listing.replaceChildren(failure(e, () => route())));
  }

  const table = h('table', { class: 'grid' },
    h('thead', {}, h('tr', {}, h('th', { scope: 'col' }, 'Name'), h('th', { scope: 'col', class: 'num' }, 'Size'), h('th', { scope: 'col' }, 'Modified'), h('th', { scope: 'col' }, h('span', { class: 'sr' }, 'Actions')))),
    rows);
  listing.append(table);
  more.addEventListener('click', (e) => act(e.currentTarget, page));

  const drop = h('section', { class: 'browser', 'aria-label': `Objects in ${bucket}` },
    h('div', { class: 'toolbar' },
      h('nav', { class: 'crumbs', 'aria-label': 'Folder' }, crumbs),
      h('label', { class: 'button primary', for: 'picker' }, 'Upload files'), picker),
    uploads,
    h('div', { class: 'split' }, h('div', {}, listing, more), panel));
  drop.addEventListener('dragover', (e) => {
    e.preventDefault();
    drop.classList.add('dropping');
  });
  drop.addEventListener('dragleave', (e) => !drop.contains(e.relatedTarget) && drop.classList.remove('dropping'));
  drop.addEventListener('drop', (e) => {
    e.preventDefault();
    drop.classList.remove('dropping');
    // Files only; dropped folders are skipped. Walk webkitGetAsEntry() to upload trees.
    const files = [...e.dataTransfer.items].filter((i) => i.kind === 'file' && (i.webkitGetAsEntry?.()?.isFile ?? true)).map((i) => i.getAsFile());
    if (files.length) upload(files);
  });

  main.replaceChildren(drop);
  await page();
}

async function access(main) {
  const [users, policies] = await Promise.all([client.admin('GET', 'users'), client.admin('GET', 'policies')]);
  const names = policies.map((p) => p.name);
  const attached = (name) => users.filter((u) => u.policies.includes(name)).map((u) => u.id);
  const checks = (chosen, group) => h('fieldset', { class: 'checks' }, h('legend', {}, 'Policies'),
    names.map((n) => h('label', {}, h('input', { type: 'checkbox', name: group, value: n, checked: chosen.includes(n) }), n)),
    h('p', { class: 'quiet' }, 'None: the user gets its own buckets, like an AWS account.'));
  const picked = (form) => [...form.querySelectorAll('input[type=checkbox]:checked')].map((c) => c.value);

  const userRows = users.map((u) => {
    const editable = u.from === 'admin';
    const edit = editable && h('details', { class: 'edit' }, h('summary', {}, 'Change policies'),
      h('form', { onsubmit: (e) => {
        e.preventDefault();
        const form = e.currentTarget;
        act(form.querySelector('[type=submit]'), () => client.admin('PUT', `users/${encodeURIComponent(u.id)}`, { policies: picked(form) }), `Policies of ${u.id} saved.`).then((ok) => ok && route());
      } }, checks(u.policies, `p-${u.id}`), h('button', { type: 'submit' }, 'Save policies')));
    return h('tr', {},
      h('th', { scope: 'row' }, u.id, u.email && h('div', { class: 'quiet' }, u.email)),
      h('td', { class: 'mono' }, u.access_key),
      h('td', {}, u.policies.length ? u.policies.map((p) => h('span', { class: 'chip' }, p)) : h('span', { class: 'quiet' }, 'Own buckets')),
      h('td', {}, editable ? 'Admin API' : 'Startup', !editable && h('div', { class: 'quiet' }, 'Change it where it is defined')),
      h('td', { class: 'end' }, edit, editable && h('button', { type: 'button', class: 'ghost danger', onclick: async (e) => {
        const b = e.currentTarget;
        if (await confirmAction(`Remove user ${u.id}? Its keys stop working at once.`, 'Remove user')) if (await act(b, () => client.admin('DELETE', `users/${encodeURIComponent(u.id)}`), `Removed user ${u.id}.`)) route();
      } }, 'Remove')));
  });

  const secret = h('input', { name: 'secret', required: true, minlength: 8, spellcheck: 'false', autocomplete: 'off' });
  const addUser = h('form', { class: 'stack', onsubmit: async (e) => {
    e.preventDefault();
    const f = new FormData(addUser);
    const body = { access_key: f.get('access'), secret_key: f.get('secret'), policies: picked(addUser), create: true };
    if (f.get('email')) body.email = f.get('email');
    if (!(await act(addUser.querySelector('[type=submit]'), () => client.admin('PUT', `users/${encodeURIComponent(f.get('id'))}`, body), `Added user ${f.get('id')}.`))) return;
    // The secret is shown this once, so it stays until the admin is done with it.
    addUser.replaceChildren(
      h('h3', {}, `Added user ${f.get('id')}`),
      h('p', {}, 'Give these keys to the user now. The secret key is not shown again.'),
      h('dl', { class: 'meta' }, h('dt', {}, 'Access key'), h('dd', { class: 'mono' }, body.access_key), h('dt', {}, 'Secret key'), h('dd', { class: 'mono' }, body.secret_key)),
      h('button', { type: 'button', class: 'primary', onclick: () => route() }, 'Done'));
  } },
  h('h3', {}, 'Add a user'),
  h('div', { class: 'fields' },
    h('label', {}, 'User id', h('input', { name: 'id', required: true, pattern: '[A-Za-z0-9._@\\-]{1,64}', spellcheck: 'false' })),
    h('label', {}, 'Email (optional)', h('input', { name: 'email', type: 'email' })),
    h('label', {}, 'Access key', h('input', { name: 'access', required: true, minlength: 3, spellcheck: 'false', autocomplete: 'off' })),
    h('label', {}, 'Secret key', h('span', { class: 'with-button' }, secret, h('button', { type: 'button', class: 'ghost', onclick: () => {
      const b = crypto.getRandomValues(new Uint8Array(30));
      secret.value = btoa(String.fromCharCode(...b)).replace(/[+/=]/g, '');
    } }, 'Generate')))),
  checks([], 'new'),
  h('button', { type: 'submit', class: 'primary' }, 'Add user'));

  const policyItems = policies.map((p) => {
    const holders = attached(p.name);
    return h('li', {}, h('details', {},
      h('summary', {}, h('strong', {}, p.name), p.builtin && h('span', { class: 'chip' }, 'Built in'), h('span', { class: 'quiet' }, holders.length ? ` Used by ${holders.join(', ')}` : ' Not attached')),
      h('pre', { class: 'json' }, JSON.stringify(p.policy, null, 2)),
      !p.builtin && h('button', { type: 'button', class: 'ghost danger', disabled: holders.length > 0, title: holders.length ? 'Detach it from every user first' : null, onclick: async (e) => {
        const b = e.currentTarget;
        if (await confirmAction(`Delete policy ${p.name}?`, 'Delete policy')) if (await act(b, () => client.admin('DELETE', `policies/${encodeURIComponent(p.name)}`), `Deleted policy ${p.name}.`)) route();
      } }, 'Delete policy')));
  });

  const doc = h('textarea', { name: 'doc', rows: 10, required: true, spellcheck: 'false', class: 'mono' },
    JSON.stringify({ Version: '2012-10-17', Statement: [{ Effect: 'Allow', Action: ['s3:GetObject', 's3:ListBucket'], Resource: ['arn:aws:s3:::logs', 'arn:aws:s3:::logs/*'] }] }, null, 2));
  const addPolicy = h('form', { class: 'stack', onsubmit: async (e) => {
    e.preventDefault();
    const f = new FormData(addPolicy);
    let json;
    try {
      json = JSON.parse(f.get('doc'));
    } catch (err) {
      return toast(`The policy is not valid JSON: ${err.message}`, 'error');
    }
    if (await act(addPolicy.querySelector('[type=submit]'), () => client.admin('PUT', `policies/${encodeURIComponent(f.get('name'))}`, json), `Saved policy ${f.get('name')}.`)) route();
  } },
  h('h3', {}, 'Add or replace a policy'),
  h('label', {}, 'Name', h('input', { name: 'name', required: true, pattern: '[A-Za-z0-9._\\-]{1,128}', spellcheck: 'false' })),
  h('label', {}, 'IAM policy document', doc),
  h('button', { type: 'submit', class: 'primary' }, 'Save policy'));

  main.replaceChildren(
    head('Access', 'Users sign requests with their keys; policies decide what they may do. Root can do everything and is not listed for change.'),
    h('section', { 'aria-labelledby': 'users-title' },
      h('h2', { id: 'users-title' }, 'Users'),
      h('table', { class: 'grid' },
        h('thead', {}, h('tr', {}, ['User', 'Access key', 'Policies', 'Defined by'].map((t) => h('th', { scope: 'col' }, t)), h('th', { scope: 'col' }, h('span', { class: 'sr' }, 'Actions')))),
        h('tbody', {}, userRows)),
      addUser),
    h('section', { 'aria-labelledby': 'policies-title' },
      h('h2', { id: 'policies-title' }, 'Policies'),
      h('ul', { class: 'policies' }, policyItems),
      addPolicy),
  );
}

const PAGES = { overview, buckets, browse, pools, access };
const ADMIN = new Set(['overview', 'pools', 'access']);

/** Renders the page the hash names, again if it is the current one. */
async function route() {
  leave();
  leave = () => {};
  const [name, ...args] = location.hash.replace(/^#\/?/, '').split('/');
  const page = PAGES[name] && (root || !ADMIN.has(name)) ? name : root ? 'overview' : 'buckets';
  for (const a of document.querySelectorAll('.rail a')) {
    if (a.dataset.page === (page === 'browse' ? 'buckets' : page)) a.setAttribute('aria-current', 'page');
    else a.removeAttribute('aria-current');
  }
  const view = h('div', { class: 'view' }, h('p', { class: 'quiet loading' }, 'Loading…'));
  $('#main').replaceChildren(view);
  document.title = `objelith: ${page === 'browse' ? decodeURIComponent(args[0] ?? '') : page[0].toUpperCase() + page.slice(1)}`;
  try {
    await PAGES[page](view, args.map(decodeURIComponent));
  } catch (e) {
    view.replaceChildren(failure(e, () => route()));
  }
}

async function proveKeysAndRoot(c) {
  try {
    await c.admin('GET', 'cluster');
    return true;
  } catch (e) {
    if (e instanceof ApiError && e.code === 'AccessDenied') return false;
    throw e;
  }
}

async function start(c, keysAreRoot) {
  client = c;
  root = keysAreRoot ?? (await proveKeysAndRoot(c));
  for (const a of document.querySelectorAll('[data-admin]')) a.hidden = !root;
  $('#host').textContent = location.host;
  $('#who').textContent = root ? `${c.credentials.accessKey} (root)` : c.credentials.user ?? c.credentials.accessKey;
  $('#login').hidden = true;
  $('#shell').hidden = false;
  await route();
}

function showLogin(message) {
  leave();
  $('#shell').hidden = true;
  $('#login').hidden = false;
  const err = $('#login-error');
  err.hidden = !message;
  err.textContent = message ?? '';
  $('#login-form [name=accessKey]').focus();
}

$('#login-form').addEventListener('submit', async (e) => {
  e.preventDefault();
  const form = e.currentTarget;
  const f = new FormData(form);
  const c = new Client({ accessKey: f.get('accessKey').trim(), secretKey: f.get('secretKey'), region: f.get('region').trim() || 'us-east-1' });
  const button = form.querySelector('[type=submit]');
  button.disabled = true;
  try {
    const keysAreRoot = await proveKeysAndRoot(c);
    c.remember();
    form.reset();
    await start(c, keysAreRoot);
  } catch (err) {
    const { title, detail } = explain(err);
    showLogin(`${title} ${detail}`);
  } finally {
    button.disabled = false;
  }
});

$('#logout').addEventListener('click', () => {
  forget();
  client = null;
  root = false;
  location.hash = '';
  showLogin();
});

$('#confirm').addEventListener('click', (e) => {
  const answer = e.target.closest('[data-answer]');
  if (answer) $('#confirm').close(answer.dataset.answer);
});

window.addEventListener('hashchange', () => {
  if (!client) return;
  route().then(() => $('#main').focus({ preventScroll: true }));
});

// Browsers sign (Web Crypto) only on HTTPS or localhost: say so instead of failing obscurely.
const INSECURE = !window.isSecureContext
  ? `This page is on plain HTTP from another host, where browsers do not offer the signing the console needs. Open it over HTTPS (set OBJELITH_TLS_CERT and OBJELITH_TLS_KEY), or through a tunnel to localhost: ssh -L 9001:localhost:9001 ${location.hostname}, then http://localhost:9001/_console/.`
  : null;
// Single sign-on comes back with temporary keys, or why it failed, in the fragment, which the
// server never sees; it leaves the address bar and history at once.
const sso = new URLSearchParams(location.hash.slice(1));
const ssoError = sso.get('sso-error');
let keys = saved();
if (sso.has('sso') || ssoError) {
  history.replaceState(null, '', location.pathname);
  if (sso.has('sso')) {
    const k = JSON.parse(atob(sso.get('sso').replace(/-/g, '+').replace(/_/g, '/')));
    keys = { ...k, region: 'us-east-1' };
    new Client(keys).remember();
  }
}
fetch('/_console/oidc.json', { cache: 'no-store' })
  .then((r) => (r.ok ? r.json() : { enabled: false }))
  .then((o) => ($('#sso').hidden = !o.enabled || Boolean(INSECURE)))
  .catch(() => {});
if (INSECURE) {
  showLogin(INSECURE);
  $('#login-form [type=submit]').disabled = true;
} else if (ssoError) showLogin(`Single sign-on failed: ${ssoError}`);
else if (keys) start(new Client(keys)).catch((e) => showLogin(`${explain(e).title} ${explain(e).detail}`));
else showLogin();
