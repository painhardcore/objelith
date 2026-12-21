import { useQuery } from '@tanstack/react-query'
import type { Cluster, Disk, Pool } from './api'
import { host, plural } from './format'
import { useSession } from './session'

export const writeQuorum = (p: Pool) => p.data_shards + (p.data_shards === p.parity_shards ? 1 : 0)

export const ALL_NODES = 'all'
export const THIS_NODE = ''

export const adminPath = (node: string, path: string) => (node === THIS_NODE ? path : `nodes/${host(node)}/${path}`)

export type Level = 'ok' | 'warn' | 'fault'

export function health(pools: Pool[], cluster: Cluster): { level: Level; label: string; text: string } {
  if (cluster.nodes.length && !cluster.leads && !cluster.leader) {
    return { level: 'fault', label: 'No leader', text: 'No node leads the cluster. Writes and bucket changes wait until a majority elects one.' }
  }
  const total = pools.reduce((t, p) => t + p.disks.length, 0)
  const offline = pools.reduce((t, p) => t + p.disks.length - p.online, 0)
  const stopped = pools.find((p) => p.online < writeQuorum(p))
  if (stopped) {
    return { level: 'fault', label: 'Writes stopped', text: `Pool ${stopped.pool} has ${stopped.online} of ${stopped.disks.length} disks online; writes need ${writeQuorum(stopped)}.` }
  }
  if (offline) {
    const room = Math.min(...pools.map((p) => p.online - writeQuorum(p)))
    return {
      level: 'warn',
      label: 'Degraded',
      text: `${plural(offline, 'disk')} of ${total} offline. ${room === 0 ? 'One more failure stops writes.' : `${plural(room, 'more disk')} can fail before writes stop.`}`,
    }
  }
  return { level: 'ok', label: 'Healthy', text: `All ${plural(total, 'disk')} online${pools.length > 1 ? ` across ${pools.length} pools` : ''}.` }
}

export function useClusterState(every: number) {
  const { client } = useSession()
  return useQuery({
    queryKey: ['cluster'],
    queryFn: async () => {
      const [pools, cluster] = await Promise.all([client.admin<Pool[]>('GET', 'pools'), client.admin<Cluster>('GET', 'cluster')])
      return { pools, cluster, diskInfo: new Map(cluster.disks.map((d) => [d.disk, d])), at: Date.now() }
    },
    refetchInterval: every,
  })
}

export const poolDisks = (p: Pool, info: Map<string, Disk>): Disk[] =>
  p.disks.map((d) => info.get(d) ?? { disk: d, online: true, node: null, pool: p.pool, free_bytes: null, total_bytes: null, error: null })
