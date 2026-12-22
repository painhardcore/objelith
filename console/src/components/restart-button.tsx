import { useQueryClient } from '@tanstack/react-query'
import { RotateCwIcon } from 'lucide-react'
import { Button } from '@/components/ui/button'
import type { Cluster } from '@/lib/api'
import { health, useClusterState } from '@/lib/cluster'
import { useAction, useConfirm } from '@/lib/feedback'
import { host } from '@/lib/format'
import { useSession } from '@/lib/session'

export function RestartButton({ node }: { node?: string }) {
  const { client } = useSession()
  const confirm = useConfirm()
  const qc = useQueryClient()
  const { data } = useClusterState(10000)
  const name = node ? host(node) : 'this node'
  const started = async () => {
    const c = await client.admin<Cluster>('GET', 'cluster')
    return node ? c.nodes.find((n) => n.node === node)?.status?.started : c.status.started
  }
  const restart = useAction(
    async () => {
      const before = await started()
      if (!before) throw new Error(`${name} does not answer.`)
      await client.admin('POST', node ? `nodes/${host(node)}/restart` : 'restart')
      for (let i = 0; i < 120; i++) {
        await new Promise((r) => setTimeout(r, 500))
        const now = await started().catch(() => null)
        if (now && now !== before) return
      }
      throw new Error('The node did not come back within a minute. Check its logs.')
    },
    { done: () => (node ? `${name} restarted.` : 'Restarted.') },
  )
  return (
    <Button
      variant="outline"
      size="sm"
      aria-label={`Restart ${name}`}
      disabled={restart.isPending || !data}
      onClick={async () => {
        const others = data!.cluster.nodes.length ? ' The other nodes go on serving.' : ''
        const risk = health(data!.pools, data!.cluster).level === 'ok' ? '' : ' The cluster is already short of a disk or a leader, so this may stop writes until the node is back.'
        const detail = `It stops, then starts from the binary now at its path. Requests in progress get 5 seconds to finish, and it is back a few seconds later.${others}${risk}`
        if (await confirm({ title: `Restart ${name}?`, detail, action: 'Restart' })) restart.mutate(undefined, { onSettled: () => qc.invalidateQueries() })
      }}
    >
      <RotateCwIcon data-icon="inline-start" className={restart.isPending ? 'animate-spin' : undefined} />
      {restart.isPending ? 'Restarting…' : 'Restart'}
    </Button>
  )
}
