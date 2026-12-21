import { NativeSelect } from '@/components/kit'
import { ALL_NODES, THIS_NODE, useClusterState } from '@/lib/cluster'
import { host } from '@/lib/format'

export function NodePicker({ value, onChange, allowAll, disabled }: { value: string; onChange: (node: string) => void; allowAll?: boolean; disabled?: boolean }) {
  const nodes = useClusterState(10000).data?.cluster.nodes ?? []
  if (!nodes.length) return null
  return (
    <NativeSelect aria-label="Node" value={value} disabled={disabled} onChange={(e) => onChange(e.target.value)}>
      {allowAll && <option value={ALL_NODES}>All nodes</option>}
      <option value={THIS_NODE}>This node</option>
      {nodes.map((n) => (
        <option key={n.node} value={n.node} disabled={!n.status}>
          {host(n.node)}
        </option>
      ))}
    </NativeSelect>
  )
}

export function MissingNodes({ nodes }: { nodes: string[] }) {
  if (!nodes.length) return null
  return (
    <p role="status" className="text-sm text-warn">
      Without {nodes.map(host).join(', ')}: down, or running an older version.
    </p>
  )
}
