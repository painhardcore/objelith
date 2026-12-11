import { ArrowDownIcon, ArrowUpIcon } from 'lucide-react'
import { useState } from 'react'
import { TableHead } from '@/components/ui/table'
import { cn } from '@/lib/utils'

export type SortState<K extends string> = { key: K; desc: boolean }

export function useSort<K extends string>(initial: K) {
  const [sort, setSort] = useState<SortState<K>>({ key: initial, desc: false })
  const toggle = (key: K) => setSort((s) => ({ key, desc: s.key === key ? !s.desc : false }))
  return [sort, toggle] as const
}

export function sorted<T, K extends string>(rows: T[], sort: SortState<K>, value: (row: T, key: K) => string | number) {
  const dir = sort.desc ? -1 : 1
  return [...rows].sort((a, b) => {
    const [x, y] = [value(a, sort.key), value(b, sort.key)]
    return (typeof x === 'number' && typeof y === 'number' ? x - y : String(x).localeCompare(String(y), undefined, { numeric: true })) * dir
  })
}

export function SortHead<K extends string>({ k, sort, toggle, children, className }: { k: K; sort: SortState<K>; toggle: (k: K) => void; children: React.ReactNode; className?: string }) {
  const active = sort.key === k
  const Icon = sort.desc ? ArrowDownIcon : ArrowUpIcon
  return (
    <TableHead className={className} aria-sort={active ? (sort.desc ? 'descending' : 'ascending') : 'none'}>
      <button type="button" onClick={() => toggle(k)} className={cn('inline-flex items-center gap-1 hover:text-foreground', className?.includes('text-right') && 'flex-row-reverse')}>
        {children}
        <Icon aria-hidden="true" className={cn('size-3.5', !active && 'invisible')} />
      </button>
    </TableHead>
  )
}
