import { useState, type ComponentType } from 'react'
import { SearchIcon } from 'lucide-react'
import { Dialog, DialogContent, DialogDescription, DialogTitle } from '@/components/ui/dialog'
import { cn } from '@/lib/utils'

export type Command = { id: string; group: string; label: string; icon: ComponentType<{ className?: string }>; run: () => void }

const matches = (c: Command, words: string[]) => words.every((w) => `${c.group} ${c.label}`.toLowerCase().includes(w))

export function Palette({ open, onOpenChange, commands }: { open: boolean; onOpenChange: (o: boolean) => void; commands: Command[] }) {
  const [query, setQuery] = useState('')
  const [active, setActive] = useState(0)
  const words = query.toLowerCase().split(/\s+/).filter(Boolean)
  const shown = commands.filter((c) => matches(c, words))
  const at = Math.min(active, shown.length - 1)
  const close = (o: boolean) => {
    onOpenChange(o)
    if (!o) setQuery('')
  }
  const run = (c: Command | undefined) => {
    if (!c) return
    close(false)
    c.run()
  }

  return (
    <Dialog open={open} onOpenChange={close}>
      <DialogContent showCloseButton={false} className="top-[20%] translate-y-0 gap-0 overflow-hidden p-0 sm:max-w-lg">
        <DialogTitle className="sr-only">Go to or do</DialogTitle>
        <DialogDescription className="sr-only">Type to filter pages, buckets and actions; Enter runs the highlighted one.</DialogDescription>
        <div className="flex items-center gap-2 border-b px-3">
          <SearchIcon className="size-4 text-muted-foreground" />
          <input
            autoFocus
            role="combobox"
            aria-expanded="true"
            aria-controls="palette-list"
            aria-activedescendant={shown[at] ? `cmd-${shown[at].id}` : undefined}
            placeholder="Type a page, a bucket or an action…"
            className="h-11 flex-1 bg-transparent text-sm outline-none placeholder:text-muted-foreground"
            value={query}
            onChange={(e) => {
              setQuery(e.target.value)
              setActive(0)
            }}
            onKeyDown={(e) => {
              if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
                e.preventDefault()
                const step = e.key === 'ArrowDown' ? 1 : -1
                setActive((at + step + shown.length) % Math.max(shown.length, 1))
              } else if (e.key === 'Enter') {
                e.preventDefault()
                run(shown[at])
              }
            }}
          />
        </div>
        <ul id="palette-list" role="listbox" aria-label="Results" className="max-h-80 overflow-y-auto p-1">
          {shown.map((c, i) => (
            <li key={c.id}>
              {(i === 0 || shown[i - 1]!.group !== c.group) && <p className="px-2 pt-2 pb-1 text-xs text-muted-foreground">{c.group}</p>}
              <div
                id={`cmd-${c.id}`}
                role="option"
                aria-selected={i === at}
                className={cn('flex cursor-default items-center gap-2 rounded-md px-2 py-1.5 text-sm [&_svg]:size-4 [&_svg]:text-muted-foreground', i === at && 'bg-accent text-accent-foreground')}
                onPointerMove={() => i !== at && setActive(i)}
                onClick={() => run(c)}
              >
                <c.icon />
                <span className="truncate">{c.label}</span>
              </div>
            </li>
          ))}
          {!shown.length && <li className="px-2 py-6 text-center text-sm text-muted-foreground">Nothing matches.</li>}
        </ul>
      </DialogContent>
    </Dialog>
  )
}
