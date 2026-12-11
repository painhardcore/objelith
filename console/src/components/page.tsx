import type { ReactNode } from 'react'

export function PageHeader({ title, lead, actions }: { title: ReactNode; lead?: ReactNode; actions?: ReactNode }) {
  return (
    <header className="flex flex-wrap items-end justify-between gap-4">
      <div className="flex min-w-0 flex-col gap-1">
        <h1 className="truncate text-3xl font-semibold tracking-tight">{title}</h1>
        {lead && <p className="max-w-[72ch] text-muted-foreground">{lead}</p>}
      </div>
      {actions && <div className="flex items-center gap-2">{actions}</div>}
    </header>
  )
}

export function Page({ children, wide = false }: { children: ReactNode; wide?: boolean }) {
  return <div className={`flex w-full flex-col gap-8 p-4 md:p-8 ${wide ? '' : 'max-w-6xl'}`}>{children}</div>
}
