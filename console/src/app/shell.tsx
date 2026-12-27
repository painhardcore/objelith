import { Fragment, Suspense, createElement, lazy, useDeferredValue, useEffect, useRef, useState, type ComponentType } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { Link, Redirect, Route, Switch, useLocation } from 'wouter'
import { ActivityIcon, ChartLineIcon, EyeIcon, ChevronsUpDownIcon, DatabaseIcon, FileClockIcon, GaugeIcon, HardDriveIcon, HeartPulseIcon, KeyRoundIcon, ListChecksIcon, ListOrderedIcon, LogOutIcon, MonitorIcon, MoonIcon, PlusIcon, ScrollTextIcon, SearchIcon, SettingsIcon, SlidersHorizontalIcon, SunIcon, UsersIcon } from 'lucide-react'
import { Breadcrumb, BreadcrumbItem, BreadcrumbLink, BreadcrumbList, BreadcrumbPage, BreadcrumbSeparator } from '@/components/ui/breadcrumb'
import { Button } from '@/components/ui/button'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '@/components/ui/dialog'
import { Input } from '@/components/ui/input'
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuGroup,
  DropdownMenuLabel,
  DropdownMenuRadioGroup,
  DropdownMenuRadioItem,
  DropdownMenuSeparator,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu'
import { Kbd, KbdGroup } from '@/components/ui/kbd'
import {
  Sidebar,
  SidebarContent,
  SidebarFooter,
  SidebarGroup,
  SidebarGroupLabel,
  SidebarHeader,
  SidebarInset,
  SidebarMenu,
  SidebarMenuButton,
  SidebarMenuItem,
  SidebarProvider,
  SidebarRail,
  SidebarTrigger,
} from '@/components/ui/sidebar'
import { Skeleton } from '@/components/ui/skeleton'
import { Mark } from '@/components/mark'
import { Palette, type Command } from '@/components/palette'
import { UploadsPanel } from '@/components/uploads-panel'
import { CreateBucket } from '@/components/create-bucket'
import { BUCKET_TABS, bucketHref, bucketTabs, folders, manageHref, parseBucketPath, parseManagePath } from '@/lib/paths'
import { useMay } from '@/lib/may'
import { useSession } from '@/lib/session'
import { saved } from '@/lib/api'
import { notify, useAction } from '@/lib/feedback'
import { setTheme, useTheme, type Theme } from '@/lib/theme'

const preloads: (() => Promise<unknown>)[] = []
let pagesShown = 0

// A page whose code loads on first use, or earlier through `preloads`. Once loaded it renders
// directly: React.lazy suspends on first render even for a loaded module, and a suspended page
// is revealed no sooner than 300 ms later.
function page<P extends object>(load: () => Promise<{ default: ComponentType<P> }>) {
  let loaded: ComponentType<P> | null = null
  const preload = () =>
    load().then((m) => {
      loaded = m.default
      return m
    })
  preloads.push(preload)
  const Lazy = lazy(preload)
  function Page(props: P) {
    useEffect(() => {
      pagesShown++
    }, [])
    return createElement(loaded ?? Lazy, props)
  }
  return Object.assign(Page, { preload })
}

const Overview = page(() => import('@/pages/overview'))
const Buckets = page(() => import('@/pages/buckets'))
// The pages signing in lands on, root's and other users': loaded while signing in, so the first
// page shows without the fallback. A failure is reported when the page is opened.
export const preloadHome = () => Promise.all([Overview.preload(), Buckets.preload()]).catch(() => undefined)
const Browse = page(() => import('@/pages/browse'))
const Pools = page(() => import('@/pages/pools'))
const Access = page(() => import('@/pages/access'))
const Bucket = page(() => import('@/pages/bucket'))
const Queue = page(() => import('@/pages/queue'))
const Jobs = page(() => import('@/pages/jobs'))
const Trace = page(() => import('@/pages/trace'))
const Watch = page(() => import('@/pages/watch'))
const Metrics = page(() => import('@/pages/metrics'))
const Health = page(() => import('@/pages/health'))
const Logs = page(() => import('@/pages/logs'))
const Audit = page(() => import('@/pages/audit'))
const ServerSettings = page(() => import('@/pages/server'))

const NAV = [
  { href: '/overview', label: 'Overview', icon: GaugeIcon, admin: true, group: 'Storage' },
  { href: '/buckets', label: 'Buckets', icon: DatabaseIcon, admin: false, group: 'Storage' },
  { href: '/pools', label: 'Pools', icon: HardDriveIcon, admin: true, group: 'Storage' },
  { href: '/jobs', label: 'Batch jobs', icon: ListChecksIcon, admin: true, group: 'Storage' },
  { href: '/access', label: 'Access', icon: UsersIcon, admin: true, group: 'Identity' },
  { href: '/health', label: 'Health', icon: HeartPulseIcon, admin: true, group: 'Monitoring' },
  { href: '/metrics', label: 'Metrics', icon: ChartLineIcon, admin: true, group: 'Monitoring' },
  { href: '/trace', label: 'Trace', icon: ActivityIcon, admin: true, group: 'Monitoring' },
  { href: '/watch', label: 'Watch', icon: EyeIcon, admin: true, group: 'Monitoring' },
  { href: '/audit', label: 'Audit', icon: FileClockIcon, admin: true, group: 'Monitoring' },
  { href: '/logs', label: 'Logs', icon: ScrollTextIcon, admin: true, group: 'Monitoring' },
  { href: '/queue', label: 'Queue', icon: ListOrderedIcon, admin: true, group: 'Monitoring' },
  { href: '/settings', label: 'Configuration', icon: SlidersHorizontalIcon, admin: true, group: 'Server' },
]

const bucketOf = (path: string) => (path.startsWith('/buckets/') ? parseBucketPath(path).bucket : path.startsWith('/manage/') ? parseManagePath(path).bucket : null)

const THEMES: { value: Theme; label: string; icon: typeof SunIcon }[] = [
  { value: 'system', label: 'System', icon: MonitorIcon },
  { value: 'light', label: 'Light', icon: SunIcon },
  { value: 'dark', label: 'Dark', icon: MoonIcon },
]

function useBucketNames() {
  const { client } = useSession()
  return useQuery({ queryKey: ['buckets'], queryFn: () => client.buckets(), retry: false }).data ?? []
}

function Crumbs() {
  const [path] = useLocation()
  const page = NAV.find((n) => path === n.href || path.startsWith(n.href + '/'))
  const { bucket, prefix } = path.startsWith('/buckets/') ? parseBucketPath(path) : { bucket: '', prefix: '' }
  const managed = path.startsWith('/manage/') ? parseManagePath(path) : null
  const trail = managed
    ? [
        { label: 'Buckets', href: '/buckets' },
        { label: managed.bucket, href: bucketHref(managed.bucket) },
        { label: BUCKET_TABS.find(([t]) => t === managed.tab)![1], href: path },
      ]
    : bucket
    ? [
        { label: 'Buckets', href: '/buckets' },
        { label: bucket, href: bucketHref(bucket) },
        ...folders(prefix).map((f) => ({ label: f.label, href: bucketHref(bucket, f.prefix) })),
      ]
    : page
      ? [{ label: page.label, href: page.href }]
      : []
  return (
    <Breadcrumb className="min-w-0">
      <BreadcrumbList className="flex-nowrap">
        {trail.map((c, i) => (
          <Fragment key={c.href}>
            {i > 0 && <BreadcrumbSeparator />}
            <BreadcrumbItem className="min-w-0">
              {i === trail.length - 1 ? (
                <BreadcrumbPage className="truncate">{c.label}</BreadcrumbPage>
              ) : (
                <BreadcrumbLink render={<Link href={c.href} />} className="truncate">
                  {c.label}
                </BreadcrumbLink>
              )}
            </BreadcrumbItem>
          </Fragment>
        ))}
      </BreadcrumbList>
    </Breadcrumb>
  )
}

function useCommands(onCreate: () => void): Command[] {
  const { root, signOut } = useSession()
  const [path, navigate] = useLocation()
  const buckets = useBucketNames()
  const may = useMay()
  const here = bucketOf(path)
  return [
    ...NAV.filter((n) => root || !n.admin).map((n) => ({ id: n.href, group: 'Pages', label: n.label, icon: n.icon, run: () => navigate(n.href) })),
    ...(here ? bucketTabs(root).map(([t, l]) => ({ id: `tab-${t}`, group: here, label: `${here}: ${l}`, icon: SettingsIcon, run: () => navigate(manageHref(here, t)) })) : []),
    ...buckets.map((b) => ({ id: `b-${b.name}`, group: 'Buckets', label: b.name, icon: DatabaseIcon, run: () => navigate(bucketHref(b.name)) })),
    ...(may('s3:CreateBucket') ? [{ id: 'create', group: 'Actions', label: 'Create bucket', icon: PlusIcon, run: onCreate }] : []),
    ...THEMES.map((t) => ({ id: `theme-${t.value}`, group: 'Actions', label: `Theme: ${t.label}`, icon: t.icon, run: () => setTheme(t.value) })),
    { id: 'signout', group: 'Actions', label: 'Sign out', icon: LogOutIcon, run: signOut },
  ]
}

// A user other than root gives the key it signed in with a new secret, which the console then
// signs with; shown once, for the user's other clients.
function NewSecret({ onClose }: { onClose: () => void }) {
  const { client } = useSession()
  const [made, setMade] = useState<string | null>(null)
  const renew = useAction(() => client.admin<{ secret_key: string }>('POST', 'me/secret'), {})
  return (
    <Dialog open onOpenChange={(o) => !o && onClose()}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>New secret key</DialogTitle>
          <DialogDescription>
            {made ? 'Use it in your other S3 clients now. It is not shown again.' : `The current secret of ${client.credentials.accessKey} stops working at once, in every client that uses it. This console switches to the new one.`}
          </DialogDescription>
        </DialogHeader>
        {made ? <Input readOnly aria-label="New secret key" value={made} className="font-mono" onFocus={(e) => e.target.select()} /> : null}
        <DialogFooter>
          {made ? (
            <Button onClick={() => navigator.clipboard.writeText(made).then(() => notify.ok('Secret key copied.'))}>Copy secret key</Button>
          ) : (
            <Button
              variant="destructive"
              disabled={renew.isPending}
              onClick={() =>
                renew.mutate(undefined, {
                  onSuccess: ({ secret_key }) => {
                    client.credentials = { ...client.credentials, secretKey: secret_key }
                    if (saved()) client.remember()
                    setMade(secret_key)
                  },
                })
              }
            >
              Make a new secret
            </Button>
          )}
        </DialogFooter>
      </DialogContent>
    </Dialog>
  )
}

function UserMenu() {
  const { client, root, signOut } = useSession()
  const [renewing, setRenewing] = useState(false)
  const theme = useTheme()
  const who = root ? client.credentials.accessKey : (client.credentials.user ?? client.credentials.accessKey)
  return (
    <>
    {renewing && <NewSecret onClose={() => setRenewing(false)} />}
    <DropdownMenu>
      <DropdownMenuTrigger render={<SidebarMenuButton size="lg" />}>
        <span className="flex size-8 shrink-0 items-center justify-center rounded-md bg-sidebar-accent font-heading font-semibold uppercase">{who.slice(0, 1)}</span>
        <span className="flex min-w-0 flex-col text-left leading-tight">
          <span className="truncate font-medium">{who}</span>
          <span className="truncate text-xs text-muted-foreground">{root ? 'Root' : 'User'} on {location.host}</span>
        </span>
        <ChevronsUpDownIcon className="ml-auto" />
      </DropdownMenuTrigger>
      <DropdownMenuContent side="top" align="start" className="min-w-56">
        <DropdownMenuGroup>
          <DropdownMenuLabel>Theme</DropdownMenuLabel>
          <DropdownMenuRadioGroup value={theme} onValueChange={(v) => setTheme(v as Theme)}>
            {THEMES.map((t) => (
              <DropdownMenuRadioItem key={t.value} value={t.value}>
                <t.icon />
                {t.label}
              </DropdownMenuRadioItem>
            ))}
          </DropdownMenuRadioGroup>
        </DropdownMenuGroup>
        <DropdownMenuSeparator />
        <DropdownMenuGroup>
          {!root && !client.credentials.sessionToken && (
            <DropdownMenuItem onClick={() => setRenewing(true)}>
              <KeyRoundIcon />
              New secret key
            </DropdownMenuItem>
          )}
          <DropdownMenuItem onClick={signOut}>
            <LogOutIcon />
            Sign out
          </DropdownMenuItem>
        </DropdownMenuGroup>
      </DropdownMenuContent>
    </DropdownMenu>
    </>
  )
}

function Nav() {
  const { root } = useSession()
  const [path] = useLocation()
  const buckets = useBucketNames()
  const current = bucketOf(path)
  const shown = NAV.filter((n) => root || !n.admin)
  const groups = [...new Set(shown.map((n) => n.group))]
  return (
    <SidebarContent>
      {groups.map((g) => (
        <SidebarGroup key={g} className="py-1">
          {/* On short screens the groups are told apart by space alone, leaving room for buckets. */}
          {root && <SidebarGroupLabel className="[@media(max-height:900px)]:hidden">{g}</SidebarGroupLabel>}
          <SidebarMenu>
            {shown
              .filter((n) => n.group === g)
              .map((n) => (
                <SidebarMenuItem key={n.href}>
                  <SidebarMenuButton render={<Link href={n.href} />} isActive={path === n.href} tooltip={n.label} className="[@media(max-height:900px)]:h-7">
                    <n.icon />
                    <span>{n.label}</span>
                  </SidebarMenuButton>
                </SidebarMenuItem>
              ))}
          </SidebarMenu>
        </SidebarGroup>
      ))}
      {buckets.length > 0 && (
        <SidebarGroup className="group-data-[collapsible=icon]:hidden">
          <SidebarGroupLabel>Buckets</SidebarGroupLabel>
          <SidebarMenu>
            {buckets.slice(0, 30).map((b) => (
              <SidebarMenuItem key={b.name}>
                <SidebarMenuButton render={<Link href={bucketHref(b.name)} />} isActive={current === b.name} size="sm">
                  <span className="truncate">{b.name}</span>
                </SidebarMenuButton>
              </SidebarMenuItem>
            ))}
          </SidebarMenu>
        </SidebarGroup>
      )}
    </SidebarContent>
  )
}

// Routes render from a deferred location: a page whose code is still loading leaves the current
// one on screen until it is ready, rather than showing the fallback, which React keeps up for
// at least 300 ms.
function Routes() {
  const { root } = useSession()
  const [now] = useLocation()
  const path = useDeferredValue(now)
  const home = root ? '/overview' : '/buckets'
  return (
    <Switch location={path}>
      <Route path="/overview">{root ? <Overview /> : <Redirect to={home} />}</Route>
      <Route path="/buckets">
        <Buckets />
      </Route>
      <Route path="/buckets/*">{() => {
        const { bucket, prefix } = parseBucketPath(path)
        return <Browse key={bucket} bucket={bucket} prefix={prefix} />
      }}</Route>
      <Route path="/manage/*">{() => {
        const { bucket, tab } = parseManagePath(path)
        return <Bucket key={bucket} bucket={bucket} tab={tab} />
      }}</Route>
      <Route path="/pools">{root ? <Pools /> : <Redirect to={home} />}</Route>
      <Route path="/access">{root ? <Access /> : <Redirect to={home} />}</Route>
      <Route path="/audit">{root ? <Audit /> : <Redirect to={home} />}</Route>
      <Route path="/logs">{root ? <Logs /> : <Redirect to={home} />}</Route>
      <Route path="/queue">{root ? <Queue /> : <Redirect to={home} />}</Route>
      <Route path="/jobs">{root ? <Jobs /> : <Redirect to={home} />}</Route>
      <Route path="/trace">{root ? <Trace /> : <Redirect to={home} />}</Route>
      <Route path="/watch">{root ? <Watch /> : <Redirect to={home} />}</Route>
      <Route path="/health">{root ? <Health /> : <Redirect to={home} />}</Route>
      <Route path="/metrics">{root ? <Metrics /> : <Redirect to={home} />}</Route>
      <Route path="/settings">{root ? <ServerSettings /> : <Redirect to={home} />}</Route>
      <Route>
        <Redirect to={home} replace />
      </Route>
    </Switch>
  )
}

export function Shell() {
  const [palette, setPalette] = useState(false)
  const [creating, setCreating] = useState(false)
  const [path] = useLocation()
  const commands = useCommands(() => setCreating(true))

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key.toLowerCase() === 'k' && (e.metaKey || e.ctrlKey)) {
        e.preventDefault()
        setPalette((o) => !o)
      }
    }
    addEventListener('keydown', onKey)
    return () => removeEventListener('keydown', onKey)
  }, [])

  // Once the first page is shown and its requests have been quiet for 500 ms, or after 3 s if it
  // keeps streaming, every other page's code loads in the background: it neither competes with
  // that page's data nor delays the next click. A failure is reported when that page is opened,
  // as browsers keep a failed import's error.
  const qc = useQueryClient()
  useEffect(() => {
    const since = Date.now()
    let quiet = 0
    const t = setInterval(() => {
      quiet = pagesShown > 0 && qc.isFetching() === 0 ? quiet + 1 : 0
      if (quiet < 2 && Date.now() - since < 3000) return
      clearInterval(t)
      preloads.forEach((p) => p().catch(() => undefined))
    }, 250)
    return () => clearInterval(t)
  }, [qc])

  // Moving to another page moves focus to its content; a fresh load leaves focus at the start, so
  // Tab reaches the skip link first.
  const navigated = useRef(false)
  useEffect(() => {
    const name = bucketOf(path) ?? NAV.find((n) => n.href === path)?.label ?? 'Console'
    document.title = `${name} · objelith`
    if (navigated.current) document.getElementById('main')?.focus({ preventScroll: true })
    navigated.current = true
    scrollTo(0, 0)
  }, [path])

  return (
    <SidebarProvider>
      <Button variant="outline" className="sr-only z-50 focus-visible:not-sr-only focus-visible:fixed focus-visible:top-2 focus-visible:left-2" onClick={() => document.getElementById('main')?.focus()}>
        Skip to content
      </Button>
      <Sidebar collapsible="icon">
        <SidebarHeader>
          <SidebarMenu>
            <SidebarMenuItem>
              <SidebarMenuButton size="lg" render={<Link href="/" />}>
                <Mark className="size-7 shrink-0 text-foreground" />
                <span className="font-heading text-lg font-semibold tracking-tight">objelith</span>
              </SidebarMenuButton>
            </SidebarMenuItem>
          </SidebarMenu>
        </SidebarHeader>
        <Nav />
        <SidebarFooter>
          <SidebarMenu>
            <SidebarMenuItem>
              <UserMenu />
            </SidebarMenuItem>
          </SidebarMenu>
        </SidebarFooter>
        <SidebarRail />
      </Sidebar>
      <SidebarInset className="min-w-0">
        <header className="sticky top-0 z-20 flex h-12 shrink-0 items-center gap-2 border-b bg-background/90 px-3 backdrop-blur">
          <SidebarTrigger />
          <Crumbs />
          <Button variant="outline" className="ml-auto w-auto gap-2 text-muted-foreground sm:w-56 sm:justify-start" onClick={() => setPalette(true)}>
            <SearchIcon data-icon="inline-start" />
            <span className="hidden sm:inline">Go to…</span>
            <KbdGroup className="ml-auto hidden sm:inline-flex">
              <Kbd>{navigator.platform.startsWith('Mac') ? '⌘' : 'Ctrl'}</Kbd>
              <Kbd>K</Kbd>
            </KbdGroup>
          </Button>
        </header>
        <main id="main" tabIndex={-1} className="min-w-0 flex-1 outline-none">
          <Suspense
            fallback={
              <div className="flex max-w-6xl flex-col gap-4 p-8">
                <Skeleton className="h-9 w-48" />
                <Skeleton className="h-64 w-full" />
              </div>
            }
          >
            <Routes />
          </Suspense>
        </main>
      </SidebarInset>
      <Palette open={palette} onOpenChange={setPalette} commands={commands} />
      <CreateBucket open={creating} onOpenChange={setCreating} />
      <UploadsPanel />
    </SidebarProvider>
  )
}
