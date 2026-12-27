import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { CopyIcon, EllipsisIcon, KeyRoundIcon, PlusIcon, ShieldIcon, Trash2Icon, UserCheckIcon, UserXIcon, WandSparklesIcon } from 'lucide-react'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Checkbox } from '@/components/ui/checkbox'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '@/components/ui/dialog'
import { DropdownMenu, DropdownMenuContent, DropdownMenuGroup, DropdownMenuItem, DropdownMenuSeparator, DropdownMenuTrigger } from '@/components/ui/dropdown-menu'
import { Field, FieldDescription, FieldError, FieldGroup, FieldLabel, FieldLegend, FieldSet } from '@/components/ui/field'
import { Input } from '@/components/ui/input'
import { InputGroup, InputGroupAddon, InputGroupButton, InputGroupInput } from '@/components/ui/input-group'
import { Skeleton } from '@/components/ui/skeleton'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs'
import { Textarea } from '@/components/ui/textarea'
import { Page, PageHeader } from '@/components/page'
import { Problem } from '@/components/problem'
import { NativeSelect } from '@/components/kit'
import { Search } from '@/components/search'
import type { AccessKey, Group, Limits, Policy, User } from '@/lib/api'
import { notify, useAction, useConfirm } from '@/lib/feedback'
import { useSession } from '@/lib/session'
import { RateDialog } from '@/components/rate'
import { date, plural, rateText } from '@/lib/format'

const copy = (text: string, what: string) => navigator.clipboard.writeText(text).then(() => notify.ok(`${what} copied.`), notify.error)

function newSecret() {
  const b = crypto.getRandomValues(new Uint8Array(30))
  return btoa(String.fromCharCode(...b)).replace(/[+/=]/g, '')
}

function KeyPair({ access, secret }: { access: string; secret: string }) {
  return (
    <FieldGroup>
      {(
        [
          ['Access key', access],
          ['Secret key', secret],
        ] as const
      ).map(([label, v]) => (
        <Field key={label}>
          <FieldLabel>{label}</FieldLabel>
          <InputGroup>
            <InputGroupInput readOnly value={v} className="font-mono" aria-label={label} />
            <InputGroupAddon align="inline-end">
              <InputGroupButton aria-label={`Copy ${label.toLowerCase()}`} onClick={() => copy(v, label)}>
                <CopyIcon />
              </InputGroupButton>
            </InputGroupAddon>
          </InputGroup>
        </Field>
      ))}
    </FieldGroup>
  )
}

function Checks({ legend, hint, ids, value, onChange }: { legend: string; hint?: string; ids: string[]; value: string[]; onChange: (v: string[]) => void }) {
  return (
    <FieldSet>
      <FieldLegend variant="label">{legend}</FieldLegend>
      {hint && <FieldDescription>{hint}</FieldDescription>}
      <div className="grid max-h-56 gap-2 overflow-y-auto sm:grid-cols-2">
        {ids.map((n) => (
          <Field key={n} orientation="horizontal">
            <Checkbox id={`${legend}-${n}`} checked={value.includes(n)} onCheckedChange={(on) => onChange(on ? [...value, n] : value.filter((x) => x !== n))} />
            <FieldLabel htmlFor={`${legend}-${n}`} className="font-normal">
              {n}
            </FieldLabel>
          </Field>
        ))}
      </div>
    </FieldSet>
  )
}

function PolicyChecks({ names, value, onChange }: { names: string[]; value: string[]; onChange: (v: string[]) => void }) {
  return <Checks legend="Policies" hint="None, and in no group with any: the user gets its own buckets, like an AWS account." ids={names} value={value} onChange={onChange} />
}

function AddUser({ names, onClose }: { names: string[]; onClose: () => void }) {
  const { client } = useSession()
  const [form, setForm] = useState({ id: '', email: '', access: '', secret: newSecret() })
  const [policies, setPolicies] = useState<string[]>([])
  const [made, setMade] = useState(false)
  const add = useAction(
    () =>
      client.admin('PUT', `users/${encodeURIComponent(form.id)}`, {
        access_key: form.access,
        secret_key: form.secret,
        policies,
        create: true,
        ...(form.email ? { email: form.email } : {}),
      }),
    { done: () => `Added user ${form.id}.`, invalidate: [['users']] },
  )
  const set = (k: keyof typeof form) => (e: React.ChangeEvent<HTMLInputElement>) => setForm((f) => ({ ...f, [k]: e.target.value }))
  const idBad = form.id !== '' && !/^[A-Za-z0-9._@-]{1,64}$/.test(form.id)

  return (
    <Dialog open onOpenChange={(o) => !o && onClose()}>
      <DialogContent className="sm:max-w-lg">
        {made ? (
          <>
            <DialogHeader>
              <DialogTitle>Keys for {form.id}</DialogTitle>
              <DialogDescription>Give these to the user now. The secret key is not shown again.</DialogDescription>
            </DialogHeader>
            <KeyPair access={form.access} secret={form.secret} />
            <DialogFooter>
              <Button onClick={onClose}>Done</Button>
            </DialogFooter>
          </>
        ) : (
          <form
            className="flex flex-col gap-6"
            onSubmit={(e) => {
              e.preventDefault()
              add.mutate(undefined, { onSuccess: () => setMade(true) })
            }}
          >
            <DialogHeader>
              <DialogTitle>Add user</DialogTitle>
              <DialogDescription>Users sign requests with their keys; policies decide what they may do.</DialogDescription>
            </DialogHeader>
            <FieldGroup>
              <div className="grid gap-4 sm:grid-cols-2">
                <Field data-invalid={idBad || undefined}>
                  <FieldLabel htmlFor="user-id">User ID</FieldLabel>
                  <Input id="user-id" autoFocus required spellCheck={false} value={form.id} onChange={set('id')} aria-invalid={idBad} />
                  {idBad && <FieldError>Letters, digits and . _ @ - only, up to 64.</FieldError>}
                </Field>
                <Field>
                  <FieldLabel htmlFor="user-email">Email (optional)</FieldLabel>
                  <Input id="user-email" type="email" value={form.email} onChange={set('email')} />
                </Field>
              </div>
              <Field>
                <FieldLabel htmlFor="user-access">Access key</FieldLabel>
                <Input id="user-access" required minLength={3} spellCheck={false} autoComplete="off" value={form.access} onChange={set('access')} className="font-mono" />
              </Field>
              <Field>
                <FieldLabel htmlFor="user-secret">Secret key</FieldLabel>
                <InputGroup>
                  <InputGroupInput id="user-secret" required minLength={8} spellCheck={false} autoComplete="off" value={form.secret} onChange={set('secret')} className="font-mono" />
                  <InputGroupAddon align="inline-end">
                    <InputGroupButton onClick={() => setForm((f) => ({ ...f, secret: newSecret() }))}>
                      <WandSparklesIcon />
                      Generate
                    </InputGroupButton>
                  </InputGroupAddon>
                </InputGroup>
              </Field>
              <PolicyChecks names={names} value={policies} onChange={setPolicies} />
            </FieldGroup>
            <DialogFooter>
              <Button type="submit" disabled={add.isPending || idBad}>
                Add user
              </Button>
            </DialogFooter>
          </form>
        )}
      </DialogContent>
    </Dialog>
  )
}

function EditPolicies({ user, names, onClose }: { user: User; names: string[]; onClose: () => void }) {
  const { client } = useSession()
  const [policies, setPolicies] = useState(user.policies)
  const save = useAction(() => client.admin('PUT', `users/${encodeURIComponent(user.id)}`, { policies }), { done: () => `Policies of ${user.id} saved.`, invalidate: [['users']] })
  return (
    <Dialog open onOpenChange={(o) => !o && onClose()}>
      <DialogContent>
        <form
          className="flex flex-col gap-6"
          onSubmit={(e) => {
            e.preventDefault()
            save.mutate(undefined, { onSuccess: onClose })
          }}
        >
          <DialogHeader>
            <DialogTitle>Policies of {user.id}</DialogTitle>
            <DialogDescription>Changes apply to the user's next request.</DialogDescription>
          </DialogHeader>
          <PolicyChecks names={names} value={policies} onChange={setPolicies} />
          <DialogFooter>
            <Button type="submit" disabled={save.isPending}>
              Save policies
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  )
}

const TEMPLATE = JSON.stringify(
  { Version: '2012-10-17', Statement: [{ Effect: 'Allow', Action: ['s3:GetObject', 's3:ListBucket'], Resource: ['arn:aws:s3:::logs', 'arn:aws:s3:::logs/*'] }] },
  null,
  2,
)

function PolicyEditor({ policy, onClose }: { policy: Policy | null; onClose: () => void }) {
  const { client } = useSession()
  const [name, setName] = useState(policy?.name ?? '')
  const [doc, setDoc] = useState(policy ? JSON.stringify(policy.policy, null, 2) : TEMPLATE)
  let parsed: unknown = null
  let jsonError = ''
  try {
    parsed = JSON.parse(doc)
  } catch (e) {
    jsonError = (e as Error).message
  }
  const save = useAction(() => client.admin('PUT', `policies/${encodeURIComponent(name)}`, parsed), { done: () => `Saved policy ${name}.`, invalidate: [['policies']] })
  return (
    <Dialog open onOpenChange={(o) => !o && onClose()}>
      <DialogContent className="sm:max-w-2xl">
        <form
          className="flex flex-col gap-6"
          onSubmit={(e) => {
            e.preventDefault()
            save.mutate(undefined, { onSuccess: onClose })
          }}
        >
          <DialogHeader>
            <DialogTitle>{policy?.builtin ? `${policy.name}, built in` : policy ? `Edit ${policy.name}` : 'New policy'}</DialogTitle>
            <DialogDescription>{policy?.builtin ? 'Comes with the server and cannot be changed. Copy it into a new policy to start from it.' : 'An IAM policy document, as AWS writes them. Saving replaces a policy of the same name.'}</DialogDescription>
          </DialogHeader>
          <FieldGroup>
            {!policy && (
              <Field>
                <FieldLabel htmlFor="policy-name">Name</FieldLabel>
                <Input id="policy-name" autoFocus required pattern="[A-Za-z0-9._\-]{1,128}" spellCheck={false} value={name} onChange={(e) => setName(e.target.value)} />
              </Field>
            )}
            <Field data-invalid={jsonError ? true : undefined}>
              <FieldLabel htmlFor="policy-doc">Document</FieldLabel>
              <Textarea id="policy-doc" rows={14} spellCheck={false} readOnly={policy?.builtin} value={doc} onChange={(e) => setDoc(e.target.value)} aria-invalid={!!jsonError} className="font-mono text-xs" />
              {jsonError && <FieldError>Not valid JSON: {jsonError}</FieldError>}
            </Field>
          </FieldGroup>
          {!policy?.builtin && (
            <DialogFooter>
              <Button type="submit" disabled={!!jsonError || !name || save.isPending}>
                Save policy
              </Button>
            </DialogFooter>
          )}
        </form>
      </DialogContent>
    </Dialog>
  )
}

function RateButton({ rate, limits, label, onClick }: { rate: number | null; limits: Limits; label: string; onClick: () => void }) {
  const text = rateText(rate, limits)
  return (
    <Button variant="ghost" size="sm" className="-ml-2.5" aria-label={`${label}: ${text}`} onClick={onClick}>
      {text === 'None' ? <span className="text-muted-foreground">None</span> : text}
    </Button>
  )
}

function Keys({ user, onClose }: { user: User; onClose: () => void }) {
  const { client } = useSession()
  const confirm = useConfirm()
  const [name, setName] = useState('')
  const [days, setDays] = useState('')
  const [limit, setLimit] = useState('')
  const groups = useQuery({ queryKey: ['groups'], queryFn: () => client.admin<Group[]>('GET', 'groups') })
  const own = [...new Set([...user.policies, ...(groups.data ?? []).filter((g) => user.groups.includes(g.name)).flatMap((g) => g.policies)])]
  const [made, setMade] = useState<{ access_key: string; secret_key: string } | null>(null)
  const path = `users/${encodeURIComponent(user.id)}/keys`
  const add = useAction(() => client.admin<{ access_key: string; secret_key: string }>('POST', path, { name, days: days ? Number(days) : null, policies: limit ? [limit] : null }), { done: () => `Created a key for ${user.id}.`, invalidate: [['users']] })
  const reset = useAction(() => client.admin<{ access_key: string; secret_key: string }>('POST', `users/${encodeURIComponent(user.id)}/secret`), {
    done: () => `${user.id} has a new secret key.`,
    invalidate: [['users']],
  })
  const [limiting, setLimiting] = useState<{ key: string; path: string; rate: number | null; limits: Limits } | null>(null)
  const revoke = useAction((k: AccessKey) => client.admin('DELETE', `${path}/${encodeURIComponent(k.access_key)}`), { done: (k) => `Revoked ${k.access_key}.`, invalidate: [['users']] })
  return (
    <Dialog open onOpenChange={(o) => !o && onClose()}>
      <DialogContent className="sm:max-w-4xl">
        <DialogHeader>
          <DialogTitle>Access keys of {user.id}</DialogTitle>
          <DialogDescription>Extra keys act as the user, with all of its policies or only one. Give each application its own, so one can be revoked without the others.</DialogDescription>
        </DialogHeader>
        {made ? (
          <>
            <p className="text-sm">Give these to whoever uses the key now. The secret key is not shown again.</p>
            <KeyPair access={made.access_key} secret={made.secret_key} />
            <DialogFooter>
              <Button onClick={() => setMade(null)}>Done</Button>
            </DialogFooter>
          </>
        ) : (
          <>
            <div className="min-w-0 rounded-lg border">
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead>Access key</TableHead>
                    <TableHead>Name</TableHead>
                    <TableHead>Created</TableHead>
                    <TableHead>Expires</TableHead>
                    <TableHead>Policies</TableHead>
                    <TableHead>Rate limit</TableHead>
                    <TableHead className="w-10">
                      <span className="sr-only">Actions</span>
                    </TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  <TableRow>
                    <TableCell className="font-mono text-xs">{user.access_key}</TableCell>
                    <TableCell className="text-muted-foreground" colSpan={4}>
                      Main key{user.from === 'startup' && ', set at startup'}
                    </TableCell>
                    <TableCell>
                      {user.from === 'admin' ? (
                        <RateButton rate={user.rate} limits={user.limits} label={`Rate limit of ${user.access_key}`} onClick={() => setLimiting({ key: user.access_key, path: `users/${encodeURIComponent(user.id)}/rate`, rate: user.rate, limits: user.limits })} />
                      ) : (
                        <span className="text-muted-foreground">{rateText(user.rate, user.limits)}</span>
                      )}
                    </TableCell>
                    <TableCell className="text-right">
                      {user.from === 'admin' && (
                        <Button
                          variant="outline"
                          size="sm"
                          disabled={reset.isPending}
                          onClick={async () => {
                            if (await confirm({ title: `Give ${user.id} a new secret key?`, detail: 'The current secret of its main key stops working at once.', action: 'New secret' }))
                              reset.mutate(undefined, { onSuccess: setMade })
                          }}
                        >
                          New secret
                        </Button>
                      )}
                    </TableCell>
                  </TableRow>
                  {user.keys.map((k) => (
                    <TableRow key={k.access_key}>
                      <TableCell className="font-mono text-xs">{k.access_key}</TableCell>
                      <TableCell>{k.name || <span className="text-muted-foreground">Unnamed</span>}</TableCell>
                      <TableCell className="text-muted-foreground">{date(k.created)}</TableCell>
                      <TableCell>{!k.expires ? <span className="text-muted-foreground">Never</span> : new Date(k.expires) < new Date() ? <span className="text-destructive">Expired {date(k.expires)}</span> : date(k.expires)}</TableCell>
                      <TableCell>{k.policies ? `Only ${k.policies.join(', ')}` : <span className="text-muted-foreground">All</span>}</TableCell>
                      <TableCell>
                        <RateButton rate={k.rate} limits={k.limits} label={`Rate limit of ${k.access_key}`} onClick={() => setLimiting({ key: k.access_key, path: `${path}/${encodeURIComponent(k.access_key)}/rate`, rate: k.rate, limits: k.limits })} />
                      </TableCell>
                      <TableCell>
                        <Button
                          variant="ghost"
                          size="icon-sm"
                          aria-label={`Revoke ${k.access_key}`}
                          onClick={async () => {
                            if (await confirm({ title: `Revoke ${k.access_key}?`, detail: 'Requests signed with it fail from now on.', action: 'Revoke key' })) revoke.mutate(k)
                          }}
                        >
                          <Trash2Icon />
                        </Button>
                      </TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
            </div>
            {limiting && <RateDialog what={limiting.key} path={limiting.path} rate={limiting.rate} limits={limiting.limits} invalidate="users" onClose={() => setLimiting(null)} />}
            <form
              className="flex items-end gap-2"
              onSubmit={(e) => {
                e.preventDefault()
                add.mutate(undefined, {
                  onSuccess: (k) => {
                    setMade(k)
                    setName('')
                    setDays('')
                    setLimit('')
                  },
                })
              }}
            >
              <Field className="flex-1">
                <FieldLabel htmlFor="key-name">New key's name (optional)</FieldLabel>
                <Input id="key-name" maxLength={128} placeholder="backup job" value={name} onChange={(e) => setName(e.target.value)} />
              </Field>
              <Field className="w-36">
                <FieldLabel htmlFor="key-days">Works for</FieldLabel>
                <NativeSelect id="key-days" value={days} onChange={(e) => setDays(e.target.value)}>
                  <option value="">Ever</option>
                  <option value="1">1 day</option>
                  <option value="7">7 days</option>
                  <option value="30">30 days</option>
                  <option value="90">90 days</option>
                  <option value="365">1 year</option>
                </NativeSelect>
              </Field>
              {own.length > 1 && (
                <Field className="w-40">
                  <FieldLabel htmlFor="key-limit">Policies</FieldLabel>
                  <NativeSelect id="key-limit" value={limit} onChange={(e) => setLimit(e.target.value)}>
                    <option value="">All of the user's</option>
                    {own.map((p) => (
                      <option key={p} value={p}>
                        Only {p}
                      </option>
                    ))}
                  </NativeSelect>
                </Field>
              )}
              <Button type="submit" disabled={add.isPending}>
                <PlusIcon data-icon="inline-start" />
                Create key
              </Button>
            </form>
          </>
        )}
      </DialogContent>
    </Dialog>
  )
}

function GroupEditor({ group, users, names, onClose }: { group: Group | null; users: User[]; names: string[]; onClose: () => void }) {
  const { client } = useSession()
  const [name, setName] = useState(group?.name ?? '')
  const [members, setMembers] = useState(group?.members ?? [])
  const [policies, setPolicies] = useState(group?.policies ?? [])
  const save = useAction(() => client.admin('PUT', `groups/${encodeURIComponent(name)}`, { members, policies }), { done: () => `Saved group ${name}.`, invalidate: [['groups'], ['users']] })
  return (
    <Dialog open onOpenChange={(o) => !o && onClose()}>
      <DialogContent className="sm:max-w-lg">
        <form
          className="flex flex-col gap-6"
          onSubmit={(e) => {
            e.preventDefault()
            save.mutate(undefined, { onSuccess: onClose })
          }}
        >
          <DialogHeader>
            <DialogTitle>{group ? `Group ${group.name}` : 'New group'}</DialogTitle>
            <DialogDescription>Members get the group's policies on top of their own. Changes apply to their next request.</DialogDescription>
          </DialogHeader>
          <FieldGroup>
            {!group && (
              <Field>
                <FieldLabel htmlFor="group-name">Name</FieldLabel>
                <Input id="group-name" autoFocus required pattern="[A-Za-z0-9._\-]{1,128}" spellCheck={false} value={name} onChange={(e) => setName(e.target.value)} />
              </Field>
            )}
            {users.length ? <Checks legend="Members" ids={users.map((u) => u.id)} value={members} onChange={setMembers} /> : <FieldDescription>Add users first to put them in a group.</FieldDescription>}
            <Checks legend="Policies" ids={names} value={policies} onChange={setPolicies} />
          </FieldGroup>
          <DialogFooter>
            <Button type="submit" disabled={!name || save.isPending}>
              Save group
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  )
}

function Groups({ groups, users, names }: { groups: Group[]; users: User[]; names: string[] }) {
  const { client } = useSession()
  const confirm = useConfirm()
  const [editing, setEditing] = useState<Group | 'new' | null>(null)
  const remove = useAction((name: string) => client.admin('DELETE', `groups/${encodeURIComponent(name)}`), { done: (n) => `Deleted group ${n}.`, invalidate: [['groups'], ['users']] })
  return (
    <div className="flex flex-col gap-3">
      <div className="flex justify-end">
        <Button onClick={() => setEditing('new')}>
          <PlusIcon data-icon="inline-start" />
          New group
        </Button>
      </div>
      {editing && <GroupEditor group={editing === 'new' ? null : editing} users={users} names={names} onClose={() => setEditing(null)} />}
      <div className="rounded-lg border bg-card">
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>Group</TableHead>
              <TableHead>Members</TableHead>
              <TableHead>Policies</TableHead>
              <TableHead className="w-10">
                <span className="sr-only">Actions</span>
              </TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {groups.map((g) => (
              <TableRow key={g.name}>
                <TableCell>
                  <button type="button" className="font-medium hover:underline" onClick={() => setEditing(g)}>
                    {g.name}
                  </button>
                </TableCell>
                <TableCell className="text-muted-foreground">{g.members.length ? g.members.join(', ') : 'Nobody'}</TableCell>
                <TableCell>
                  <div className="flex flex-wrap gap-1">
                    {g.policies.length ? g.policies.map((p) => <Badge key={p} variant="secondary">{p}</Badge>) : <span className="text-muted-foreground">None</span>}
                  </div>
                </TableCell>
                <TableCell>
                  <Button
                    variant="ghost"
                    size="icon-sm"
                    aria-label={`Delete ${g.name}`}
                    onClick={async () => {
                      if (await confirm({ title: `Delete group ${g.name}?`, detail: 'Its members lose the policies it gave them.', action: 'Delete group' })) remove.mutate(g.name)
                    }}
                  >
                    <Trash2Icon />
                  </Button>
                </TableCell>
              </TableRow>
            ))}
            {!groups.length && (
              <TableRow>
                <TableCell colSpan={4} className="py-8 text-center text-muted-foreground">
                  No groups yet. A group gives its policies to every member, so access is set once per role.
                </TableCell>
              </TableRow>
            )}
          </TableBody>
        </Table>
      </div>
    </div>
  )
}

function Users({ users, names, groups }: { users: User[]; names: string[]; groups: Group[] }) {
  const { client } = useSession()
  const confirm = useConfirm()
  const [adding, setAdding] = useState(false)
  const [editing, setEditing] = useState<User | null>(null)
  const [keys, setKeys] = useState<string | null>(null)
  const [filter, setFilter] = useState('')
  const remove = useAction((id: string) => client.admin('DELETE', `users/${encodeURIComponent(id)}`), { done: (id) => `Removed user ${id}.`, invalidate: [['users'], ['groups']] })
  const turn = useAction((u: User) => client.admin('POST', `users/${encodeURIComponent(u.id)}/${u.disabled ? 'enable' : 'disable'}`), {
    done: (u) => `${u.disabled ? 'Enabled' : 'Disabled'} user ${u.id}.`,
    invalidate: [['users']],
  })
  const needle = filter.trim().toLowerCase()
  const rows = users.filter((u) => !needle || [u.id, u.email ?? '', u.access_key, ...u.policies, ...u.groups, ...u.keys.map((k) => k.access_key)].some((s) => s.toLowerCase().includes(needle)))
  const keysOf = users.find((u) => u.id === keys)
  // Only users added through the admin API can be changed, so only they can be picked.
  const pickable = rows.filter((u) => u.from === 'admin').map((u) => u.id)
  const [picked, setPicked] = useState<string[]>([])
  const chosen = picked.filter((id) => pickable.includes(id))
  const [group, setGroup] = useState('')
  const target = groups.find((g) => g.name === (group || groups[0]?.name))
  const join = useAction(
    (g: Group) => client.admin('PUT', `groups/${encodeURIComponent(g.name)}`, { members: [...new Set([...g.members, ...chosen])], policies: g.policies }),
    { done: (g) => `Added ${plural(chosen.length, 'user')} to ${g.name}.`, invalidate: [['groups'], ['users']] },
  )
  const removeAll = useAction(
    async (ids: string[]) => {
      for (const id of ids) await client.admin('DELETE', `users/${encodeURIComponent(id)}`)
      setPicked([])
    },
    { done: (ids) => `Removed ${plural(ids.length, 'user')}.`, invalidate: [['users'], ['groups']] },
  )
  return (
    <div className="flex flex-col gap-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <Search value={filter} onChange={setFilter} label="Filter users" />
        {chosen.length > 0 ? (
          <div className="flex flex-wrap items-center gap-2">
            <span className="text-sm text-muted-foreground">{plural(chosen.length, 'user')} selected</span>
            {target && (
              <>
                <NativeSelect aria-label="Group" value={target.name} onChange={(e) => setGroup(e.target.value)}>
                  {groups.map((g) => (
                    <option key={g.name}>{g.name}</option>
                  ))}
                </NativeSelect>
                <Button variant="outline" disabled={join.isPending} onClick={() => join.mutate(target)}>
                  Add to group
                </Button>
              </>
            )}
            <Button
              variant="destructive"
              disabled={removeAll.isPending}
              onClick={async () => {
                if (await confirm({ title: `Remove ${plural(chosen.length, 'user')}?`, detail: `${chosen.join(', ')}: their keys stop working at once, and they leave their groups.`, action: 'Remove users' })) removeAll.mutate(chosen)
              }}
            >
              <Trash2Icon data-icon="inline-start" />
              Remove
            </Button>
          </div>
        ) : (
          <Button onClick={() => setAdding(true)}>
            <PlusIcon data-icon="inline-start" />
            Add user
          </Button>
        )}
      </div>
      {adding && <AddUser names={names} onClose={() => setAdding(false)} />}
      {editing && <EditPolicies user={editing} names={names} onClose={() => setEditing(null)} />}
      {keysOf && <Keys user={keysOf} onClose={() => setKeys(null)} />}
      <div className="rounded-lg border bg-card">
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead className="w-10">
                <Checkbox aria-label="Select all users" disabled={!pickable.length} checked={pickable.length > 0 && chosen.length === pickable.length} indeterminate={chosen.length > 0 && chosen.length < pickable.length} onCheckedChange={(on) => setPicked(on ? pickable : [])} />
              </TableHead>
              <TableHead>User</TableHead>
              <TableHead>Access key</TableHead>
              <TableHead>Policies</TableHead>
              <TableHead>Defined by</TableHead>
              <TableHead className="w-10">
                <span className="sr-only">Actions</span>
              </TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {rows.map((u) => {
              const editable = u.from === 'admin'
              return (
                <TableRow key={u.id}>
                  <TableCell>{editable && <Checkbox aria-label={`Select ${u.id}`} checked={chosen.includes(u.id)} onCheckedChange={(on) => setPicked(on ? [...chosen, u.id] : chosen.filter((x) => x !== u.id))} />}</TableCell>
                  <TableCell>
                    <div className="flex items-center gap-2 font-medium">
                      {u.id}
                      {u.disabled && <Badge variant="destructive">Disabled</Badge>}
                    </div>
                    {u.email && <div className="text-xs text-muted-foreground">{u.email}</div>}
                  </TableCell>
                  <TableCell className="font-mono text-xs">
                    {u.access_key}
                    {u.keys.length > 0 && <div className="font-sans text-muted-foreground">and {u.keys.length === 1 ? '1 more key' : `${u.keys.length} more keys`}</div>}
                  </TableCell>
                  <TableCell>
                    <div className="flex flex-wrap gap-1">
                      {u.policies.map((p) => (
                        <Badge key={p} variant="secondary">
                          {p}
                        </Badge>
                      ))}
                      {u.groups.flatMap((g) =>
                        (groups.find((x) => x.name === g)?.policies ?? []).map((p) => (
                          <Badge key={`${g}/${p}`} variant="outline" title={`From group ${g}`}>
                            {p} <span className="text-muted-foreground">via {g}</span>
                          </Badge>
                        )),
                      )}
                      {!u.policies.length && !u.groups.some((g) => groups.find((x) => x.name === g)?.policies.length) && <span className="text-muted-foreground">Own buckets</span>}
                    </div>
                  </TableCell>
                  <TableCell className="text-muted-foreground">{editable ? 'Admin API' : 'Startup settings'}</TableCell>
                  <TableCell>
                    {editable && (
                      <DropdownMenu>
                        <DropdownMenuTrigger render={<Button variant="ghost" size="icon-sm" aria-label={`Actions for ${u.id}`} />}>
                          <EllipsisIcon />
                        </DropdownMenuTrigger>
                        <DropdownMenuContent align="end">
                          <DropdownMenuGroup>
                            <DropdownMenuItem onClick={() => setEditing(u)}>
                              <ShieldIcon />
                              Change policies
                            </DropdownMenuItem>
                            <DropdownMenuItem onClick={() => setKeys(u.id)}>
                              <KeyRoundIcon />
                              Access keys
                            </DropdownMenuItem>
                            <DropdownMenuItem onClick={() => copy(u.access_key, 'Access key')}>
                              <CopyIcon />
                              Copy access key
                            </DropdownMenuItem>
                          </DropdownMenuGroup>
                          <DropdownMenuSeparator />
                          <DropdownMenuGroup>
                            <DropdownMenuItem
                              onClick={async () => {
                                if (u.disabled) turn.mutate(u)
                                else if (await confirm({ title: `Disable user ${u.id}?`, detail: 'Its keys and share links stop working until it is enabled again. It keeps its keys, policies and groups.', action: 'Disable user' })) turn.mutate(u)
                              }}
                            >
                              {u.disabled ? <UserCheckIcon /> : <UserXIcon />}
                              {u.disabled ? 'Enable' : 'Disable'}
                            </DropdownMenuItem>
                            <DropdownMenuItem
                              variant="destructive"
                              onClick={async () => {
                                if (await confirm({ title: `Remove user ${u.id}?`, detail: 'Its keys stop working at once, and it leaves its groups.', action: 'Remove user' })) remove.mutate(u.id)
                              }}
                            >
                              <Trash2Icon />
                              Remove
                            </DropdownMenuItem>
                          </DropdownMenuGroup>
                        </DropdownMenuContent>
                      </DropdownMenu>
                    )}
                  </TableCell>
                </TableRow>
              )
            })}
            {!rows.length && (
              <TableRow>
                <TableCell colSpan={6} className="py-8 text-center text-muted-foreground">
                  {users.length ? `No user matches "${filter}".` : 'No users besides root yet.'}
                </TableCell>
              </TableRow>
            )}
          </TableBody>
        </Table>
      </div>
    </div>
  )
}

function Policies({ policies, users, groups }: { policies: Policy[]; users: User[]; groups: Group[] }) {
  const { client } = useSession()
  const confirm = useConfirm()
  const [editing, setEditing] = useState<Policy | 'new' | null>(null)
  const remove = useAction((name: string) => client.admin('DELETE', `policies/${encodeURIComponent(name)}`), { done: (n) => `Deleted policy ${n}.`, invalidate: [['policies']] })
  return (
    <div className="flex flex-col gap-3">
      <div className="flex justify-end">
        <Button onClick={() => setEditing('new')}>
          <PlusIcon data-icon="inline-start" />
          New policy
        </Button>
      </div>
      {editing && <PolicyEditor policy={editing === 'new' ? null : editing} onClose={() => setEditing(null)} />}
      <div className="rounded-lg border bg-card">
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>Policy</TableHead>
              <TableHead>Used by</TableHead>
              <TableHead className="w-10">
                <span className="sr-only">Actions</span>
              </TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {policies.map((p) => {
              const holders = [...users.filter((u) => u.policies.includes(p.name)).map((u) => u.id), ...groups.filter((g) => g.policies.includes(p.name)).map((g) => `group ${g.name}`)]
              return (
                <TableRow key={p.name}>
                  <TableCell>
                    <button type="button" className="inline-flex items-center gap-2 font-medium hover:underline" onClick={() => setEditing(p)}>
                      {p.name}
                      {p.builtin && <Badge variant="outline">Built in</Badge>}
                    </button>
                  </TableCell>
                  <TableCell className="text-muted-foreground">{holders.length ? holders.join(', ') : 'Nobody'}</TableCell>
                  <TableCell>
                    {!p.builtin && (
                      <Button
                        variant="ghost"
                        size="icon-sm"
                        aria-label={`Delete ${p.name}`}
                        disabled={holders.length > 0}
                        title={holders.length ? 'Detach it from every user and group first' : undefined}
                        onClick={async () => {
                          if (await confirm({ title: `Delete policy ${p.name}?`, action: 'Delete policy' })) remove.mutate(p.name)
                        }}
                      >
                        <Trash2Icon />
                      </Button>
                    )}
                  </TableCell>
                </TableRow>
              )
            })}
          </TableBody>
        </Table>
      </div>
    </div>
  )
}

export default function Access() {
  const { client } = useSession()
  const users = useQuery({ queryKey: ['users'], queryFn: () => client.admin<User[]>('GET', 'users') })
  const policies = useQuery({ queryKey: ['policies'], queryFn: () => client.admin<Policy[]>('GET', 'policies') })
  const groups = useQuery({ queryKey: ['groups'], queryFn: () => client.admin<Group[]>('GET', 'groups') })
  const error = users.error ?? policies.error ?? groups.error
  return (
    <Page>
      <PageHeader title="Access" lead="Users sign requests with their keys; policies, their own and their groups', decide what they may do. Root can do everything." />
      {error ? (
        <Problem error={error} retry={() => (users.refetch(), policies.refetch(), groups.refetch())} />
      ) : !users.data || !policies.data || !groups.data ? (
        <Skeleton className="h-64 w-full" />
      ) : (
        <Tabs defaultValue="users">
          <TabsList>
            <TabsTrigger value="users">Users ({users.data.length})</TabsTrigger>
            <TabsTrigger value="groups">Groups ({groups.data.length})</TabsTrigger>
            <TabsTrigger value="policies">Policies ({policies.data.length})</TabsTrigger>
          </TabsList>
          <TabsContent value="users" className="pt-3">
            <Users users={users.data} names={policies.data.map((p) => p.name)} groups={groups.data} />
          </TabsContent>
          <TabsContent value="groups" className="pt-3">
            <Groups groups={groups.data} users={users.data.filter((u) => u.id !== 'objelith')} names={policies.data.map((p) => p.name)} />
          </TabsContent>
          <TabsContent value="policies" className="pt-3">
            <Policies policies={policies.data} users={users.data} groups={groups.data} />
          </TabsContent>
        </Tabs>
      )}
    </Page>
  )
}
