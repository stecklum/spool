import { type ReactNode, useState, type FormEvent } from 'react'
import { Plus } from 'lucide-react'
import { Button, Empty, Field, Modal, Notice, Refresh, Status, Next } from '../../components'
import type { Page, Auth, ApiKey, Role } from '../../api/contracts'
import { canAccess, namespacesWithRole } from '../../auth/permissions'
import { useLoad } from '../../hooks/useLoad'
import { useRefreshInterval } from '../../hooks/useRefreshInterval'
import { path, request } from '../../api/client'
import { timestamp } from '../../formatting'
import { ApiError } from '../../api/errors'

type AccessRole = { issuer: string; subject: string; role: Role; namespace?: string | null }
type Roles = { items: AccessRole[]; issuer?: string | null }
type Issued = { keyId: string; apiKey: string; expiresAtMs?: number | null }

function keyLifetime(seconds: number) {
  const units = [[86400, 'day'], [3600, 'hour'], [60, 'minute'], [1, 'second']] as const
  const [scale, unit] = units.find(([scale]) => seconds % scale === 0) ?? units[3]
  return new Intl.NumberFormat('en', { style: 'unit', unit, unitDisplay: 'long' }).format(seconds / scale)
}

export function AccessView({ auth, managedPolicy, confirmationAction, canIssueKeys, keyTtlSeconds, local }: {
  auth: Auth; managedPolicy: boolean; confirmationAction: ReactNode; canIssueKeys: boolean; keyTtlSeconds?: number | null; local?: boolean
}) {
  const [namespace, setNamespace] = useState(local ? 'default' : '')
  const [after, setAfter] = useState<string>()
  const [application, setApplication] = useState('')
  const [subject, setSubject] = useState('')
  const [role, setRole] = useState<Role>('viewer')
  const [action, setAction] = useState<'issue' | 'revoke' | 'remove' | 'role'>()
  const [key, setKey] = useState<ApiKey>()
  const [issued, setIssued] = useState<Issued>()
  const [error, setError] = useState('')
  const [challengedSession, setChallengedSession] = useState<string>()
  const challenge = challengedSession === auth.csrf
    ? <><Notice message="Sign in again before making this change." />{confirmationAction}</>
    : null
  const [busy, setBusy] = useState(false)
  const brokerAdmin = canAccess(auth, 'admin')
  const adminNamespaces = namespacesWithRole(auth, 'admin')
  const canManageKeys = Boolean(namespace) && canAccess(auth, 'admin', namespace)
  const roles = useLoad<Roles>(brokerAdmin && !local ? '/roles' : null)
  const keys = useLoad<Page<ApiKey>>(canManageKeys ? path('/keys', { namespace, after }) : null)
  useRefreshInterval(keys.refresh, 15_000, canManageKeys && !action)
  const namespaces = useLoad<Page<{ name: string }>>(brokerAdmin ? '/resources?kind=namespace' : null)
  function open(next: NonNullable<typeof action>) {
    setError(''); setChallengedSession(undefined); setIssued(undefined); setAction(next)
  }
  function close() { setError(''); setAction(undefined); setIssued(undefined) }
  async function submit(event: FormEvent) {
    event.preventDefault()
    if (busy || !action) return
    setBusy(true); setError(''); setChallengedSession(undefined)
    try {
      if (action === 'issue') {
        setIssued(await request<Issued>('/keys', 'POST', { namespace, application }, auth.csrf))
        setApplication(''); setAfter(undefined); keys.refresh()
      } else if (action === 'revoke' && key) {
        await request(path(`/keys/${encodeURIComponent(key.keyId)}/revoke`, { namespace }), 'POST', undefined, auth.csrf)
        close(); keys.refresh()
      } else {
        await request('/roles', 'PUT', { subject, role: action === 'remove' ? null : role }, auth.csrf)
        close(); roles.refresh()
      }
    } catch (failure) {
      if (failure instanceof ApiError && failure.code === 'reauthentication_required') setChallengedSession(auth.csrf)
      else setError((failure as Error).message)
    }
    finally { setBusy(false) }
  }
  return <>
    <div className="page-heading"><div><h1>Access</h1><p>Manage application credentials and console permissions.</p></div></div>
    <section className="panel data-panel"><div className="table-toolbar"><div><h2>Application API keys</h2>
      <p>Resource permissions come from the current application policy.</p></div>
      <div className="heading-actions"><Field label="Namespace">{brokerAdmin ?
        <input list="access-namespaces" value={namespace} placeholder="Choose a namespace"
          onChange={event => { setNamespace(event.target.value); setAfter(undefined) }} /> :
        <select value={namespace} onChange={event => { setNamespace(event.target.value); setAfter(undefined) }}>
          <option value="">Choose a namespace</option>
          {adminNamespaces.map(name => <option key={name}>{name}</option>)}
        </select>}</Field>
      {brokerAdmin && <datalist id="access-namespaces">{namespaces.data?.items.map(item => <option key={item.name} value={item.name} />)}</datalist>}
      {canManageKeys && <Refresh run={keys.refresh} busy={keys.loading || keys.refreshing} />}
      {canIssueKeys && <Button onClick={() => open('issue')} disabled={!canManageKeys} variant="primary"><Plus size={16} /> Issue key</Button>}</div></div>
      <Notice message={keys.error} />
      {keys.data?.items.length ? <div className="table-wrap"><table><thead><tr><th>Key ID</th><th>Application</th><th>Issued</th><th>Expires</th><th>Status</th><th>Actions</th></tr></thead>
        <tbody>{keys.data.items.map(item => <tr key={item.keyId}><td className="mono">{item.keyId}</td><td>{item.application}</td>
          <td>{timestamp(item.createdAtMs)}</td><td>{timestamp(item.expiresAtMs)}</td>
          <td><Status value={item.status} />{item.revokedAtMs != null && <small>{timestamp(item.revokedAtMs)}</small>}</td>
          <td>{!item.revokedAtMs && <Button onClick={() => { setKey(item); open('revoke') }} variant="ghost">Revoke</Button>}</td></tr>)}</tbody>
      </table></div> : !keys.error && <Empty text={keys.loading ? 'Loading API keys…'
        : namespace ? 'No API keys to display.' : 'Enter a namespace to find its keys.'} />}
      {keys.data?.sampledAtMs != null && <p className="sample-time">{keys.error ? 'Last available snapshot' : 'Key status checked'} {timestamp(keys.data.sampledAtMs)}</p>}
      <div className="pager">{after && <Button onClick={() => setAfter(undefined)}>First page</Button>}<Next cursor={keys.data?.nextAfter} move={setAfter} /></div>
    </section>
    {brokerAdmin && !local && <section className="panel data-panel"><div className="table-toolbar"><div><h2>Console roles</h2>
      <p>{managedPolicy ? 'Apply role changes through the local policy command.' : roles.data?.issuer ?? 'Configure an OIDC issuer to grant access to users.'}</p></div>
      {!managedPolicy && roles.data?.issuer && <Button variant="primary" onClick={() => { setSubject(''); setRole('viewer'); open('role') }}>
        <Plus size={16} /> Assign role</Button>}</div>
      <Notice message={roles.error} />
      {roles.data?.items.length ? <div className="table-wrap"><table><thead><tr><th>Subject</th><th>Role</th><th>Scope</th>{!managedPolicy && <th>Actions</th>}</tr></thead>
        <tbody>{roles.data.items.map(item => <tr key={JSON.stringify([item.issuer, item.subject, item.namespace])}><td className="mono">{item.subject}</td><td><Status value={item.role} /></td>
          <td>{item.namespace ?? 'Broker'}</td>
          {!managedPolicy && <td><div className="row-actions"><Button variant="ghost" onClick={() => { setSubject(item.subject); setRole(item.role); open('role') }}>Edit role</Button>
            <Button variant="ghost" onClick={() => { setSubject(item.subject); open('remove') }}>Remove</Button></div></td>}</tr>)}</tbody>
      </table></div> : <Empty text="No console roles assigned." />}
    </section>}
    {action && <Modal title={action === 'issue' ? 'Issue API key' : action === 'revoke' ? 'Revoke API key' : action === 'remove' ? 'Remove console role' : 'Assign console role'} close={close} busy={busy}>
      <Notice message={error} />
      {challenge}
      {action === 'issue' && issued ? <div className="stack"><p>Save this credential now. It is shown once.</p>
        <p>Key ID <code>{issued.keyId}</code>{issued.expiresAtMs != null && ` · Expires ${timestamp(issued.expiresAtMs)}`}</p>
        <div className="field"><label htmlFor="issued-api-key">API key</label>
          <textarea id="issued-api-key" readOnly value={issued.apiKey} rows={3} className="code-input" /></div>
        <Button onClick={close}>Done</Button>
      </div> : <form className="stack" onSubmit={submit}>
        <fieldset className="stack dialog-fields" disabled={busy}>
          {action === 'issue' && <><Field label="Application"><input value={application} required onChange={event => setApplication(event.target.value)} /></Field>
            {keyTtlSeconds != null && <p>The key expires {keyLifetime(keyTtlSeconds)} after issuance.</p>}</>}
          {action === 'revoke' && <p>Revoke key <code>{key?.keyId}</code> for {key?.application}?</p>}
          {action === 'remove' && <p>Remove access for <code>{subject}</code>?</p>}
          {action === 'role' && <>
            <Field label="OIDC subject"><input value={subject} required maxLength={256} onChange={event => setSubject(event.target.value)} /></Field>
            <Field label="Role"><select value={role} onChange={event => setRole(event.target.value as Role)}>
              <option value="viewer">Viewer</option><option value="operator">Operator</option><option value="admin">Admin</option></select></Field>
          </>}
        </fieldset>
        <div className="row-actions"><Button onClick={close} disabled={busy}>Cancel</Button><Button disabled={busy} type="submit"
          variant={action === 'revoke' || action === 'remove' ? 'danger' : 'primary'}>{busy ? 'Working…' : action === 'issue' ? 'Issue key' : action === 'revoke' ? 'Revoke' : action === 'remove' ? 'Remove' : 'Save'}</Button></div>
      </form>}
    </Modal>}
  </>
}
