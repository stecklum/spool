import { AutomaticRetention } from './automatic-retention'
import { useState, type FormEvent } from 'react'
import { Check, Download, Plus, RotateCcw, Shield, Trash2 } from 'lucide-react'
import { Button, Empty, Field, Modal, Next, Notice, Pager, Refresh, ReauthenticateLink, Status } from './components'
import { ApiError, canAccess, namespacesWithRole, number, path, request, timestamp, useLoad, useRefreshInterval, type Auth, type ApiKey, type Diagnostic, type Document, type Page, type Revision, type Role } from './api'

type Configuration = { configuration: Revision; deployment: Record<string, string | boolean>; limits: Record<string, number>; monitoringFile?: string | null }
type Statistics = { status: 'fresh' | 'stale' | 'unavailable' | 'disabled'; sampledAtUnixMs: number | null;
  targets: { namespace: string; target: string }[] }
type RevisionInfo = { revision: number; savedAtMs: number; actor: string }
const configSources = [
  ['authorizationToml', 'Application authorization', 'Manage application identities and resource permissions.'],
  ['oauth2Toml', 'Broker OAuth 2.0', 'Configure machine token validation and application bindings.'],
  ['monitoringToml', 'Statistics monitoring', 'Choose the targets sampled for operational metrics.'],
] as const

export function ConfigurationView({ auth, managedPolicy, federated }: { auth: Auth; managedPolicy: boolean; federated: boolean }) {
  const sources = managedPolicy ? configSources.slice(2) : configSources
  const view = useLoad<Configuration>('/configuration')
  const statistics = useLoad<Statistics>('/statistics')
  useRefreshInterval(statistics.refresh, 15_000)
  const history = useLoad<Page<RevisionInfo>>('/configuration/revisions')
  const [saved, setSaved] = useState<Revision>()
  const [draft, setDraft] = useState<Revision>()
  const [historyText, setHistoryText] = useState<string>()
  const [restore, setRestore] = useState<number>()
  const [confirmation, setConfirmation] = useState<'apply' | 'reload'>()
  const [busy, setBusy] = useState<'validate' | 'apply' | 'restore'>()
  const [conflict, setConflict] = useState(false)
  const [error, setError] = useState('')
  const [success, setSuccess] = useState('')
  const [needsSignIn, setNeedsSignIn] = useState(false)
  const current = saved ?? view.data?.configuration
  const active = draft ?? current
  const document = active?.document
  const webhook = document?.webhook
  const changed = !!draft && (!current
    || sources.some(([key]) => draft.document[key] !== current.document[key])
    || JSON.stringify(draft.document.webhook) !== JSON.stringify(current.document.webhook)
    || JSON.stringify(draft.document.historyTargets) !== JSON.stringify(current.document.historyTargets))
  const historyIssue = historyText == null ? undefined : checkHistory(historyText)

  function edit(patch: Partial<Document>) {
    if (active) {
      setDraft({ ...active, document: { ...active.document, ...patch } })
      if (!conflict) setError('')
      setSuccess('')
    }
  }
  function reload() {
    setDraft(undefined); setHistoryText(undefined); setSaved(undefined); setConfirmation(undefined)
    setConflict(false); setError(''); setSuccess('')
    view.refresh(); history.refresh()
  }
  async function submit(action: 'validate' | 'apply' | 'restore') {
    if (!active) return
    setBusy(action); setError(''); setSuccess(''); setNeedsSignIn(false)
    try {
      if (action === 'validate') {
        await request('/configuration/validate', 'POST', active.document, auth.csrf)
        setSuccess('The configuration is valid.')
      } else {
        const updated = action === 'apply'
          ? await request<Revision>('/configuration', 'PUT', active, auth.csrf)
          : await request<Revision>(`/configuration/revisions/${restore}/restore`, 'POST', { revision: current?.revision }, auth.csrf)
        setSaved(updated); setDraft(undefined); setHistoryText(undefined); setRestore(undefined)
        setConfirmation(undefined); setConflict(false); view.refresh(); history.refresh(); statistics.refresh()
        setSuccess(`Revision ${updated.revision} is active.`)
      }
    } catch (failure) {
      if (failure instanceof ApiError && failure.status === 409 && action !== 'validate') {
        setConfirmation(undefined); setRestore(undefined); setConflict(true)
        setError('Someone changed the active revision. Your draft is still here. Copy any edits you want to keep, then reload the saved configuration.')
      } else {
        setError((failure as Error).message)
        setNeedsSignIn(failure instanceof ApiError && failure.code === 'reauthentication_required')
      }
    } finally { setBusy(undefined) }
  }
  return <>
    <div className="page-heading"><div><h1>Configuration</h1><p>Manage broker settings and revision history.</p></div></div>
    {active && <div className="panel configuration-toolbar">
      <div className="configuration-state"><strong>Revision {current?.revision}</strong>
        <p>{conflict ? 'A newer revision is available' : changed ? 'Unsaved changes' : 'All changes saved'}</p></div>
      <div className="row-actions">
        <Button onClick={() => changed ? setConfirmation('reload') : reload()} disabled={!!busy || view.loading || view.refreshing}>Reload saved</Button>
        <Button onClick={() => void submit('validate')} disabled={!!busy || !!historyIssue}>
          <Check size={16} aria-hidden /> {busy === 'validate' ? 'Validating…' : 'Validate'}</Button>
        <Button variant="primary" onClick={() => { setError(''); setConfirmation('apply') }}
          disabled={!!busy || !changed || !!historyIssue || conflict || view.loading || view.refreshing}>Apply changes</Button>
      </div>
    </div>}
    {view.loading && <Empty text="Loading configuration…" />}
    <Notice message={view.error || error} /><Notice message={success} success />
    {document && <fieldset className="form-grid configuration-fields" disabled={!!busy} aria-label="Broker settings">
      {sources.map(([key, title, description]) => {
        const file = key === 'monitoringToml' ? view.data?.monitoringFile : undefined
        return <section className="panel settings-panel" key={key}>
          <h2>{title}</h2><p>{file != null ? 'Set by the deployment monitoring file. Restart the broker to apply file changes.' : description}</p>
          <textarea aria-label={title} className="code-input" rows={8} spellCheck={false} value={file ?? document[key]}
            readOnly={file != null} onChange={event => edit({ [key]: event.target.value })} />
          {key === 'monitoringToml' && <div className="statistics-status">
            {statistics.error ? <Notice message={statistics.error} /> : statistics.data
              ? <><Status value={statistics.data.status} />
                <p>{statistics.data.sampledAtUnixMs != null
                  ? `Last successful sample ${timestamp(statistics.data.sampledAtUnixMs)} · ${statistics.data.targets.length} sampled targets`
                  : statistics.data.status === 'disabled' ? 'Sampling is disabled.' : 'Waiting for the first successful sample.'}</p></>
              : <p>Loading sampler status…</p>}
          </div>}
        </section>
      })}
      <section className="panel settings-panel"><h2>Webhook delivery</h2><p>Configure outbound delivery for one queue or subscription.</p>
        <label className="check"><input type="checkbox" checked={!!webhook} onChange={event => edit({
          webhook: event.target.checked ? { namespace: '', target: '', url: '' } : null,
        })} /> Enable webhook delivery</label>
        {webhook && <div className="stack">
          <Field label="Namespace"><input value={webhook.namespace} onChange={event => edit({ webhook: { ...webhook, namespace: event.target.value } })} /></Field>
          <Field label="Target"><input placeholder="queue:jobs" value={webhook.target} onChange={event => edit({ webhook: { ...webhook, target: event.target.value } })} /></Field>
          <Field label="Webhook URL"><input type="url" value={webhook.url} onChange={event => edit({ webhook: { ...webhook, url: event.target.value } })} /></Field>
        </div>}
      </section>
      <section className="panel settings-panel"><h2>Telemetry history</h2><p>Enter up to 32 targets, one namespace and target per line.</p>
        <textarea aria-label="Telemetry history targets" className="code-input" rows={6} placeholder="production queue:jobs"
          spellCheck={false} aria-invalid={!!historyIssue} aria-describedby={historyIssue ? 'history-target-error' : 'history-target-format'}
          value={historyText ?? document.historyTargets.map(target => `${target.namespace} ${target.target}`).join('\n')}
          onChange={event => {
            const text = event.target.value
            setHistoryText(text)
            edit({ historyTargets: text.split('\n').map(line => line.trim()).filter(Boolean).map(line => {
              const [namespace, ...reference] = line.split(/\s+/)
              return { namespace, target: reference.join(' ') }
            }) })
          }} />
        <p id="history-target-format">Use <code>queue:jobs</code>, <code>topic:events</code> or <code>subscription:events/notifications</code>.</p>
        {historyIssue && <p id="history-target-error" className="form-error">{historyIssue}</p>}
      </section>
      <section className="panel settings-panel"><h2>Deployment</h2><p>Settings supplied by the running installation.</p>
        <dl className="definition">{Object.entries({ ...view.data?.deployment, ...view.data?.limits }).map(([name, value]) =>
          <div key={name}><dt>{name === 'amqpEnabled' ? 'AMQP' : name.replace(/([a-z])([A-Z])/g, '$1 $2')}</dt><dd>{typeof value === 'boolean' ? value ? 'Enabled' : 'Disabled' : value}</dd></div>)}</dl>
    </section>
    </fieldset>}
    <section className="panel data-panel"><div className="table-toolbar"><h2>Revision history</h2></div>
      <Notice message={history.error} />
      <div className="table-wrap"><table><thead><tr><th>Revision</th><th>Saved</th><th>Actor</th><th>Actions</th></tr></thead>
        <tbody>{history.data?.items.map(item => <tr key={item.revision}>
          <td className="mono">{item.revision}</td><td>{timestamp(item.savedAtMs)}</td><td>{item.actor}</td>
          <td>{item.revision === current?.revision ? <Status value="active" />
            : <Button onClick={() => { setRestore(item.revision); setError('') }} disabled={!!busy || conflict || !current}
              variant="ghost"><RotateCcw size={15} aria-hidden /> Restore</Button>}</td>
        </tr>)}</tbody></table></div>
    </section>
    {restore !== undefined && <Modal title={`Restore revision ${restore}?`} close={() => { if (!busy) setRestore(undefined) }}>
      <p>The broker will validate the saved configuration and create a new active revision.{changed && ' Restoring will discard the current draft.'}</p>
      <Notice message={error} />
      {needsSignIn && federated && <ReauthenticateLink />}
      <div className="row-actions"><Button onClick={() => setRestore(undefined)} disabled={!!busy}>Cancel</Button>
        <Button onClick={() => void submit('restore')} variant="primary" disabled={!!busy}>{busy === 'restore' ? 'Restoring…' : 'Restore revision'}</Button></div>
    </Modal>}
    {confirmation && <Modal title={confirmation === 'apply' ? 'Apply configuration changes?' : 'Discard the draft?'}
      close={() => { if (!busy) setConfirmation(undefined) }}>
      <p>{confirmation === 'apply'
        ? 'The broker will validate the draft and make it active as a new revision. You can restore a previous revision from the history.'
        : 'Reloading will replace your local edits with the active configuration.'}</p>
      {confirmation === 'apply' && <Notice message={error} />}
      {confirmation === 'apply' && needsSignIn && federated && <ReauthenticateLink />}
      <div className="row-actions"><Button onClick={() => setConfirmation(undefined)} disabled={!!busy}>Cancel</Button>
        <Button variant="primary" disabled={!!busy} onClick={() => confirmation === 'reload' ? reload() : void submit('apply')}>
          {confirmation === 'reload' ? 'Discard and reload' : busy === 'apply' ? 'Applying…' : 'Apply revision'}
        </Button></div>
    </Modal>}
  </>
}

const entityName = /^[a-z][a-z0-9_-]*(?:\.[a-z0-9_-]+)*$/
const isEntityName = (value: string) => value.length <= 64 && entityName.test(value)

function checkHistory(text: string): string | undefined {
  const targets = new Set<string>()
  for (const [index, raw] of text.split('\n').entries()) {
    const line = raw.trim()
    if (!line) continue
    const [namespace, reference, extra] = line.split(/\s+/)
    const [kind, name, suffix] = (reference ?? '').split(':')
    const names = name?.split('/') ?? []
    const supported = kind === 'queue' || kind === 'topic' || kind === 'subscription'
    if (extra || suffix !== undefined || !isEntityName(namespace) || !supported
      || names.length !== (kind === 'subscription' ? 2 : 1) || !names.every(isEntityName)) {
      return `Line ${index + 1} needs a namespace and a valid target, for example production queue:jobs.`
    }
    const key = `${namespace} ${reference}`
    if (targets.has(key)) return `Line ${index + 1} repeats a target already listed above.`
    targets.add(key)
  }
  if (targets.size > 32) return 'Enter at most 32 history targets.'
}

type AccessRole = { issuer: string; subject: string; role: Role; namespace?: string }
type Roles = { items: AccessRole[]; issuer?: string }
type Issued = { keyId: string; apiKey: string; expiresAtMs?: number | null }

function keyLifetime(seconds: number) {
  const units = [[86400, 'day'], [3600, 'hour'], [60, 'minute'], [1, 'second']] as const
  const [scale, unit] = units.find(([scale]) => seconds % scale === 0) ?? units[3]
  return new Intl.NumberFormat('en', { style: 'unit', unit, unitDisplay: 'long' }).format(seconds / scale)
}

export function AccessView({ auth, managedPolicy, canIssueKeys, keyTtlSeconds, local }: {
  auth: Auth; managedPolicy: boolean; canIssueKeys: boolean; keyTtlSeconds?: number | null; local?: boolean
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
  const [needsSignIn, setNeedsSignIn] = useState(false)
  const [busy, setBusy] = useState(false)
  const brokerAdmin = canAccess(auth, 'admin')
  const adminNamespaces = namespacesWithRole(auth, 'admin')
  const canManageKeys = Boolean(namespace) && canAccess(auth, 'admin', namespace)
  const roles = useLoad<Roles>(brokerAdmin && !local ? '/roles' : null)
  const keys = useLoad<Page<ApiKey>>(canManageKeys ? path('/keys', { namespace, after }) : null)
  useRefreshInterval(keys.refresh, 15_000, canManageKeys && !action)
  const namespaces = useLoad<Page<{ name: string }>>(brokerAdmin ? '/resources?kind=namespace' : null)
  function open(next: NonNullable<typeof action>) {
    setError(''); setNeedsSignIn(false); setIssued(undefined); setAction(next)
  }
  function close() { setError(''); setAction(undefined); setIssued(undefined) }
  async function submit(event: FormEvent) {
    event.preventDefault()
    if (busy || !action) return
    setBusy(true); setError(''); setNeedsSignIn(false)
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
      setError((failure as Error).message)
      setNeedsSignIn(failure instanceof ApiError && failure.code === 'reauthentication_required')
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
      {needsSignIn && managedPolicy && !local && <ReauthenticateLink />}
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

type Prune = { namespace: string; completedBeforeUnixMs: number; afterMessageId: string; scanLimit: number }
type Pruned = { dryRun: boolean; previewToken?: string; scannedMessages: number; eligibleMessages: number; eligibleDeliveries: number;
  deletedMessages: number; deletedDeliveries: number; skippedOversizedFanouts: number; nextAfterMessageId?: string }
export function RetentionView({ auth }: { auth: Auth }) {
  const [namespace, setNamespace] = useState('')
  const [date, setDate] = useState('')
  const [after, setAfter] = useState('0')
  const [limit, setLimit] = useState(100)
  const [resultInput, setResultInput] = useState<Prune>()
  const [result, setResult] = useState<Pruned>()
  const [confirm, setConfirm] = useState(false)
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  async function run(input: Prune, dryRun: boolean) {
    if (!Number.isFinite(input.completedBeforeUnixMs) || input.completedBeforeUnixMs > Date.now() - 7 * 86400_000) {
      setError('Choose a cutoff at least seven days in the past.')
      return
    }
    setBusy(true); setError('')
    if (dryRun) { setResultInput(undefined); setResult(undefined) }
    try {
      const row = await request<Pruned>('/retention', 'POST', { ...input, dryRun, previewToken: dryRun ? undefined : result?.previewToken }, auth.csrf)
      setResult(row); setResultInput(input); setConfirm(false)
    } catch (failure) {
      if (!dryRun) { setConfirm(false); setResult(undefined); setResultInput(undefined) }
      setError((failure as Error).message)
    }
    finally { setBusy(false) }
  }
  const parameters = { namespace: namespace.trim(), completedBeforeUnixMs: new Date(date).valueOf(), afterMessageId: after, scanLimit: limit }
  const currentResult = !!resultInput && JSON.stringify(resultInput) === JSON.stringify(parameters)
  const canApply = currentResult && result?.dryRun && result.previewToken && result.eligibleMessages > 0 && canAccess(auth, 'admin', parameters.namespace)
  return <>
    <div className="page-heading"><div><h1>Retention</h1><p>Preview and prune fully completed messages outside the retention window.</p></div></div>
    <AutomaticRetention auth={auth} />
    <section className="panel settings-panel">
      <h2>Prune a namespace</h2><p>The cutoff must be at least seven days old. Open, dead-lettered and deduplicated messages are protected.</p>
      <form className="filter-grid" onSubmit={event => { event.preventDefault(); void run(parameters, true) }}>
        <Field label="Namespace"><input value={namespace} onChange={event => setNamespace(event.target.value)} required disabled={busy} /></Field>
        <Field label="Completed before (local time)"><input type="datetime-local" value={date}
          onChange={event => setDate(event.target.value)} required disabled={busy} /></Field>
        <Field label="After message ID"><input inputMode="numeric" pattern="[0-9]+" value={after}
          onChange={event => setAfter(event.target.value)} required disabled={busy} /></Field>
        <Field label="Scan limit"><input type="number" min={1} max={100} value={limit}
          onChange={event => setLimit(Number(event.target.value))} required disabled={busy} /></Field>
        <Button variant="primary" type="submit" disabled={busy || !parameters.namespace || !canAccess(auth, 'operator', parameters.namespace)}>{busy && !confirm ? 'Previewing…' : 'Preview'}</Button>
      </form>
      <Notice message={error} />
    </section>
    {result && <section className="panel settings-panel"><h2>{result.dryRun ? 'Preview results' : 'Prune results'}</h2>
      {resultInput && <p>{resultInput.namespace} · Completed before {timestamp(resultInput.completedBeforeUnixMs)} · After ID {resultInput.afterMessageId}</p>}
      {!currentResult && <p className="form-error" role="status">Inputs changed. Run a new preview to use these settings.</p>}
      <dl className="definition">
        <div><dt>Scanned messages</dt><dd>{result.scannedMessages}</dd></div><div><dt>Eligible messages</dt><dd>{result.eligibleMessages}</dd></div>
        <div><dt>Eligible deliveries</dt><dd>{result.eligibleDeliveries}</dd></div><div><dt>Deleted messages</dt><dd>{result.deletedMessages}</dd></div>
        <div><dt>Deleted deliveries</dt><dd>{result.deletedDeliveries}</dd></div><div><dt>Skipped oversized fan-outs</dt><dd>{result.skippedOversizedFanouts}</dd></div>
      </dl>
      <div className="row-actions">
        {result.nextAfterMessageId && <Button onClick={() => {
          const cursor = result.nextAfterMessageId!
          setAfter(cursor); void run({ ...parameters, afterMessageId: cursor }, true)
        }} disabled={busy || !currentResult}>Preview next page</Button>}
        {canApply && <Button variant="danger" disabled={busy} onClick={() => setConfirm(true)}>
          <Trash2 size={16} /> Apply prune</Button>}
      </div>
    </section>}
    {confirm && canApply && resultInput && <Modal title="Permanently prune messages?" close={() => { if (!busy) setConfirm(false) }}>
      <p>The preview found {result.eligibleMessages} eligible messages in <strong>{resultInput.namespace}</strong>. The broker checks this page again before deleting messages and their deliveries.</p><Notice message={error} />
      <div className="row-actions"><Button onClick={() => setConfirm(false)} disabled={busy}>Cancel</Button>
        <Button variant="danger" disabled={busy} onClick={() => void run(resultInput, false)}>{busy ? 'Deleting…' : 'Delete eligible messages'}</Button></div>
    </Modal>}
  </>
}

type AuditRow = { id: string; timeMs: number; actor: string; action: string; target: string }
const emptyAuditFilters = { actor: '', action: '', target: '' }
export function AuditView() {
  const [cursors, setCursors] = useState<string[]>([])
  const [filters, setFilters] = useState(emptyAuditFilters)
  const [applied, setApplied] = useState(emptyAuditFilters)
  const history = useLoad<Page<AuditRow>>(path('/audit', { ...applied, before: cursors.at(-1) }))
  const filtered = Object.values(applied).some(Boolean)
  return <>
    <div className="page-heading"><div><h1>Audit log</h1><p>Review administrative changes, retention actions and payload access.</p></div>
      <Refresh run={history.refresh} busy={history.loading || history.refreshing} /></div>
    <Notice message={history.error} />
    <section className="panel data-panel">
      <form className="table-toolbar audit-filters" onSubmit={event => {
        event.preventDefault()
        setCursors([])
        setApplied({ actor: filters.actor.trim(), action: filters.action.trim(), target: filters.target.trim() })
      }}>
        <Field label="Actor"><input value={filters.actor} onChange={event => setFilters({ ...filters, actor: event.target.value })} maxLength={128} /></Field>
        <Field label="Action"><input value={filters.action} onChange={event => setFilters({ ...filters, action: event.target.value })} maxLength={128} /></Field>
        <Field label="Target"><input value={filters.target} onChange={event => setFilters({ ...filters, target: event.target.value })} maxLength={128} /></Field>
        <Button type="submit">Apply filters</Button>
        {(filtered || Object.values(filters).some(Boolean)) && <Button variant="ghost" onClick={() => {
          setCursors([]); setFilters(emptyAuditFilters); setApplied(emptyAuditFilters)
        }}>Clear filters</Button>}
      </form>
      {filtered && <ul className="filter-summary" aria-label="Applied audit filters">
        {Object.entries(applied).filter(([, value]) => value).map(([field, value]) => <li key={field}>{field} <strong>{value}</strong></li>)}
      </ul>}
      {history.data?.items.length ? <div className="table-wrap"><table><thead><tr><th>Time</th><th>Actor</th><th>Action</th><th>Target</th></tr></thead>
        <tbody>{history.data.items.map(item => <tr key={item.id}><td>{timestamp(item.timeMs)}</td>
          <td>{item.actor}</td><td className="mono">{item.action}</td><td className="mono">{item.target}</td></tr>)}</tbody></table></div>
        : !history.error && <Empty text={history.loading ? 'Loading the audit log…'
          : filtered ? 'No audit events match the applied filters.' : 'No audit events to display.'} />}
      {(history.data || cursors.length > 0) && <Pager cursors={cursors} next={history.data?.nextBefore}
        update={setCursors} loading={history.loading || history.refreshing} count={history.data?.items.length} />}
    </section>
  </>
}

type DiagnosticPage = Page<Diagnostic> & {
  capture?: { status: 'initializing' | 'fresh' | 'stale' | 'unavailable'; lastPersistedAtMs: number | null; droppedEvents: number }
}
const diagnosticComponents = { broker: 'Broker', http: 'HTTP', amqp: 'AMQP', storage: 'Storage', webhook: 'Webhooks' }
type DiagnosticComponent = keyof typeof diagnosticComponents

function diagnosticTime(value: string | null) {
  if (!value || !/^\d+$/.test(value)) return ''
  const date = new Date(Number(value))
  return Number.isFinite(date.getTime()) && date.getUTCFullYear() <= 9999 ? date.toISOString().slice(0, -1) : ''
}

function parseDiagnosticTime(value: string) {
  return value ? Date.parse(value + 'Z') : undefined
}

export function TelemetryView({ params }: { params: URLSearchParams }) {
  const [kind, setKind] = useState<'log' | 'trace'>('log')
  const [level, setLevel] = useState('')
  const [traceId, setTraceId] = useState('')
  const [appliedTraceId, setAppliedTraceId] = useState('')
  const [component, setComponent] = useState(() => {
    const value = params.get('component') ?? ''
    return Object.hasOwn(diagnosticComponents, value) ? value : ''
  })
  const [from, setFrom] = useState(() => diagnosticTime(params.get('fromMs')))
  const [to, setTo] = useState(() => diagnosticTime(params.get('toMs')))
  const [timeFilter, setTimeFilter] = useState(() => ({ fromMs: parseDiagnosticTime(from), toMs: parseDiagnosticTime(to) }))
  const [filterError, setFilterError] = useState('')
  const [before, setBefore] = useState<string>()
  const [detail, setDetail] = useState<Diagnostic>()
  const [live, setLive] = useState(true)
  const rows = useLoad<DiagnosticPage>(path('/telemetry/diagnostics', {
    kind, component, ...timeFilter, level: kind === 'log' ? level : undefined, traceId: appliedTraceId, before,
  }))
  useRefreshInterval(rows.refresh, 5000, !before && live && !detail)
  const capture = rows.data?.capture
  function applyTimeFilter(event: FormEvent) {
    event.preventDefault()
    const fromMs = parseDiagnosticTime(from)
    const toMs = parseDiagnosticTime(to)
    if ((fromMs != null && (!Number.isFinite(fromMs) || fromMs < 0))
      || (toMs != null && (!Number.isFinite(toMs) || toMs < 0))
      || (fromMs != null && toMs != null && fromMs > toMs)) {
      setFilterError('Enter valid times with the start at or before the end.')
      return
    }
    setBefore(undefined); setFilterError(''); setTimeFilter({ fromMs, toMs })
  }
  function filterTrace(id: string) {
    setTraceId(id); setAppliedTraceId(id.toLowerCase()); setBefore(undefined)
  }
  function exportRows() {
    const url = URL.createObjectURL(new Blob([JSON.stringify(rows.data?.items ?? [], null, 2)], { type: 'application/json' }))
    const link = window.document.createElement('a')
    link.href = url; link.download = `spool-${kind}s.json`; link.click()
    window.setTimeout(() => URL.revokeObjectURL(url), 1000)
  }
  return <>
    <div className="page-heading"><div><h1>Diagnostics</h1><p>Inspect a local, redacted selection of broker logs and sampled spans. Use the external telemetry backend for wider context.</p></div>
      <div className="heading-actions"><label className="check"><input type="checkbox" checked={live} onChange={event => setLive(event.target.checked)} /> Live refresh</label>
        <Refresh run={rows.refresh} /><Button onClick={exportRows} disabled={!rows.data?.items.length}><Download size={15} /> Export page</Button></div>
    </div>
    <Notice message={rows.error} />
    {capture && (capture.status !== 'fresh' || capture.droppedEvents > 0) && <p className="scope-banner" role="status">
      {capture.status === 'initializing' && 'Waiting for the first diagnostics write.'}
      {capture.status === 'unavailable' && 'Diagnostics capture could not write to local storage.'}
      {capture.status === 'stale' && 'Diagnostics capture is behind.'}
      {capture.status !== 'fresh' && capture.lastPersistedAtMs != null && ` Last successful write ${timestamp(capture.lastPersistedAtMs)}.`}
      {capture.droppedEvents > 0 && ` ${number.format(capture.droppedEvents)} events dropped since broker startup.`}
    </p>}
    <section className="panel data-panel" aria-label="Diagnostic events"><div className="table-toolbar">
      <div className="segmented" aria-label="Signal">
        <button aria-pressed={kind === 'log'} className={kind === 'log' ? 'selected' : ''} onClick={() => { setBefore(undefined); setKind('log') }}>Logs</button>
        <button aria-pressed={kind === 'trace'} className={kind === 'trace' ? 'selected' : ''} onClick={() => { setBefore(undefined); setKind('trace') }}>Trace spans</button>
      </div>
      <div className="heading-actions">
        <Field label="Component"><select value={component} onChange={event => {
          setBefore(undefined); setComponent(event.target.value)
        }}><option value="">All components</option>
          {Object.entries(diagnosticComponents).map(([id, name]) => <option value={id} key={id}>{name}</option>)}
        </select></Field>
        {kind === 'log' && <Field label="Severity"><select value={level} onChange={event => { setBefore(undefined); setLevel(event.target.value) }}>
          <option value="">All levels</option><option>INFO</option><option>WARN</option><option>ERROR</option></select></Field>}
        <form className="heading-actions" onSubmit={event => { event.preventDefault(); filterTrace(traceId.trim()) }}>
          <Field label="Trace ID"><input value={traceId} maxLength={32} pattern="[0-9a-fA-F]{32}" title="Enter exactly 32 hexadecimal characters"
            onChange={event => setTraceId(event.target.value)} placeholder="32 hexadecimal characters" /></Field>
          <Button type="submit">Apply trace filter</Button>
          {appliedTraceId && <Button variant="ghost" onClick={() => filterTrace('')}>Clear trace filter</Button>}
        </form>
      </div>
    </div>
      <form className="diagnostic-filters" aria-label="Diagnostic time range" onSubmit={applyTimeFilter}>
        <Field label="From (UTC)"><input type="datetime-local" step="0.001" value={from} onChange={event => setFrom(event.target.value)} /></Field>
        <Field label="To (UTC)"><input type="datetime-local" step="0.001" value={to} onChange={event => setTo(event.target.value)} /></Field>
        <Button type="submit">Apply time range</Button>
        {(from || to || timeFilter.fromMs != null || timeFilter.toMs != null) && <Button variant="ghost" onClick={() => {
          setBefore(undefined); setFrom(''); setTo(''); setTimeFilter({ fromMs: undefined, toMs: undefined }); setFilterError('')
        }}>Clear time range</Button>}
      </form>
      <Notice message={filterError} />
      {(timeFilter.fromMs != null || timeFilter.toMs != null) && <p className="sample-time">
        {timeFilter.fromMs != null ? timestamp(timeFilter.fromMs) : 'Start of retained history'} to {timeFilter.toMs != null ? timestamp(timeFilter.toMs) : 'now'} (local time)
      </p>}
      {appliedTraceId && <p className="sample-time">Filtered to trace <code>{appliedTraceId}</code></p>}
      {rows.data?.items.length ? <div className="table-wrap"><table><thead><tr><th>Time</th><th>{kind === 'log' ? 'Severity' : 'Span duration'}</th><th>{kind === 'log' ? 'Message' : 'Span'}</th><th>Trace</th></tr></thead>
        <tbody>{rows.data.items.map(item => <tr key={item.id}><td>{timestamp(item.timeMs)}</td>
          <td>{item.level ? <Status value={item.level.toLowerCase()} /> : item.data.durationMs == null ? '—' : `${number.format(item.data.durationMs)} ms`}</td>
          <td><button className="table-link" onClick={() => setDetail(item)}>{item.data.message ?? item.data.name}</button>
            {item.data.attributes?.['request.duration_ms'] != null && <small>Receive request {number.format(Number(item.data.attributes['request.duration_ms']))} ms including wait</small>}
            {item.data.component && <small>{diagnosticComponents[item.data.component as DiagnosticComponent]}</small>}
            {item.data.fields?.reason && <small>{item.data.fields.reason.replaceAll('_', ' ')}
              {item.data.fields.occurrences && ` · ${item.data.fields.occurrences} repeats`}</small>}</td>
          <td>{item.traceId && <button className="table-link mono" onClick={() => {
            filterTrace(item.traceId!); setComponent(''); setKind('trace')
            setFrom(''); setTo(''); setFilterError('')
            setTimeFilter({ fromMs: undefined, toMs: undefined })
          }}>{item.traceId}</button>}</td>
        </tr>)}</tbody></table></div> : !rows.error && <Empty text={rows.loading ? 'Loading diagnostics…' : 'No diagnostic events match this view.'} />}
      <div className="pager">{before && <Button onClick={() => setBefore(undefined)}>Latest</Button>}<Next cursor={rows.data?.nextBefore} move={setBefore} /></div>
    </section>
    {detail && <Modal title="Diagnostic details" close={() => setDetail(undefined)}>
      <div className="stack"><p><Shield size={14} /> Captured at {timestamp(detail.timeMs)}</p><pre className="payload">{JSON.stringify(detail, null, 2)}</pre></div>
    </Modal>}
  </>
}
