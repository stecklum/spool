import { useEffect, useState, type FormEvent } from 'react'
import { Check, Download, Plus, RotateCcw, Shield, Trash2 } from 'lucide-react'
import { Button, Empty, Field, Modal, Next, Notice, Refresh, Status } from './components'
import { path, request, timestamp, useLoad, type ApiKey, type Diagnostic, type Document, type Page, type Revision, type Role } from './api'

type Auth = { role: Role; csrf: string }
type Configuration = { configuration: Revision; deployment: Record<string, string>; limits: Record<string, number> }
type RevisionInfo = { revision: number; savedAtMs: number; actor: string }
const sources = [
  ['authorizationToml', 'Application authorization', 'Manage application identities and resource permissions.'],
  ['oauth2Toml', 'Broker OAuth 2.0', 'Configure machine token validation and application bindings.'],
  ['monitoringToml', 'Statistics monitoring', 'Choose the targets exported through the broker statistics endpoint.'],
] as const

export function ConfigurationView({ auth }: { auth: Auth }) {
  const view = useLoad<Configuration>('/configuration')
  const history = useLoad<Page<RevisionInfo>>('/configuration/revisions')
  const [draft, setDraft] = useState<Revision>()
  const [historyText, setHistoryText] = useState<string>()
  const [restore, setRestore] = useState<number>()
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const [success, setSuccess] = useState('')
  const active = draft ?? view.data?.configuration
  const document = active?.document
  const webhook = document?.webhook
  function edit(patch: Partial<Document>) {
    if (active) setDraft({ ...active, document: { ...active.document, ...patch } })
  }
  async function submit(action: 'validate' | 'apply' | 'restore') {
    if (!active) return
    setBusy(true); setError(''); setSuccess('')
    try {
      if (action === 'validate') {
        await request('/configuration/validate', 'POST', active.document, auth.csrf)
        setSuccess('The configuration is valid.')
      } else {
        const updated = action === 'apply'
          ? await request<Revision>('/configuration', 'PUT', active, auth.csrf)
          : await request<Revision>(`/configuration/revisions/${restore}/restore`, 'POST', { revision: view.data?.configuration.revision }, auth.csrf)
        setDraft(updated); setHistoryText(undefined); setRestore(undefined); view.refresh(); history.refresh()
        setSuccess(`Revision ${updated.revision} is active.`)
      }
    } catch (failure) { setError((failure as Error).message) }
    finally { setBusy(false) }
  }
  return <>
    <div className="page-heading"><div><h1>Configuration</h1><p>Validate, apply and restore broker configuration revisions.</p></div>
      {active && <div className="heading-actions"><Button onClick={() => { setDraft(undefined); setHistoryText(undefined); view.refresh() }}>Reload</Button>
        <Button onClick={() => void submit('validate')} disabled={busy}><Check size={16} /> Validate</Button>
        <Button variant="primary" onClick={() => void submit('apply')} disabled={busy}>Apply changes</Button></div>}
    </div>
    <Notice message={view.error || error} /><Notice message={success} success />
    {document && <div className="form-grid">
      {sources.map(([key, title, description]) => <section className="panel settings-panel" key={key}>
        <h2>{title}</h2><p>{description}</p>
        <textarea aria-label={title} className="code-input" rows={8} spellCheck={false} value={document[key]}
          onChange={event => edit({ [key]: event.target.value })} />
      </section>)}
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
          value={historyText ?? document.historyTargets.map(target => `${target.namespace} ${target.target}`).join('\n')}
          onChange={event => {
            const text = event.target.value
            setHistoryText(text)
            edit({ historyTargets: text.split('\n').map(line => line.trim()).filter(Boolean).map(line => {
              const [namespace, ...reference] = line.split(/\s+/)
              return { namespace, target: reference.join(' ') }
            }) })
          }} />
      </section>
      <section className="panel settings-panel"><h2>Deployment</h2><p>Settings supplied by the running installation.</p>
        <dl className="definition">{Object.entries({ ...view.data?.deployment, ...view.data?.limits }).map(([name, value]) =>
          <div key={name}><dt>{name.replace(/([a-z])([A-Z])/g, '$1 $2')}</dt><dd>{value}</dd></div>)}</dl>
    </section>
    </div>}
    <section className="panel data-panel"><div className="table-toolbar"><h2>Revision history</h2></div>
      <Notice message={history.error} />
      <div className="table-wrap"><table><thead><tr><th>Revision</th><th>Saved</th><th>Actor</th><th>Actions</th></tr></thead>
        <tbody>{history.data?.items.map(item => <tr key={item.revision}>
          <td className="mono">{item.revision}</td><td>{timestamp(item.savedAtMs)}</td><td>{item.actor}</td>
          <td>{item.revision === view.data?.configuration.revision ? <Status value="active" />
            : <Button onClick={() => { setRestore(item.revision); setError('') }} variant="ghost"><RotateCcw size={15} /> Restore</Button>}</td>
        </tr>)}</tbody></table></div>
    </section>
    {restore !== undefined && <Modal title={`Restore revision ${restore}?`} close={() => setRestore(undefined)}>
      <p>The broker will validate the saved configuration and create a new active revision.</p>
      <Notice message={error} />
      <div className="row-actions"><Button onClick={() => setRestore(undefined)}>Cancel</Button>
        <Button onClick={() => void submit('restore')} variant="primary" disabled={busy}>Restore revision</Button></div>
    </Modal>}
  </>
}

type AccessRole = { issuer: string; subject: string; role: Role }
type Roles = { items: AccessRole[]; issuer?: string }
type Issued = { keyId: string; apiKey: string }
export function AccessView({ auth }: { auth: Auth }) {
  const [namespace, setNamespace] = useState('')
  const [after, setAfter] = useState<string>()
  const [application, setApplication] = useState('')
  const [subject, setSubject] = useState('')
  const [role, setRole] = useState<Role>('viewer')
  const [action, setAction] = useState<'issue' | 'revoke' | 'remove' | 'role'>()
  const [key, setKey] = useState<ApiKey>()
  const [issued, setIssued] = useState<Issued>()
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  const roles = useLoad<Roles>('/roles')
  const keys = useLoad<Page<ApiKey>>(namespace ? path('/keys', { namespace, after }) : null)
  const namespaces = useLoad<Page<{ name: string }>>('/resources?kind=namespace')
  function open(next: NonNullable<typeof action>) { setError(''); setAction(next) }
  function close() { setError(''); setAction(undefined); setIssued(undefined) }
  async function submit(event: FormEvent) {
    event.preventDefault(); setBusy(true); setError('')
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
    } catch (failure) { setError((failure as Error).message) }
    finally { setBusy(false) }
  }
  return <>
    <div className="page-heading"><div><h1>Access</h1><p>Manage application credentials and console permissions.</p></div></div>
    <section className="panel data-panel"><div className="table-toolbar"><h2>Application API keys</h2>
      <div className="heading-actions"><Field label="Namespace"><input list="access-namespaces" value={namespace} placeholder="Choose a namespace"
        onChange={event => { setNamespace(event.target.value); setAfter(undefined) }} /></Field>
      <datalist id="access-namespaces">{namespaces.data?.items.map(item => <option key={item.name} value={item.name} />)}</datalist>
      <Button onClick={() => open('issue')} disabled={!namespace} variant="primary"><Plus size={16} /> Issue key</Button></div></div>
      <Notice message={keys.error} />
      {keys.data?.items.length ? <div className="table-wrap"><table><thead><tr><th>Key ID</th><th>Application</th><th>Issued</th><th>Status</th><th>Actions</th></tr></thead>
        <tbody>{keys.data.items.map(item => <tr key={item.keyId}><td className="mono">{item.keyId}</td><td>{item.application}</td>
          <td>{timestamp(item.createdAtMs)}</td><td><Status value={item.revokedAtMs ? 'revoked' : 'active'} /></td>
          <td>{!item.revokedAtMs && <Button onClick={() => { setKey(item); open('revoke') }} variant="ghost">Revoke</Button>}</td></tr>)}</tbody>
      </table></div> : <Empty text={namespace ? 'No API keys to display.' : 'Enter a namespace to find its keys.'} />}
      <div className="pager"><Next cursor={keys.data?.nextAfter} move={setAfter} /></div>
    </section>
    <section className="panel data-panel"><div className="table-toolbar"><div><h2>Console roles</h2>
      <p>{roles.data?.issuer ?? 'Configure an OIDC issuer to grant access to users.'}</p></div>
      {roles.data?.issuer && <Button variant="primary" onClick={() => { setSubject(''); setRole('viewer'); open('role') }}>
        <Plus size={16} /> Assign role</Button>}</div>
      <Notice message={roles.error} />
      {roles.data?.items.length ? <div className="table-wrap"><table><thead><tr><th>Subject</th><th>Role</th><th>Actions</th></tr></thead>
        <tbody>{roles.data.items.map(item => <tr key={item.issuer + item.subject}><td className="mono">{item.subject}</td><td><Status value={item.role} /></td>
          <td><div className="row-actions"><Button variant="ghost" onClick={() => { setSubject(item.subject); setRole(item.role); open('role') }}>Edit role</Button>
            <Button variant="ghost" onClick={() => { setSubject(item.subject); open('remove') }}>Remove</Button></div></td></tr>)}</tbody>
      </table></div> : <Empty text="No console roles assigned." />}
    </section>
    {action && <Modal title={action === 'issue' ? 'Issue API key' : action === 'revoke' ? 'Revoke API key' : action === 'remove' ? 'Remove console role' : 'Assign console role'} close={close}>
      <Notice message={error} />
      {issued ? <div className="stack"><p>Save this credential now. It is shown once.</p>
        <Field label="API key"><textarea readOnly value={issued.apiKey} rows={3} className="code-input" /></Field>
        <Button onClick={close}>Done</Button>
      </div> : <form className="stack" onSubmit={submit}>
        {action === 'issue' && <Field label="Application"><input value={application} required onChange={event => setApplication(event.target.value)} /></Field>}
        {action === 'revoke' && <p>Revoke key <code>{key?.keyId}</code> for {key?.application}?</p>}
        {action === 'remove' && <p>Remove access for <code>{subject}</code>?</p>}
        {action === 'role' && <>
          <Field label="OIDC subject"><input value={subject} required maxLength={256} onChange={event => setSubject(event.target.value)} /></Field>
          <Field label="Role"><select value={role} onChange={event => setRole(event.target.value as Role)}>
            <option value="viewer">Viewer</option><option value="operator">Operator</option><option value="admin">Admin</option></select></Field>
        </>}
        <div className="row-actions"><Button onClick={close}>Cancel</Button><Button disabled={busy} type="submit"
          variant={action === 'revoke' || action === 'remove' ? 'danger' : 'primary'}>{action === 'revoke' ? 'Revoke' : action === 'remove' ? 'Remove' : 'Save'}</Button></div>
      </form>}
    </Modal>}
  </>
}

type Prune = { namespace: string; completedBeforeUnixMs: number; afterMessageId: string; scanLimit: number }
type Pruned = { dryRun: boolean; scannedMessages: number; eligibleMessages: number; eligibleDeliveries: number;
  deletedMessages: number; deletedDeliveries: number; skippedOversizedFanouts: number; nextAfterMessageId?: string }
export function RetentionView({ auth }: { auth: Auth }) {
  const [namespace, setNamespace] = useState('')
  const [date, setDate] = useState('')
  const [after, setAfter] = useState('0')
  const [limit, setLimit] = useState(100)
  const [preview, setPreview] = useState<Prune>()
  const [result, setResult] = useState<Pruned>()
  const [confirm, setConfirm] = useState(false)
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  async function run(input: Prune, dryRun: boolean) {
    setBusy(true); setError('')
    if (dryRun) { setPreview(undefined); setResult(undefined) }
    try {
      const row = await request<Pruned>('/retention', 'POST', { ...input, dryRun }, auth.csrf)
      setResult(row); setPreview(dryRun ? input : undefined); setConfirm(false)
    } catch (failure) { setError((failure as Error).message) }
    finally { setBusy(false) }
  }
  const parameters = { namespace, completedBeforeUnixMs: new Date(date).valueOf(), afterMessageId: after, scanLimit: limit }
  const validPreview = preview && JSON.stringify(preview) === JSON.stringify(parameters)
  return <>
    <div className="page-heading"><div><h1>Retention</h1><p>Preview and prune fully completed messages outside the retention window.</p></div></div>
    <section className="panel settings-panel">
      <h2>Prune a namespace</h2><p>The cutoff must be at least seven days old. Open, dead-lettered and deduplicated messages are protected.</p>
      <form className="filter-grid" onSubmit={event => { event.preventDefault(); void run(parameters, true) }}>
        <Field label="Namespace"><input value={namespace} onChange={event => setNamespace(event.target.value)} required /></Field>
        <Field label="Completed before"><input type="datetime-local" value={date} onChange={event => setDate(event.target.value)} required /></Field>
        <Field label="After message ID"><input inputMode="numeric" pattern="[0-9]+" value={after} onChange={event => setAfter(event.target.value)} required /></Field>
        <Field label="Scan limit"><input type="number" min={1} max={100} value={limit} onChange={event => setLimit(Number(event.target.value))} required /></Field>
        <Button variant="primary" type="submit" disabled={busy}>Preview</Button>
      </form>
      <Notice message={error} />
    </section>
    {result && <section className="panel settings-panel"><h2>{result.dryRun ? 'Preview results' : 'Prune results'}</h2>
      <dl className="definition">
        <div><dt>Scanned messages</dt><dd>{result.scannedMessages}</dd></div><div><dt>Eligible messages</dt><dd>{result.eligibleMessages}</dd></div>
        <div><dt>Eligible deliveries</dt><dd>{result.eligibleDeliveries}</dd></div><div><dt>Deleted messages</dt><dd>{result.deletedMessages}</dd></div>
        <div><dt>Deleted deliveries</dt><dd>{result.deletedDeliveries}</dd></div><div><dt>Skipped oversized fan-outs</dt><dd>{result.skippedOversizedFanouts}</dd></div>
      </dl>
      <div className="row-actions">
        {result.nextAfterMessageId && <Button onClick={() => {
          const cursor = result.nextAfterMessageId!
          setAfter(cursor); void run({ ...parameters, afterMessageId: cursor }, true)
        }} disabled={busy}>Preview next page</Button>}
        {auth.role === 'admin' && validPreview && result.eligibleMessages > 0 && <Button variant="danger" onClick={() => setConfirm(true)}>
          <Trash2 size={16} /> Apply prune</Button>}
      </div>
    </section>}
    {confirm && preview && <Modal title="Permanently prune messages?" close={() => setConfirm(false)}>
      <p>The broker checks the selected page again before deleting eligible messages and their deliveries.</p><Notice message={error} />
      <div className="row-actions"><Button onClick={() => setConfirm(false)}>Cancel</Button>
        <Button variant="danger" disabled={busy} onClick={() => void run(preview, false)}>Delete eligible messages</Button></div>
    </Modal>}
  </>
}

type AuditRow = { id: string; timeMs: number; actor: string; action: string; target: string }
export function AuditView() {
  const [before, setBefore] = useState<string>()
  const history = useLoad<Page<AuditRow>>(path('/audit', { before }))
  return <>
    <div className="page-heading"><div><h1>Audit log</h1><p>Review administrative changes, retention actions and payload access.</p></div>
      <Refresh run={() => { setBefore(undefined); history.refresh() }} /></div>
    <Notice message={history.error} />
    <section className="panel data-panel">
      {history.data?.items.length ? <div className="table-wrap"><table><thead><tr><th>Time</th><th>Actor</th><th>Action</th><th>Target</th></tr></thead>
        <tbody>{history.data.items.map(item => <tr key={item.id}><td>{timestamp(item.timeMs)}</td>
          <td>{item.actor}</td><td className="mono">{item.action}</td><td className="mono">{item.target}</td></tr>)}</tbody></table></div>
        : <Empty text={history.loading ? 'Loading the audit log…' : 'No audit events to display.'} />}
      <div className="pager">{before && <Button onClick={() => setBefore(undefined)}>Latest</Button>}
        <Next cursor={history.data?.nextBefore} move={setBefore} /></div>
    </section>
  </>
}

export function TelemetryView() {
  const [kind, setKind] = useState<'log' | 'trace'>('log')
  const [level, setLevel] = useState('')
  const [traceId, setTraceId] = useState('')
  const [before, setBefore] = useState<string>()
  const [detail, setDetail] = useState<Diagnostic>()
  const [live, setLive] = useState(true)
  const rows = useLoad<Page<Diagnostic>>(path('/telemetry/diagnostics', { kind, level: kind === 'log' ? level : undefined, traceId: traceId.length === 32 ? traceId : undefined, before }))
  useEffect(() => {
    if (before || !live) return
    const timer = window.setInterval(rows.refresh, 5000)
    return () => window.clearInterval(timer)
  }, [before, live, rows.refresh])
  function exportRows() {
    const url = URL.createObjectURL(new Blob([JSON.stringify(rows.data?.items ?? [], null, 2)], { type: 'application/json' }))
    const link = window.document.createElement('a')
    link.href = url; link.download = `spool-${kind}s.json`; link.click()
    window.setTimeout(() => URL.revokeObjectURL(url), 1000)
  }
  return <>
    <div className="page-heading"><div><h1>Diagnostics</h1><p>Inspect recent broker logs and sampled request traces.</p></div>
      <div className="heading-actions"><label className="check"><input type="checkbox" checked={live} onChange={event => setLive(event.target.checked)} /> Live refresh</label>
        <Refresh run={rows.refresh} /><Button onClick={exportRows} disabled={!rows.data?.items.length}><Download size={15} /> Export page</Button></div>
    </div>
    <Notice message={rows.error} />
    <section className="panel data-panel"><div className="table-toolbar">
      <div className="segmented" aria-label="Signal">
        <button className={kind === 'log' ? 'selected' : ''} onClick={() => { setBefore(undefined); setKind('log') }}>Logs</button>
        <button className={kind === 'trace' ? 'selected' : ''} onClick={() => { setBefore(undefined); setKind('trace') }}>Trace spans</button>
      </div>
      <div className="heading-actions">
        {kind === 'log' && <Field label="Severity"><select value={level} onChange={event => { setBefore(undefined); setLevel(event.target.value) }}>
          <option value="">All levels</option><option>INFO</option><option>WARN</option><option>ERROR</option></select></Field>}
        <Field label="Trace ID"><input value={traceId} maxLength={32}
          onChange={event => { setBefore(undefined); setTraceId(event.target.value.replace(/[^0-9a-f]/gi, '')) }} placeholder="32 hexadecimal characters" /></Field>
      </div>
    </div>
      {rows.data?.items.length ? <div className="table-wrap"><table><thead><tr><th>Time</th><th>{kind === 'log' ? 'Severity' : 'Duration'}</th><th>{kind === 'log' ? 'Message' : 'Span'}</th><th>Trace</th></tr></thead>
        <tbody>{rows.data.items.map(item => <tr key={item.id}><td>{timestamp(item.timeMs)}</td>
          <td>{item.level ? <Status value={item.level.toLowerCase()} /> : `${item.data.durationMs?.toFixed(2) ?? '—'} ms`}</td>
          <td><button className="table-link" onClick={() => setDetail(item)}>{item.data.message ?? item.data.name}</button></td>
          <td>{item.traceId && <button className="table-link mono" onClick={() => { setBefore(undefined); setTraceId(item.traceId!); setKind('trace') }}>{item.traceId}</button>}</td>
        </tr>)}</tbody></table></div> : <Empty text={rows.loading ? 'Loading diagnostics…' : 'No diagnostic events match this view.'} />}
      <div className="pager">{before && <Button onClick={() => setBefore(undefined)}>Latest</Button>}<Next cursor={rows.data?.nextBefore} move={setBefore} /></div>
    </section>
    {detail && <Modal title="Diagnostic details" close={() => setDetail(undefined)}>
      <div className="stack"><p><Shield size={14} /> Captured at {timestamp(detail.timeMs)}</p><pre className="payload">{JSON.stringify(detail, null, 2)}</pre></div>
    </Modal>}
  </>
}
