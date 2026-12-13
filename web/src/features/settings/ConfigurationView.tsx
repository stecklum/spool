import { type ReactNode, useState } from 'react'
import { RotateCcw, Check } from 'lucide-react'
import { Button, Empty, Field, Modal, Notice, Status } from '../../components'
import type { Page, Auth, Document, Revision } from '../../api/contracts'
import { useLoad } from '../../hooks/useLoad'
import { useRefreshInterval } from '../../hooks/useRefreshInterval'
import { request } from '../../api/client'
import { timestamp } from '../../formatting'
import { ApiError } from '../../api/errors'

type Configuration = { configuration: Revision; deployment: Record<string, string | boolean>; limits: Record<string, number>; monitoringFile?: string | null }
type Statistics = { status: 'fresh' | 'stale' | 'unavailable' | 'disabled'; sampledAtUnixMs: number | null;
  targets: { namespace: string; target: string }[] }
type RevisionInfo = { revision: number; savedAtMs: number; actor: string }
const configSources = [
  ['authorizationToml', 'Application authorization', 'Manage application identities and resource permissions.'],
  ['oauth2Toml', 'Broker OAuth 2.0', 'Configure machine token validation and application bindings.'],
  ['monitoringToml', 'Statistics monitoring', 'Choose the targets sampled for operational metrics.'],
] as const

export function ConfigurationView({ auth, managedPolicy, confirmationAction }: { auth: Auth; managedPolicy: boolean; confirmationAction: ReactNode }) {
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
  const [challengedSession, setChallengedSession] = useState<string>()
  const challenge = challengedSession === auth.csrf
    ? <><Notice message="Sign in again before making this change." />{confirmationAction}</>
    : null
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
    setBusy(action); setError(''); setSuccess(''); setChallengedSession(undefined)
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
        if (failure instanceof ApiError && failure.code === 'reauthentication_required') setChallengedSession(auth.csrf)
        else setError((failure as Error).message)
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
        <Button variant="primary" onClick={() => { setError(''); setChallengedSession(undefined); setConfirmation('apply') }}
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
            : <Button onClick={() => { setRestore(item.revision); setError(''); setChallengedSession(undefined) }} disabled={!!busy || conflict || !current}
              variant="ghost"><RotateCcw size={15} aria-hidden /> Restore</Button>}</td>
        </tr>)}</tbody></table></div>
    </section>
    {restore !== undefined && <Modal title={`Restore revision ${restore}?`} close={() => { if (!busy) setRestore(undefined) }}>
      <p>The broker will validate the saved configuration and create a new active revision.{changed && ' Restoring will discard the current draft.'}</p>
      <Notice message={error} />
      {challenge}
      <div className="row-actions"><Button onClick={() => setRestore(undefined)} disabled={!!busy}>Cancel</Button>
        <Button onClick={() => void submit('restore')} variant="primary" disabled={!!busy}>{busy === 'restore' ? 'Restoring…' : 'Restore revision'}</Button></div>
    </Modal>}
    {confirmation && <Modal title={confirmation === 'apply' ? 'Apply configuration changes?' : 'Discard the draft?'}
      close={() => { if (!busy) setConfirmation(undefined) }}>
      <p>{confirmation === 'apply'
        ? 'The broker will validate the draft and make it active as a new revision. You can restore a previous revision from the history.'
        : 'Reloading will replace your local edits with the active configuration.'}</p>
      {confirmation === 'apply' && <Notice message={error} />}
      {confirmation === 'apply' && challenge}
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
