import { describePolicy, duration, units, unitNames, unitFor, type Unit } from './presentation'
import { useState, type FormEvent } from 'react'
import { ApiError } from '../../api/errors'
import { canAccess } from '../../auth/permissions'
import { path, request } from '../../api/client'
import { useLoad } from '../../hooks/useLoad'
import type { Auth, Resource } from '../../api/contracts'
import { Button, Modal, Notice, Refresh } from '../../components'
import { previewSchedule, type RetryLimits, type RetrySettings } from './schedule'

type Policy = RetrySettings & {
  source: 'default' | 'custom'; revision: number; retryScheduleMs: number[]
  defaults: RetrySettings; limits: RetryLimits
}

function delayField(ms: number) {
  const unit = unitFor(ms)
  return { value: String(ms / units[unit]), unit }
}
type Delay = ReturnType<typeof delayField>
function milliseconds({ value, unit }: Delay) {
  const ms = Math.round(Number(value) * units[unit])
  return ms / units[unit] === Number(value) ? ms : NaN
}
function DelayInput({ label, delay, change, limits }: {
  label: string; delay: Delay; change: (delay: Delay) => void; limits: RetryLimits
}) {
  const scale = units[delay.unit]
  return <div className="retry-duration">
    <label>{label}<input type="number" min={limits.minDelayMs / scale} step="any" max={limits.maxDelayMs / scale}
      required value={delay.value} onChange={e => change({ ...delay, value: e.target.value })} /></label>
    <select aria-label={label + ' unit'} value={delay.unit}
      onChange={e => change({ ...delay, unit: e.target.value as Unit })}>
      {unitNames.map(unit => <option key={unit}>{unit}</option>)}
    </select>
  </div>
}

function Preview({ delays }: { delays: number[] }) {
  const total = delays.reduce((a, b) => a + b, 0)
  return <div className="retry-preview" aria-live="polite">
    {!total ? <p>The first failed attempt goes to dead letters.</p> : <>
      <strong>Retry waits · {duration(total)} total</strong>
      <ol aria-label="Wait before each attempt">
        {delays.map((delay, index) => <li key={index}>
          Attempt {index + 2}
          <meter aria-hidden="true" min={0} max={Math.max(...delays)} value={delay} />
          {duration(delay)}
        </li>)}
      </ol>
      <p>Excludes processing, leases and pauses. Message expiry can end retries earlier.</p>
    </>}
  </div>
}

function Editor({ policy, resource, save, close }: {
  policy: Policy; resource: Resource; save: (settings?: RetrySettings) => Promise<void>; close: () => void
}) {
  const [initial, setInitial] = useState(delayField(policy.initialDelayMs))
  const [maximum, setMaximum] = useState(delayField(policy.maxDelayMs))
  const [multiplier, setMultiplier] = useState(String(policy.multiplier))
  const [attempts, setAttempts] = useState(String(policy.maxAttempts))
  const [reset, setReset] = useState(false)
  const [error, setError] = useState('')
  const [conflict, setConflict] = useState(false)
  const [busy, setBusy] = useState(false)
  const { defaults, limits } = policy
  const single = Number(attempts) === 1
  const draft = reset ? defaults : {
    initialDelayMs: single ? policy.initialDelayMs : milliseconds(initial),
    maxDelayMs: single ? policy.maxDelayMs : milliseconds(maximum),
    multiplier: single ? policy.multiplier : Number(multiplier), maxAttempts: Number(attempts),
  }
  const problem = !Number.isInteger(draft.maxAttempts) || draft.maxAttempts < limits.minAttempts || draft.maxAttempts > limits.maxAttempts
    ? `Choose ${limits.minAttempts} to ${limits.maxAttempts} attempts including the first.`
    : !Number.isInteger(draft.multiplier * limits.multiplierScale)
        || draft.multiplier < limits.minMultiplier || draft.multiplier > limits.maxMultiplier
      ? `Use a multiplier from ${limits.minMultiplier} to ${limits.maxMultiplier} in steps of ${1 / limits.multiplierScale}.`
      : ![draft.initialDelayMs, draft.maxDelayMs].every(ms =>
          Number.isInteger(ms) && ms >= limits.minDelayMs && ms <= limits.maxDelayMs)
        ? `Use whole milliseconds between ${duration(limits.minDelayMs)} and ${duration(limits.maxDelayMs)}.`
        : draft.maxDelayMs < draft.initialDelayMs ? 'Maximum delay must cover the initial delay.' : ''

  async function submit(event: FormEvent) {
    event.preventDefault()
    if (busy || problem || conflict) return
    setBusy(true)
    setError('')
    try { await save(reset ? undefined : draft) }
    catch (e) {
      setError((e as Error).message)
      setConflict(e instanceof ApiError && e.status === 409)
    } finally { setBusy(false) }
  }

  return <Modal title="Edit retry policy" close={close} busy={busy}>
    <form className="stack" onSubmit={submit}>
      <p><strong>{[resource.namespace, resource.topic, resource.name].filter(Boolean).join(' / ')}</strong><br />
        Applies to new publishes and redrives. Existing deliveries keep their policy.</p>
      {reset ? <p>Restore the broker default of {describePolicy(defaults)}?</p> :
        <fieldset className="form-grid retry-fields" disabled={busy || conflict}>
          <label>Attempts including first<input type="number" min={limits.minAttempts} max={limits.maxAttempts} required
            value={attempts} onChange={e => setAttempts(e.target.value)} /></label>
          {!single && <>
            <label>Multiplier<input type="number" min={limits.minMultiplier} max={limits.maxMultiplier} step={1 / limits.multiplierScale} required
              value={multiplier} onChange={e => setMultiplier(e.target.value)} /></label>
            <DelayInput limits={limits} label="Initial delay" delay={initial} change={setInitial} />
            <DelayInput limits={limits} label="Maximum delay" delay={maximum} change={setMaximum} />
          </>}
        </fieldset>}
      {problem ? <Notice message={problem} /> : <Preview delays={previewSchedule(draft, limits.multiplierScale)} />}
      <Notice message={error} />
      <div className="form-actions">
        {policy.source === 'custom' && <Button disabled={busy || conflict} onClick={() => setReset(!reset)}>
          {reset ? 'Back to editing' : 'Restore defaults'}</Button>}
        <Button disabled={busy} onClick={close}>Cancel</Button>
        <Button type="submit" variant="primary" disabled={busy || conflict || !!problem}>
          {busy ? 'Saving…' : reset ? 'Confirm reset' : 'Save retry policy'}</Button>
      </div>
    </form>
  </Modal>
}

export function RetryControl({ resource, auth }: { resource: Resource; auth: Auth }) {
  const route = path('/resources/retry-policy', {
    kind: resource.kind, namespace: resource.namespace, name: resource.name, topic: resource.topic,
  })
  const { data, error, loading, refreshing, refresh, replace } = useLoad<Policy>(route)
  const [editing, setEditing] = useState<Policy>()
  const [notice, setNotice] = useState('')
  async function save(settings?: RetrySettings) {
    if (!editing) return
    try {
      const saved = await request<Policy>(route, settings ? 'PUT' : 'DELETE', { ...settings, expectedRevision: editing.revision }, auth.csrf)
      replace(saved)
      setEditing(undefined)
      setNotice('Retry policy saved for new deliveries.')
    } catch (e) {
      refresh()
      throw e
    }
  }
  return <>
    <section className="scope-banner delivery-control retry-summary" aria-label="Retry policy">
      <div>
        <strong>Retry policy</strong>
        {data && !error && <> · {data.source === 'custom' ? 'Custom' : 'Default'} · {describePolicy(data)}
          <details><summary>Schedule for new deliveries</summary><Preview delays={data.retryScheduleMs} /></details></>}
        {loading && <p>Loading policy…</p>}
        {error && <p>{error}</p>}
      </div>
      <div className="heading-actions">
        <Refresh run={() => { setNotice(''); refresh() }} busy={loading || refreshing} />
        {data && !error && canAccess(auth, 'admin', resource.namespace) && <Button disabled={refreshing}
          onClick={() => { setNotice(''); setEditing(data) }}>Edit retry policy</Button>}
      </div>
    </section>
    <Notice message={notice} success />
    {editing && <Editor resource={resource} policy={editing} close={() => setEditing(undefined)} save={save} />}
  </>
}
