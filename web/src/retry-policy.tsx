import { useState, type FormEvent } from 'react'
import { ApiError, canAccess, path, request, useLoad, type Auth, type Resource } from './api'
import { Button, Modal, Notice, Refresh } from './components'

export type RetrySettings = {
  initialDelayMs: number; multiplier: number; maxDelayMs: number; maxAttempts: number
}
type Policy = RetrySettings & { source: 'default' | 'custom'; revision: number; retryScheduleMs: number[] }
const defaults: RetrySettings = { initialDelayMs: 1000, multiplier: 2, maxDelayMs: 8000, maxAttempts: 5 }
const units = { h: 3600000, min: 60000, s: 1000, ms: 1 }
type Unit = keyof typeof units
const unitNames = Object.keys(units) as Unit[]
const unitFor = (ms: number) => unitNames.find(key => ms % units[key] === 0) ?? 'ms'

export function duration(ms: number) {
  const unit = unitFor(ms)
  return (ms / units[unit]).toLocaleString() + ' ' + unit
}

export function describePolicy(p: RetrySettings) {
  return p.maxAttempts === 1 ? 'One attempt, no retries'
    : p.maxAttempts + ' attempts · ' + duration(p.initialDelayMs) + ' initial delay · ×' + p.multiplier
      + ' · ' + duration(p.maxDelayMs) + ' maximum delay'
}

export function Attempts({ count, limit }: { count: number; limit?: number }) {
  if (!limit) return <>{count}</>
  if (count > limit) return <span title="Recorded before the current limit applied">{count} (historical)</span>
  return <span title="Attempts used / limit">{count} / {limit}</span>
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
function DelayInput({ label, delay, change }: { label: string; delay: Delay; change: (delay: Delay) => void }) {
  const scale = units[delay.unit]
  return <div className="retry-duration">
    <label>{label}<input type="number" min={1000 / scale} step="any" max={86400000 / scale}
      required value={delay.value} onChange={e => change({ ...delay, value: e.target.value })} /></label>
    <select aria-label={label + ' unit'} value={delay.unit}
      onChange={e => change({ ...delay, unit: e.target.value as Unit })}>
      {unitNames.map(unit => <option key={unit}>{unit}</option>)}
    </select>
  </div>
}

// Use integer tenths and round only the final delay, just like the store.
function schedule(p: RetrySettings) {
  let numerator = BigInt(p.initialDelayMs)
  let divisor = 1n
  return Array.from({ length: p.maxAttempts - 1 }, () => {
    const delay = Math.min(p.maxDelayMs, Number((numerator + divisor / 2n) / divisor))
    numerator *= BigInt(Math.round(p.multiplier * 10))
    divisor *= 10n
    return delay
  })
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
  const single = Number(attempts) === 1
  const draft = reset ? defaults : {
    initialDelayMs: single ? policy.initialDelayMs : milliseconds(initial),
    maxDelayMs: single ? policy.maxDelayMs : milliseconds(maximum),
    multiplier: single ? policy.multiplier : Number(multiplier), maxAttempts: Number(attempts),
  }
  const problem = !Number.isInteger(draft.maxAttempts) || draft.maxAttempts < 1 || draft.maxAttempts > 10
    ? 'Choose 1 to 10 attempts including the first.'
    : !Number.isInteger(draft.multiplier * 10) || draft.multiplier < 1 || draft.multiplier > 10
      ? 'Use a multiplier from 1 to 10 with at most one decimal place.'
      : ![draft.initialDelayMs, draft.maxDelayMs].every(ms => Number.isInteger(ms) && ms >= 1000 && ms <= 86400000)
        ? 'Use whole milliseconds between 1 second and 24 hours.'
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
          <label>Attempts including first<input type="number" min={1} max={10} required
            value={attempts} onChange={e => setAttempts(e.target.value)} /></label>
          {!single && <>
            <label>Multiplier<input type="number" min={1} max={10} step={0.1} required
              value={multiplier} onChange={e => setMultiplier(e.target.value)} /></label>
            <DelayInput label="Initial delay" delay={initial} change={setInitial} />
            <DelayInput label="Maximum delay" delay={maximum} change={setMaximum} />
          </>}
        </fieldset>}
      {problem ? <Notice message={problem} /> : <Preview delays={schedule(draft)} />}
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
