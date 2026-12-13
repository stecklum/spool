import { useState } from 'react'
import { ApiError } from '../../api/errors'
import { canAccess } from '../../auth/permissions'
import { number, timestamp } from '../../formatting'
import { path, request } from '../../api/client'
import { useLoad } from '../../hooks/useLoad'
import { useRefreshInterval } from '../../hooks/useRefreshInterval'
import type { Auth, Page } from '../../api/contracts'
import { Button, Empty, Field, Modal, Notice, Pager, Refresh, Status } from '../../components'

type Policy = {
  namespace: string; enabled: boolean; retentionDays: number; revision: number
  nextRunMs: number | null; cutoffMs: number | null; lastScanMs: number | null
  lastDeletionMs: number | null; lastError: string | null
  scanned: number; deletedMessages: number; deletedDeliveries: number; oversized: number
}

const route = '/retention/automatic'

export function AutomaticRetention({ auth }: { auth: Auth }) {
  const [cursors, setCursors] = useState<string[]>([])
  const [editing, setEditing] = useState<Policy>()
  const [saved, setSaved] = useState('')
  const view = useLoad<Page<Policy>>(path(route, { after: cursors.at(-1) }))
  useRefreshInterval(view.refresh, 15_000)
  const busy = view.loading || view.refreshing
  return <>
    <Notice message={saved} success />
    <Notice message={view.error && (view.data ? 'Showing previous results. ' : '') + view.error} />
    <section className="panel data-panel" aria-label="Automatic retention">
      <div className="table-toolbar">
        <div><h2>Automatic retention</h2><p>Off by default. Each namespace has its own window. Scans pause for 15 minutes after each pass.</p></div>
        <Refresh run={view.refresh} busy={busy} />
      </div>
      {view.data?.items.length ? view.data.items.map(policy => {
        const { namespace, enabled, lastError, cutoffMs } = policy
        const admin = canAccess(auth, 'admin', namespace)
        return <article className="retention-policy" key={namespace} aria-label={namespace}>
          <div className="retention-identity"><h3>{namespace}</h3>
            <Status value={lastError ? 'error' : enabled ? 'active' : 'off'}
              label={lastError ? 'Retry pending' : !enabled ? 'Off' : cutoffMs != null ? 'Scanning' : 'Enabled'} />
            {enabled && <span>{policy.retentionDays} days</span>}
          </div>
          <div>
            <dl className="delivery-breakdown">
              <div><dt>Last full scan</dt><dd>{timestamp(policy.lastScanMs)}</dd></div>
              <div><dt>Messages deleted</dt><dd>{number.format(policy.deletedMessages)}</dd></div>
              <div><dt>Deliveries deleted</dt><dd>{number.format(policy.deletedDeliveries)}</dd></div>
            </dl>
            {policy.lastDeletionMs != null && <p className="sample-time">Last deletion {timestamp(policy.lastDeletionMs)}</p>}
            {enabled && policy.lastScanMs == null && cutoffMs == null && !lastError && <p className="sample-time">Waiting for the next scan</p>}
            {enabled && (policy.lastScanMs != null || cutoffMs != null) && <p className="sample-time">{cutoffMs != null ? 'Current scan' : 'Last scan'} · {number.format(policy.scanned)} checked
              {cutoffMs != null && <> · Cutoff {timestamp(cutoffMs)}</>}
              {policy.nextRunMs != null && cutoffMs == null && !lastError && <> · Next eligible {timestamp(policy.nextRunMs)}</>}</p>}
            {policy.oversized > 0 && <p className="form-error">{policy.oversized} fan-outs skipped (over 1,000 deliveries each).</p>}
            {lastError && <p className="form-error">Scan failed ({lastError}). Retry from {timestamp(policy.nextRunMs)}.</p>}
          </div>
          {admin ? <Button disabled={!!view.error} onClick={() => { setEditing(policy); setSaved('') }}>Configure</Button>
            : <span className="sample-time">Admin required to edit</span>}
        </article>
      }) : !view.error && <Empty text={view.loading ? 'Loading retention policies…' : 'No namespaces on this page.'} />}
      {(cursors.length > 0 || view.data?.nextAfter) && <Pager cursors={cursors} next={view.data?.nextAfter}
        loading={busy} count={view.data?.items.length} update={setCursors} />}
    </section>
    {editing && <EditPolicy policy={editing} auth={auth} close={message => {
      setEditing(undefined); setSaved(message ?? ''); view.refresh()
    }} />}
  </>
}

function EditPolicy({ policy, auth, close }: { policy: Policy; auth: Auth; close: (message?: string) => void }) {
  const [enabled, setEnabled] = useState(policy.enabled)
  const [days, setDays] = useState(String(policy.retentionDays))
  const [confirmed, setConfirmed] = useState(false)
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const [conflict, setConflict] = useState(false)
  const retentionDays = enabled ? Number(days) : policy.retentionDays
  const valid = Number.isInteger(retentionDays) && retentionDays >= 7 && retentionDays <= 4294967295
  const destructive = enabled && (!policy.enabled || retentionDays < policy.retentionDays)
  const changed = enabled !== policy.enabled || retentionDays !== policy.retentionDays
  const blocked = busy || conflict || !valid || !changed || (destructive && !confirmed)

  async function save() {
    if (blocked) return
    setBusy(true); setError('')
    try {
      const result = await request<Policy>(route + '/' + encodeURIComponent(policy.namespace), 'PUT',
        { enabled, retentionDays, expectedRevision: policy.revision }, auth.csrf)
      close(`Automatic retention for ${result.namespace} is ${result.enabled ? 'set to ' + result.retentionDays + ' days' : 'off'}.`)
    } catch (failure) {
      setConflict(failure instanceof ApiError && failure.status === 409)
      setError((failure as Error).message)
      setBusy(false)
    }
  }

  return <Modal title={`Retention for ${policy.namespace}`} busy={busy} close={() => close()}>
    <form className="retention-form" onSubmit={event => { event.preventDefault(); void save() }}>
      <Field label="Automatic retention"><select disabled={busy || conflict} value={enabled ? 'enabled' : 'off'}
        onChange={event => { setEnabled(event.target.value === 'enabled'); setConfirmed(false) }}>
        <option value="off">Off</option><option value="enabled">Enabled</option>
      </select></Field>
      {enabled ? <>
        <Field label="Keep completed messages for (days)"><input type="number" min={7} max={4294967295} required
          value={days} disabled={busy || conflict} onChange={event => { setDays(event.target.value); setConfirmed(false) }} /></Field>
        <p>Minimum 7 days from the last completed delivery. Open, dead-lettered and deduplicated messages stay protected.</p>
        {valid && destructive && <label className="retention-confirm"><input type="checkbox" checked={confirmed} disabled={busy || conflict}
          onChange={event => setConfirmed(event.target.checked)} />
          I understand that eligible messages and all their deliveries in {policy.namespace} can be permanently deleted as soon as I save this {retentionDays}-day window.
        </label>}
      </> : <p>Automatic scans stop after the current batch. Previously deleted messages cannot be restored here.</p>}
      <Notice message={error} />
      <div className="row-actions">
        <Button disabled={busy} onClick={() => close()}>Cancel</Button>
        <Button type="submit" variant={destructive ? 'danger' : 'primary'} disabled={blocked}>{busy ? 'Saving…' : 'Save retention'}</Button>
      </div>
    </form>
  </Modal>
}
