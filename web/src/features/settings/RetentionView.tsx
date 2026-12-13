import { useState } from 'react'
import { Trash2 } from 'lucide-react'
import { Button, Field, Modal, Notice } from '../../components'
import { canAccess } from '../../auth/permissions'
import { request } from '../../api/client'
import { timestamp } from '../../formatting'
import type { Auth } from '../../api/contracts'
import { AutomaticRetention } from './AutomaticRetention'

type Prune = { namespace: string; completedBeforeUnixMs: number; afterMessageId: string; scanLimit: number }
type Pruned = { dryRun: boolean; previewToken?: string; scannedMessages: number; eligibleMessages: number; eligibleDeliveries: number;
  deletedMessages: number; deletedDeliveries: number; skippedOversizedFanouts: number; nextAfterMessageId: string | null }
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
