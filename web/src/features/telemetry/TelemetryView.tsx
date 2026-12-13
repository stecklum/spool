import { useState, type FormEvent } from 'react'
import { Button, Empty, Field, Modal, Notice, Refresh, Status, Next } from '../../components'
import type { Page, Diagnostic } from '../../api/contracts'
import { useLoad } from '../../hooks/useLoad'
import { useRefreshInterval } from '../../hooks/useRefreshInterval'
import { path } from '../../api/client'
import { timestamp, number } from '../../formatting'
import { Download, Shield } from 'lucide-react'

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
