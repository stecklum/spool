import { Attempts, RetryControl } from './retry-policy'
import { DeliveryHistory, useDeliveryHistory } from './delivery-history'
import { Fragment, lazy, Suspense, useEffect, useMemo, useReducer, useRef, useState, type FormEvent } from 'react'
import { Activity, ArrowDownToLine, ArrowRight, ArrowUpRight, Box, ChevronRight, Clock3, Copy, Gauge, GitBranch, Layers3, ListTodo, Pause, Play, Plus, Radio, RotateCcw, Search, ShieldCheck, SlidersHorizontal, Trash2, TriangleAlert } from 'lucide-react'
import { activity, amqpPublishOutcomes, backlog, deliveryEligibility, deliveryProblems, httpTraffic, latency, messageActivity, operationalFailures, pollingTraffic, receiveOutcomes, settlements, throughput, waitLatency } from './series'
import { overviewSeries, type OverviewHistory } from './overview-series'
import { createMessageViewState, followsFirstPage, messageViewReducer, summarizeRedrive, type MessageReference, type RedriveResult } from './message-view-state'
import { Button, Empty, Field, LiveStatus, Metric, Modal, Notice, Pager, Refresh, Status } from './components'
import {
  type DeliveryState as ResourceDeliveryState, type History, type Item, type Kind, type Message,
  type Page, type Point, type Resource, type Scope,
  canAccess, namespacesWithRole, useLoad, useLive, useRefreshInterval, path, request, scopeFor, timestamp, number, type Auth,
} from './api'

const Chart = lazy(() => import('./charts'))
type Live = ReturnType<typeof useLive>
const rangeChoices = [[15, '15 minutes'], [60, '1 hour'], [360, '6 hours'], [1440, '24 hours']] as const
const diagnosticGroups = {
  Traffic: [
    { title: 'HTTP & webhook traffic', description: 'API requests, other HTTP requests and webhook attempts per second', series: httpTraffic },
    { title: 'Polling & health checks', description: 'Receive requests and health probes per second', series: pollingTraffic },
    { title: 'HTTP Receive outcomes', description: 'Completed Receive requests per second by response outcome', series: receiveOutcomes },
    { title: 'AMQP publish outcomes', description: 'Transfers per second by broker outcome', series: amqpPublishOutcomes, amqp: true },
    { title: 'Message rates', description: 'Published messages, received deliveries and completed deliveries per second', series: throughput },
  ],
  Storage: [
    { title: 'API & storage latency', description: 'Estimated p95 in milliseconds, excluding Receive and health probes', series: latency },
    { title: 'Receive & probe latency', description: 'Estimated p95 in milliseconds. Receive includes time waiting for a delivery.', series: waitLatency },
    { title: 'Storage pressure', description: 'Channel occupancy, including reserved capacity',
      series: [{ key: 'storage.channel.used', label: 'Slots in use' }] },
  ],
  Reliability: [
    { title: 'Delivery failure rates', description: 'Retry, dead-letter and lease loss events per second', series: activity },
    { title: 'Request and component failures', description: 'Failures per second. HTTP excludes health probes.', series: operationalFailures },
    { title: 'AMQP admission failures', description: 'Handshake rejections, technical failures and capacity refusals per second', amqp: true,
      series: [{ key: 'amqp.handshakes.rejected/s', label: 'Rejected handshakes' },
        { key: 'amqp.handshakes.failed/s', label: 'Handshakes failed' },
        { key: 'amqp.connections.refused/s', label: 'Capacity refusals' }] },
    { title: 'Lease & publish activity', description: 'Lease renewals, abandons and deduplication per second', series: settlements },
  ],
}

function useSeries(scope: Scope, live: Live, minutes: number) {
  const history = useLoad<History>(path('/telemetry/history', { ...scope, minutes, aggregation: 'peaks' }))
  useRefreshInterval(history.refresh, 60_000)
  const previousStatus = useRef(live.status)
  useEffect(() => {
    if (previousStatus.current === 'stale' && live.status === 'live') history.refresh()
    previousStatus.current = live.status
  }, [live.status, history.refresh])
  const end = live.sample?.timeMs
  const peakIntervalMs = history.data?.aggregation === 'peaks' ? history.data.bucketMs : undefined
  const points = useMemo(() => {
    const floor = (end ?? Date.now()) - minutes * 60_000
    const values = new Map<number, Point>()
    for (const point of [...(history.data?.points ?? []), ...live.points]) {
      const timeMs = peakIntervalMs ? Math.floor(point.timeMs / peakIntervalMs) * peakIntervalMs : point.timeMs
      if (timeMs + (peakIntervalMs ?? 0) < floor) continue
      if (peakIntervalMs == null) {
        values.set(timeMs, point)
        continue
      }
      const peak = values.get(timeMs) ?? { timeMs, values: {} }
      for (const [key, value] of Object.entries(point.values)) {
        const previous = peak.values[key]
        if (value != null && (previous == null || value > previous)) peak.values[key] = value
      }
      values.set(timeMs, peak)
    }
    return [...values.values()].sort((a, b) => a.timeMs - b.timeMs)
  }, [history.data, live.points, minutes, end, peakIntervalMs])
  const start = end == null ? undefined : end - minutes * 60_000
  return {
    points, cadence: history.data?.bucketMs, peakIntervalMs, error: history.error,
    loading: history.loading, bounds: start == null || end == null ? undefined
      : [peakIntervalMs ? Math.floor(start / peakIntervalMs) * peakIntervalMs : start, end] as const,
  }
}
function Range({ minutes, change }: { minutes: number; change: (minutes: number) => void }) {
  return <select aria-label="Chart time range" className="range" value={minutes} onChange={event => change(Number(event.target.value))}>
    {rangeChoices.map(([value, name]) => <option value={value} key={value}>{name}</option>)}
  </select>
}
const readinessReasons: Record<string, string> = {
  shutdown: 'Shutting down',
  access_policy_unavailable: 'Waiting for an access policy',
  storage_probe_stale: 'Storage check is overdue',
  storage_probe_unavailable: 'Waiting for a successful storage check',
}

const operationalSignals = [
  { component: 'http', title: 'HTTP', readings: [
    ['5xx', 'http.server_errors/s', '/s'], ['4xx', 'http.client_rejections/s', '/s'],
    ['Receive with work', 'http.receive.outcomes.delivered/s', '/s'],
    ['Receive empty', 'http.receive.outcomes.empty/s', '/s'], ['Receive failed', 'http.receive.outcomes.failed/s', '/s'],
  ] },
  { component: 'amqp', title: 'AMQP', readings: [
    ['Connections', 'amqp.connections.current', ''], ['Failed handshakes', 'amqp.handshakes.failed/s', '/s'],
    ['Rejected handshakes', 'amqp.handshakes.rejected/s', '/s'],
    ['Capacity refusals', 'amqp.connections.refused/s', '/s'],
  ] },
  { component: 'storage', title: 'Storage', readings: [
    ['Queue wait p95', 'storage.command.queue_wait.p95Ms', 'ms'],
    ['Command failures', 'storage.command.failures/s', '/s'],
  ] },
  { component: 'webhook', title: 'Webhooks', readings: [['Failures', 'webhook.failures/s', '/s']] },
] as const

function OperationalSignals({ live, metric, minutes }: { live: Live; metric?: Point['values']; minutes: number }) {
  const end = live.sample?.global?.timeMs ?? live.sample?.timeMs ?? Date.now()
  return <section className="panel operational-signals" aria-labelledby="operational-signals-title">
    <div className="section-toolbar">
      <h2 id="operational-signals-title">Operational signals</h2>
      <p className="sample-time">{metric ? `Latest sample · ${timestamp(end)}` : 'Live metrics unavailable'}</p>
    </div>
    {operationalSignals.map(({ component, title, readings }) => {
      const amqp = component === 'amqp' && live.status === 'live' ? live.sample?.amqpEnabled : undefined
      return <div key={component} className="operational-row">
        <h3>{title}</h3>
        {amqp === false ? <span className="signal-note">Disabled</span> : <dl>
          {readings.map(([label, key, unit]) => <div key={key}><dt>{label}</dt>
            <dd>{metric?.[key] == null ? '—' : `${number.format(metric[key])}${unit === 'ms' ? ' ' : ''}${unit}`}</dd></div>)}
        </dl>}
        {amqp !== false && <a aria-label={`View ${title} diagnostics`}
          href={path('#diagnostics', { component, fromMs: end - minutes * 60_000, toMs: end })}>Diagnostics <ArrowRight size={14} aria-hidden /></a>}
      </div>
    })}
  </section>
}

export function Dashboard({ live }: { live: Live }) {
  const [minutes, setMinutes] = useState(15)
  const [diagnosticsOpen, setDiagnosticsOpen] = useState(false)
  const [group, setGroup] = useState<keyof typeof diagnosticGroups>('Traffic')
  const history = useLoad<OverviewHistory>(path('/telemetry/history', { minutes, aggregation: 'overview' }))
  useRefreshInterval(history.refresh, history.error ? 15_000 : 300_000)
  const end = live.sample?.timeMs
  const series = useMemo(() => overviewSeries(minutes, end, history.data, live.points), [minutes, end, history.data, live.points])
  const showProblems = deliveryProblems.some(({ key }) => (series.totals[key] ?? 0) > 0)
  const hasCounts = Object.keys(series.totals).length > 0
  const interval = series.bucketMs < 60_000 ? '30-second' : `${series.bucketMs / 60_000}-minute`
  const metric = live.status === 'live' ? live.sample?.global?.values : undefined
  const ready = live.status === 'live' ? live.sample?.ready : undefined
  const HealthIcon = ready === false ? TriangleAlert : Activity
  return <>
    <div className="page-heading"><div><h1>Overview</h1></div>
      <a className="button secondary" href="#queues">Browse queues <ArrowRight size={16} aria-hidden /></a>
    </div>
    <div className={`health-strip ${ready === true ? 'healthy' : ready === false ? 'unhealthy' : 'unknown'}`}>
      <div className="health-icon"><HealthIcon size={21} aria-hidden /></div>
      <div className="health-copy"><strong>{ready === true ? 'Broker ready' : ready === false ? 'Broker not ready' : 'Waiting for broker'}</strong>
        {ready === false && live.sample?.readinessReason && <p>
          {readinessReasons[live.sample.readinessReason] ?? 'Readiness check failed'}
        </p>}
        <p>{live.sample ? `Last signal ${timestamp(live.sample.timeMs)}` : 'Waiting for the first telemetry sample.'}</p></div>
      <LiveStatus status={live.status} />
    </div>
    <OperationalSignals live={live} metric={metric} minutes={minutes} />
    <section className="telemetry-area overview-telemetry" aria-label="Broker telemetry">
      <div className="section-toolbar overview-toolbar">
        <p className="sample-time">{live.sample?.global ? `Metrics sampled ${timestamp(live.sample.global.timeMs)}`
          : live.points.length ? `Metrics unavailable. Last sample ${timestamp(live.points.at(-1)?.timeMs)}.`
            : 'Waiting for a broker metrics sample.'}{live.status === 'stale' && ' · Stream interrupted'}</p>
        <Range minutes={minutes} change={setMinutes} />
      </div>
      <div className="metrics-grid metric-band" aria-label="Broker metrics">
        <Metric label="Messages published" value={series.totals['messages.created/count']} icon={<ArrowUpRight size={17} />} />
        <Metric label="Deliveries completed" value={series.totals['deliveries.completed/count']} icon={<ShieldCheck size={17} />} />
        <Metric label="New dead letters" value={series.totals['deliveries.dead_lettered/count']} icon={<TriangleAlert size={17} />} />
        <Metric label="Storage channel now" value={metric?.['storage.channel.used']} unit="/ 32" icon={<Layers3 size={17} />} />
      </div>
      {history.error && <Notice message="Historical totals are unavailable. Live samples can still appear." />}
      {!history.loading && !series.complete && <p className="coverage-note">
        {hasCounts ? 'Totals cover the samples received. Parts of this time range are missing.'
          : 'No event counts are available for this time range.'}
      </p>}
      <Suspense fallback={<Empty text="Loading charts…" />}>
        <Chart title="Message activity" description={`Messages and deliveries counted in ${interval} intervals`}
          series={messageActivity} points={series.points} bucketMs={series.bucketMs} loading={history.loading} />
      </Suspense>
      <section className="panel delivery-problems" aria-labelledby="delivery-problems-title">
        <div className="section-toolbar"><h2 id="delivery-problems-title">Delivery problems</h2>
          <a href="#dead-letters">Inspect dead letters <ArrowRight size={14} aria-hidden /></a></div>
        <dl>{deliveryProblems.map(({ key, label }) => <div key={key}>
          <dt>{label}</dt><dd>{series.totals[key] == null ? '—' : number.format(series.totals[key])}</dd>
        </div>)}</dl>
        {showProblems ? <Suspense fallback={<Empty text="Loading chart…" />}>
          <Chart title="Delivery problems over time" description={`Events counted in ${interval} intervals`}
            series={deliveryProblems} points={series.points} bucketMs={series.bucketMs} embedded />
        </Suspense> : <p className="problem-status">{series.complete ? 'No delivery problems in this time range.'
          : history.loading ? 'Loading delivery events…'
            : hasCounts ? 'No delivery problems recorded in the available samples.' : 'Waiting for delivery metrics.'}</p>}
      </section>
      <details className="overview-diagnostics" onToggle={event => setDiagnosticsOpen(event.currentTarget.open)}>
        <summary>Traffic and storage diagnostics</summary>
        {diagnosticsOpen && <DashboardDiagnostics live={live} minutes={minutes} group={group} setGroup={setGroup} />}
      </details>
    </section>
  </>
}

function DashboardDiagnostics({ live, minutes, group, setGroup }: { live: Live; minutes: number;
  group: keyof typeof diagnosticGroups; setGroup: (group: keyof typeof diagnosticGroups) => void }) {
  const series = useSeries({}, live, minutes)
  return <div className="diagnostic-content">
    <div className="segmented" role="group" aria-label="Telemetry category">
      {(Object.keys(diagnosticGroups) as (keyof typeof diagnosticGroups)[]).map(label =>
        <button type="button" className={group === label ? 'selected' : ''} aria-pressed={group === label}
          key={label} onClick={() => setGroup(label)}>{label}</button>)}
    </div>
    {series.error && <Notice message="Historical samples are temporarily unavailable. Live samples may still be available." />}
    <Suspense fallback={<Empty text="Loading charts…" />}><div className="chart-grid">
      {diagnosticGroups[group].filter(chart => !('amqp' in chart) || live.sample?.amqpEnabled !== false
        || series.points.some(point => chart.series.some(({ key }) => point.values[key] != null)))
        .map(chart => <Chart key={chart.title} {...chart} {...series} />)}
    </div></Suspense>
  </div>
}

const groups: Record<Kind, [string,string]> = {
  namespace: ['Namespaces','Create isolated environments for queues, topics and applications.'],
  queue: ['Queues','Inspect and manage work waiting for a consumer.'],
  topic: ['Topics','Trace each event to the subscriptions that received it.'],
  subscription: ['Subscriptions','Inspect delivery state and adjust subject filters.'],
}
function initial(kind: Kind, namespace: string): Resource {
  return { kind, namespace, name: '', topic: kind === 'subscription' ? '' : undefined, filters: kind === 'subscription' ? ['*'] : [] }
}

const resourcePages: Record<Kind, string> = {
  namespace: 'namespaces', queue: 'queues', topic: 'topics', subscription: 'subscriptions',
}
const resourceIcons = { namespace: Box, queue: ListTodo, topic: GitBranch, subscription: Layers3 }

function resourceLink(kind: Kind, namespace: string, name?: string, topic?: string, filter?: string) {
  return path('#' + resourcePages[kind], { namespace, name, topic, filter })
}

export function Resources({ kind, auth, params }: { kind: Kind; auth: Auth; params: URLSearchParams }) {
  const namespace = kind === 'namespace' ? '' : params.get('namespace') ?? ''
  const name = params.get('name')
  const topic = params.get('topic') ?? undefined
  if (kind !== 'namespace' && name && namespace && (kind !== 'subscription' || topic)) {
    const resource = { kind, namespace, name, topic, filters: [] }
    return <ResourceDetail key={params.toString()} resource={resource} auth={auth} listNamespace={params.get('filter') ?? ''} />
  }
  return <ResourceCatalog key={namespace} kind={kind} auth={auth} namespace={namespace} />
}

function ResourceCatalog({ kind, auth, namespace }: { kind: Kind; auth: Auth; namespace: string }) {
  const [namespaceInput, setNamespaceInput] = useState(namespace)
  const [cursors, setCursors] = useState<string[]>([])
  const [editor, setEditor] = useState<{ resource: Resource; mode: 'create' | 'update' | 'delete' }>()
  const [message, setMessage] = useState('')
  const list = useLoad<Page<Resource>>(path('/resources', { kind, namespace, after: cursors.at(-1), counts: 'true' }))
  useRefreshInterval(list.refresh, 15_000, !editor)
  const namespaces = useLoad<Page<Resource>>(kind === 'namespace' ? null : '/resources?kind=namespace')
  const [title, description] = groups[kind]
  const ResourceIcon = resourceIcons[kind]
  const adminNamespaces = namespacesWithRole(auth, 'admin')
  const canCreate = kind === 'namespace' ? canAccess(auth, 'admin')
    : namespace ? canAccess(auth, 'admin', namespace) : canAccess(auth, 'admin') || adminNamespaces.length > 0
  return <>
    <div className="page-heading"><div><h1>{title}</h1><p>{description}</p></div><div className="heading-actions">
      <Refresh run={list.refresh} busy={list.loading || list.refreshing} />
      {canCreate && <Button variant="primary" onClick={() => setEditor({ resource: initial(kind, namespace || (adminNamespaces.length === 1 ? adminNamespaces[0] : '')), mode: 'create' })}>
        <Plus size={17} /> New {kind}
      </Button>}
    </div></div>
    <Notice message={message} success />
    <Notice message={list.error} />
    <section className="panel data-panel" aria-label={title} aria-busy={list.loading}>
      {kind !== 'namespace' && <form className="table-toolbar resource-filter" onSubmit={event => {
        event.preventDefault()
        window.location.hash = resourceLink(kind, namespaceInput.trim())
      }}>
        <Field label="Namespace"><input list="resource-namespaces" placeholder="All namespaces" value={namespaceInput}
          onChange={event => setNamespaceInput(event.target.value)} /></Field>
        <datalist id="resource-namespaces">{namespaces.data?.items.map(item => <option key={item.name} value={item.name} />)}</datalist>
        <Button type="submit"><Search size={15} aria-hidden /> Filter</Button>
        {namespace && <a className="button ghost" href={resourceLink(kind, '')}>Clear namespace</a>}
      </form>}
      {list.loading ? <Empty text="Loading resources…" /> : list.data?.items.length ? <div className="table-wrap">
        <table><thead><tr><th>Name</th>{kind !== 'namespace' && <th>Namespace</th>}
          {kind === 'subscription' && <><th>Topic</th><th>Filters</th></>}
          {isDeliveryTarget(kind) && <th>Delivery</th>}
          <th>Pending</th><th>Dead letters</th><th>Actions</th></tr></thead>
          <tbody>{list.data.items.map(resource => {
            const url = resource.kind === 'namespace' ? resourceLink('queue', resource.name)
              : resourceLink(kind, resource.namespace, resource.name, resource.topic, namespace)
            const canManage = canAccess(auth, 'admin', kind === 'namespace' ? undefined : resource.namespace)
            return <tr key={`${resource.namespace}/${resource.topic}/${resource.name}`}>
              <td><a className="table-link" href={url}><ResourceIcon size={16} aria-hidden />{resource.name}</a></td>
              {kind !== 'namespace' && <td className="mono">{resource.namespace}</td>}
              {kind === 'subscription' && <><td>{resource.topic}</td><td>{resource.filters.join(', ')}</td></>}
              {isDeliveryTarget(kind) && <td>{resource.deliveryState
                ? <TargetDeliveryBadge paused={resource.deliveryState.paused} /> : '—'}</td>}
              <td>{resource.counts ? number.format(resource.counts.pending) : '—'}</td>
              <td>{resource.counts ? number.format(resource.counts.deadLettered) : '—'}</td>
              <td><div className="row-actions">
                <a className="button ghost" href={url}>{kind === 'namespace' ? 'Browse queues' : 'Inspect'} <ArrowUpRight size={14} aria-hidden /></a>
                {canManage && kind === 'subscription' && <Button variant="ghost" onClick={() => setEditor({ resource, mode: 'update' })}>Edit filters</Button>}
                {canManage && <Button variant="ghost" onClick={() => setEditor({ resource, mode: 'delete' })}><Trash2 size={15} aria-hidden /> Delete</Button>}
              </div></td>
            </tr>
          })}</tbody></table>
      </div> : !list.error && <Empty text={namespace ? `No ${title.toLowerCase()} in ${namespace}.` : `No ${title.toLowerCase()} yet.`} />}
      {!!list.data?.items.length && <p className="sample-time">{list.data.sampledAtMs != null
        ? `${list.error ? 'Last available snapshot' : 'Delivery totals sampled'} ${timestamp(list.data.sampledAtMs)}`
        : 'Delivery totals unavailable for this page.'}</p>}
      {(list.data || cursors.length > 0) && <Pager cursors={cursors} next={list.data?.nextAfter} update={setCursors}
        loading={list.loading || list.refreshing} count={list.data?.items.length} />}
    </section>
    {editor && <ResourceEditor {...editor} auth={auth} close={() => setEditor(undefined)}
      saved={() => {
        setMessage(`Resource ${editor.mode === 'delete' ? 'deleted' : 'saved'}.`)
        list.refresh()
        setEditor(current => current === editor ? undefined : current)
      }} />}
  </>
}

function ResourceEditor({ resource, mode, auth, close, saved }: { resource: Resource; mode: 'create' | 'update' | 'delete'; auth: Auth; close: () => void; saved: () => void }) {
  const [form, setForm] = useState({
    kind: resource.kind, namespace: resource.namespace, name: resource.name, topic: resource.topic,
  })
  const [filters, setFilters] = useState(resource.filters.join('\n'))
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  const submit = async (event: FormEvent) => {
    event.preventDefault()
    if (busy) return
    setBusy(true); setError('')
    try {
      await request('/resources', mode === 'create' ? 'POST' : mode === 'update' ? 'PUT' : 'DELETE', {
        ...form, namespace: form.kind === 'namespace' ? form.name : form.namespace,
        filters: form.kind === 'subscription' ? filters.split('\n').map(line => line.trim()).filter(Boolean) : [],
      }, auth.csrf)
      saved()
    } catch (error) { setError((error as Error).message) } finally { setBusy(false) }
  }
  return <Modal title={mode === 'delete' ? `Delete ${resource.kind}` : mode === 'update' ? 'Edit subject filters' : `New ${resource.kind}`} close={close} busy={busy}>
    <form className="stack" onSubmit={submit}>
      <fieldset className="stack dialog-fields" disabled={busy}>
        {mode === 'delete' ? <p>Delete <strong>{resource.name}</strong>? The resource must be empty and unreferenced.</p> :
          <>
            {resource.kind !== 'namespace' && <Field label="Namespace">
              {mode === 'create' && !canAccess(auth, 'admin') ?
                <select required value={form.namespace} onChange={event => setForm({ ...form, namespace: event.target.value })}>
                  <option value="">Choose a namespace</option>
                  {namespacesWithRole(auth, 'admin').map(namespace => <option key={namespace}>{namespace}</option>)}
                </select> :
                <input required disabled={mode !== 'create'} value={form.namespace}
                  onChange={event => setForm({ ...form, namespace: event.target.value })} />}
            </Field>}
            {resource.kind === 'subscription' && <Field label="Topic"><input required disabled={mode !== 'create'}
              value={form.topic ?? ''} onChange={event => setForm({ ...form, topic: event.target.value })} /></Field>}
            <Field label="Name"><input required disabled={mode !== 'create'} value={form.name}
              onChange={event => setForm({ ...form, name: event.target.value })} /></Field>
            {resource.kind === 'subscription' && <Field label="Subject filters, one per line"><textarea required rows={4} value={filters}
              onChange={event => setFilters(event.target.value)} /></Field>}
          </>}
      </fieldset>
      <Notice message={error} />
      <div className="form-actions"><Button onClick={close} disabled={busy}>Cancel</Button>
        <Button type="submit" disabled={busy} variant={mode === 'delete' ? 'danger' : 'primary'}>
          {mode === 'delete' ? busy ? 'Deleting…' : 'Delete resource' : busy ? 'Saving…' : 'Save resource'}</Button></div>
    </form>
  </Modal>
}

const pendingAge = [{ key: 'oldestMs', label: 'Oldest pending (ms)' }]
const readyAge = { key: 'oldestReadyAgeMs', label: 'Oldest ready (ms)' }

function isDeliveryTarget(kind: Kind) {
  return kind === 'queue' || kind === 'subscription'
}

function TargetDeliveryBadge({ paused }: { paused: boolean }) {
  return <Status value={paused ? 'paused' : 'active'} label={paused ? 'Paused' : 'Active'} />
}

function DeliveryControl({ resource, auth, live }: { resource: Resource; auth: Auth; live: Live }) {
  const route = path('/resources/delivery-state', {
    kind: resource.kind, namespace: resource.namespace, name: resource.name, topic: resource.topic,
  })
  const liveState = live.status === 'live' && live.sample?.deliveryState ? live.sample.deliveryState : undefined
  const fallback = useLoad<ResourceDeliveryState>(liveState ? null : route)
  useRefreshInterval(fallback.refresh, 10_000, !liveState)
  const [confirmed, setConfirmed] = useState<{ state: ResourceDeliveryState; sampleTime?: number }>()
  const [pending, setPending] = useState<boolean>()
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const [notice, setNotice] = useState('')
  const canWrite = canAccess(auth, 'admin', resource.namespace)
  const current = confirmed && (liveState ? live.sample?.targetAtMs === confirmed.sampleTime : fallback.refreshing || fallback.loading)
    ? confirmed.state : liveState ?? fallback.data

  async function submit(event: FormEvent) {
    event.preventDefault()
    if (busy || pending === undefined) return
    setBusy(true)
    setError('')
    try {
      const updated = await request<ResourceDeliveryState>(route, 'PUT', { paused: pending }, auth.csrf)
      setConfirmed({ state: updated, sampleTime: live.sample?.targetAtMs })
      setNotice(updated.paused ? 'Delivery paused.' : 'Delivery resumed.')
      setPending(undefined)
      fallback.refresh()
    } catch (error) {
      setError((error as Error).message)
      fallback.refresh()
    } finally { setBusy(false) }
  }

  return <>
    <section className="scope-banner delivery-control" aria-label="Delivery control">
      <div>
        <div className="delivery-control-title"><strong>Delivery</strong>
          {current ? <TargetDeliveryBadge paused={current.paused} />
            : <span>{fallback.loading ? 'Checking status…' : 'Status unavailable'}</span>}
        </div>
        {current?.paused && <p>Paused since {timestamp(current.pausedSinceMs)}. Publishing and settlement of valid leases continue.</p>}
        {!liveState && fallback.error && <p>{fallback.error}</p>}
      </div>
      {current && canWrite && <Button disabled={!liveState && !!fallback.error} onClick={() => {
        setError('')
        setNotice('')
        setPending(!current.paused)
      }}>{current.paused ? <Play size={16} aria-hidden /> : <Pause size={16} aria-hidden />}
        {current.paused ? 'Resume delivery' : 'Pause delivery'}
      </Button>}
    </section>
    <Notice message={notice} success />
    {pending !== undefined && <Modal title={pending ? 'Pause delivery' : 'Resume delivery'} busy={busy} close={() => setPending(undefined)}>
      <form className="stack" onSubmit={submit}>
        <p>{pending ? 'Pause' : 'Resume'} delivery for <strong>{resource.topic ? resource.topic + '/' : ''}{resource.name}</strong> in {resource.namespace}?</p>
        <p>{pending
          ? 'Consumers stop receiving new leases. Publishing continues, and consumers can settle leases that are still valid. TTL, scheduled deliveries and retry waits freeze until you resume.'
          : 'Consumers can lease eligible deliveries again. TTL, scheduled deliveries and retry waits continue from where they paused.'}</p>
        <Notice message={error} />
        <div className="form-actions"><Button disabled={busy} onClick={() => setPending(undefined)}>Cancel</Button>
          <Button type="submit" variant="primary" disabled={busy}>
            {pending ? busy ? 'Pausing…' : 'Pause delivery' : busy ? 'Resuming…' : 'Resume delivery'}
          </Button></div>
      </form>
    </Modal>}
  </>
}

function ResourceDetail({ resource, auth, listNamespace }: { resource: Resource; auth: Auth; listNamespace: string }) {
  const scope = scopeFor(resource)
  const live = useLive(scope)
  const [minutes, setMinutes] = useState(15)
  const messages = useMessageView()
  const series = useSeries(scope, live, minutes)
  const counts = live.status === 'live' && live.sample?.targetStatus === 'fresh' ? live.sample.target : undefined
  if (live.sample?.targetStatus === 'missing') return <>
    <div className="page-heading"><h1>{resource.name}</h1>
      <a className="button secondary" href={resourceLink(resource.kind, listNamespace)}>Back to {groups[resource.kind][0].toLowerCase()}</a>
    </div>
    <Empty text={`This ${resource.kind} no longer exists in ${resource.namespace}.`} />
  </>
  return <>
    <nav className="resource-path" aria-label="Resource path">
      <a href={resourceLink(resource.kind, listNamespace)}>{groups[resource.kind][0]}</a>
      <ChevronRight size={15} aria-hidden />
      <a href={resourceLink('queue', resource.namespace)}>{resource.namespace}</a>
      {resource.topic && <><ChevronRight size={15} aria-hidden />
        <a href={resourceLink('topic', resource.namespace, resource.topic)}>{resource.topic}</a></>}
    </nav>
    <div className="page-heading"><h1>{resource.name}</h1>
      <div className="heading-actions">
        <Button onClick={() => document.getElementById('broker-results')?.focus()}>
          Browse messages <ArrowDownToLine size={15} aria-hidden />
        </Button>
        <a className="button secondary" href={path('#dead-letters', { namespace: resource.namespace,
          kind: resource.kind === 'topic' ? undefined : scope.kind,
          name: resource.kind === 'topic' ? undefined : scope.name, subscription: scope.subscription })}>
          {resource.kind === 'topic' ? 'Namespace dead letters' : 'View dead letters'} <ArrowRight size={16} aria-hidden />
        </a>
      </div>
    </div>
    {isDeliveryTarget(resource.kind) && <>
      <DeliveryControl resource={resource} auth={auth} live={live} />
      <RetryControl key={[resource.namespace, resource.topic, resource.name].join('/')} resource={resource} auth={auth} />
    </>}
    <div className="metrics-grid metric-band" aria-label="Delivery totals">
      <Metric label="Pending" value={counts?.pending} icon={<Layers3 size={17} />} />
      <Metric label="Ready now" value={counts?.ready} icon={<Gauge size={17} />} />
      <Metric label="Stored as leased" value={counts?.leased} icon={<Clock3 size={17} />} />
      <Metric label="Dead letters" value={counts?.deadLettered} icon={<Radio size={17} />} />
    </div>
    <dl className="delivery-breakdown" aria-label="Delivery lifecycle totals">
      {resource.kind !== 'topic' && <>
        {live.sample?.deliveryState?.paused && <div><dt>Ready after resume</dt><dd>{counts?.readyAfterResume == null
          ? '—' : number.format(counts.readyAfterResume)}</dd></div>}
        <div><dt>Scheduled</dt><dd>{counts?.scheduled == null ? '—' : number.format(counts.scheduled)}</dd></div>
        <div><dt>Oldest ready</dt><dd>{counts?.oldestReadyAgeMs != null
          ? `${number.format(counts.oldestReadyAgeMs / 1000)} s`
          : counts?.ready === 0 ? 'No ready deliveries' : 'Unavailable'}</dd></div>
        <div><dt>Next scheduled</dt><dd>{counts?.nextScheduledAtMs != null
          ? <MessageTime value={counts.nextScheduledAtMs} />
          : counts?.nextScheduledInMs != null ? <FrozenWait ms={counts.nextScheduledInMs} />
          : counts?.scheduled === 0 ? 'No scheduled deliveries' : 'Unavailable'}</dd></div>
      </>}
      {([['Delayed retry', 'retryDelayed'], ['Expired leases', 'expiredLeases'], ['TTL due', 'ttlDue'], ['Completed', 'completed']] as const)
        .map(([label, key]) => <div key={key}><dt>{label}</dt><dd>{counts?.[key] == null ? '—' : number.format(counts[key]!)}</dd></div>)}
    </dl>
    {resource.kind !== 'topic' && (counts?.scheduled ?? 0) > 0 && <Button variant="ghost" onClick={() => {
      messages[1]({ type: 'showScheduled' })
      document.getElementById('broker-results')?.focus()
    }}>View scheduled <ArrowDownToLine size={15} aria-hidden /></Button>}
    <p className="sample-time">{counts ? `Counts sampled ${timestamp(live.sample?.targetAtMs)}`
      : live.points.length ? `Counts unavailable. Last sample ${timestamp(live.points.at(-1)?.timeMs)}.`
        : live.sample?.targetStatus === 'unavailable' ? 'The broker could not sample this resource.' : 'Waiting for a resource sample.'}
      {' · Pending includes all deliveries stored as available or leased.'}</p>
    <section className="telemetry-area" aria-label="Resource telemetry">
      <div className="section-toolbar">
        <h2>Delivery activity</h2>
        <div className="heading-actions"><LiveStatus status={live.status} /><Range minutes={minutes} change={setMinutes} /></div>
      </div>
      {series.error && <Notice message="Historical samples are temporarily unavailable." />}
      {live.sample?.targetHistoryEnabled === false && <p className="sample-time">History collection is off for this resource. New samples appear while this view is open.</p>}
      <Suspense fallback={<Empty text="Loading diagrams…" />}><div className="chart-grid resource-charts">
        <Chart title="Backlog over time" description="Pending, ready, stored leases and visible dead letters" series={backlog} {...series} cadence={series.cadence ?? 15000} />
        <Chart title="Oldest delivery age" description={resource.kind === 'topic'
          ? 'Pending age is measured from message acceptance.'
          : 'Pending age starts at acceptance. Ready age starts when a delivery becomes eligible.'}
          series={resource.kind === 'topic' ? pendingAge : [...pendingAge, readyAge]} {...series} cadence={series.cadence ?? 15000} />
        {resource.kind !== 'topic' && <Chart title="Delivery availability"
          description="Ready now, ready after resume, scheduled or waiting for retry"
          series={deliveryEligibility} {...series} cadence={series.cadence ?? 15000} />}
      </div></Suspense>
    </section>
    <Messages scope={scope} auth={auth} view={messages} />
  </>
}

export function DeadLetters({ auth, params }: { auth: Auth; params: URLSearchParams }) {
  const namespace = params.get('namespace') ?? ''
  const kind = params.get('kind') ?? undefined
  const name = params.get('name') ?? undefined
  const subscription = params.get('subscription') ?? undefined
  const target = kind === 'subscription' && subscription ? `${name}/${subscription}` : name
  const [namespaceInput, setNamespaceInput] = useState(namespace)
  return <>
    <div className="page-heading"><div><h1>Dead letters</h1><p>Inspect terminal failures and redrive deliveries.</p></div>
      <form className="heading-actions" onSubmit={event => {
        event.preventDefault()
        window.location.hash = path('#dead-letters', { namespace: namespaceInput.trim() })
      }}>
        <Field label="Namespace"><input value={namespaceInput} placeholder="All namespaces" onChange={event => setNamespaceInput(event.target.value)} /></Field>
        <Button type="submit">Filter</Button>
      </form>
    </div>
    {target && <div className="scope-banner"><span>Target <strong>{namespace} / {target}</strong></span>
      <a className="button ghost" href={path('#dead-letters', { namespace })}>All dead letters in {namespace}</a>
    </div>}
    <DeadLetterMessages key={params.toString()} scope={{ namespace: namespace || undefined, kind, name, subscription }} auth={auth} />
  </>
}

const deliveryStates: Record<string, string> = {
  ready: 'Ready now', paused: 'Ready after resume', scheduled: 'Scheduled', retry_delayed: 'Delayed retry', available: 'Stored as available', leased: 'Stored as leased',
  expired_lease: 'Expired lease', completed: 'Completed', dead_lettered: 'Dead lettered', ttl_due: 'TTL due',
  attempts_exhausted: 'Attempts exhausted',
}
const dateResult = (value: string) => value ? new Date(value).getTime() : undefined

function useMessageView() {
  return useReducer(messageViewReducer, undefined, createMessageViewState)
}

function DeadLetterMessages({ scope, auth }: { scope: Scope; auth: Auth }) {
  const view = useMessageView()
  return <Messages scope={scope} auth={auth} view={view} dead />
}

function Messages({ scope, auth, view, dead = false }: {
  scope: Scope; auth: Auth; view: ReturnType<typeof useMessageView>; dead?: boolean
}) {
  const [state, dispatch] = view
  const { draft: filters, applied, advanced, cursors, follow, marked, dialog, filterError, selectionError } = state
  const { notice, issues: redriveIssues, receipts: redriveReceipts } = summarizeRedrive(state.redriveResults)
  const topic = scope.kind === 'topic'
  const firstPage = !cursors.length
  const list = useLoad<Page<Item>>(path('/messages', { ...scope, before: cursors.at(-1), subject: applied.subject,
    id: applied.id, state: dead ? 'dead_lettered' : applied.state, sort: dead ? 'dead_lettered' : undefined, fromMs: dateResult(applied.from), toMs: dateResult(applied.to) }))
  const items = list.data?.items ?? []
  const canRedrive = (item: Item) => item.state === 'dead_lettered' && canAccess(auth, 'operator', item.namespace)
  const eligible = items.flatMap(item => item.deliveryId && canRedrive(item) ? [item.deliveryId] : [])
  const canSelect = !topic && (eligible.length > 0 || marked.size > 0)
  const markedOnPage = eligible.filter(id => marked.has(id)).length
  const allOnPage = eligible.length > 0 && markedOnPage === eligible.length

  useRefreshInterval(list.refresh, 10_000, followsFirstPage(state))

  function redriven(results: RedriveResult[]) {
    dispatch({ type: 'finishRedrive', results })
    list.refresh()
  }

  const setFilter = (key: keyof typeof filters, value: string) => dispatch({ type: 'editFilter', key, value })
  const toggleIds = (ids: string[], checked: boolean) => dispatch({ type: 'toggleSelection', ids, checked })
  const showMessage = (item: MessageReference) => dispatch({ type: 'showMessage', item })
  const confirmRedrive = (ids: string[]) => dispatch({ type: 'confirmRedrive', ids })
  const closeDialog = () => dispatch({ type: 'closeDialog' })
  const filtered = Object.values(applied).some(Boolean)
  const hasDraft = Object.values(filters).some(Boolean)
  const labels = {
    id: topic ? 'Message ID' : 'Delivery ID', subject: 'Subject', state: topic ? 'Delivery state' : 'State',
    from: dead ? 'Dead-lettered after' : 'Accepted after', to: dead ? 'Dead-lettered before' : 'Accepted before',
  }
  return <section className="panel data-panel messages" aria-label={topic ? 'Published messages' : 'Deliveries'} aria-busy={list.loading}>
    <div className="table-toolbar">
      <div><h2 id="broker-results" tabIndex={-1}>{topic ? 'Published messages' : 'Deliveries'}</h2>
        <p>{follow && marked.size ? 'Auto-refresh paused while items are selected.'
          : follow && !firstPage ? 'Auto-refresh resumes on the first page.'
            : dead ? 'Most recent failure first' : applied.state === 'scheduled' ? 'Earliest scheduled first' : 'Newest entries first'}</p>
      </div>
      <div className="heading-actions"><label className="check"><input type="checkbox" checked={follow}
        onChange={event => dispatch({ type: 'setFollow', follow: event.target.checked })} /> Live first page</label>
        <Refresh run={list.refresh} busy={list.loading || list.refreshing} /></div>
    </div>
    <form className="message-filters" onSubmit={event => {
      event.preventDefault()
      dispatch({ type: 'applyFilters' })
    }}>
      <div className="filter-grid">
        <Field label={labels.id}><input inputMode="numeric" pattern="[0-9]*" placeholder="Exact ID" value={filters.id}
          onChange={event => setFilter('id', event.target.value)} /></Field>
        <Field label="Subject prefix"><input value={filters.subject} placeholder="e.g. orders."
          onChange={event => setFilter('subject', event.target.value)} /></Field>
        {!dead && <Field label={labels.state}><select value={filters.state} onChange={event => setFilter('state', event.target.value)}>
          <option value="">All states</option>{Object.entries(deliveryStates).map(([value, label]) =>
            <option value={value} key={value}>{label}</option>)}</select></Field>}
        <button type="button" className="button secondary" aria-expanded={advanced} aria-controls="delivery-date-fields"
          onClick={() => dispatch({ type: 'toggleDates' })}><SlidersHorizontal size={15} aria-hidden /> Dates</button>
        <Button type="submit" variant="primary">Apply filters</Button>
        {(filtered || hasDraft) && <Button variant="ghost" onClick={() => dispatch({ type: 'clearFilters' })}>Clear filters</Button>}
      </div>
      <div id="delivery-date-fields" hidden={!advanced}>
        <div className="filter-grid date-filters">
          <Field label={labels.from}><input type="datetime-local" value={filters.from}
            onChange={event => setFilter('from', event.target.value)} /></Field>
          <Field label={labels.to}><input type="datetime-local" value={filters.to}
            onChange={event => setFilter('to', event.target.value)} /></Field>
        </div>
      </div>
      {filtered && <ul className="filter-summary" aria-label="Applied filters">
        {(Object.keys(applied) as (keyof typeof applied)[]).filter(key => applied[key]).map(key =>
          <li key={key}>{labels[key]} <strong>{key === 'from' || key === 'to' ? timestamp(dateResult(applied[key]))
            : key === 'state' ? deliveryStates[applied[key]] : applied[key]}</strong></li>)}
      </ul>}
    </form>
    <Notice message={filterError || list.error} /><Notice message={notice} success /><Notice message={redriveIssues} />
    {redriveReceipts.length > 0 && <details className="drawer-section"><summary>Redrive receipts ({redriveReceipts.length})</summary>
      <div className="table-wrap"><table><thead><tr><th>Original delivery</th><th>Copy delivery</th><th>Copy message</th><th>Outcome</th></tr></thead>
        <tbody>{redriveReceipts.map(result => <tr key={result.sourceDeliveryId}>
          <td>#{result.sourceDeliveryId}</td><td>#{result.deliveryId}</td>
          <td><button className="table-link" onClick={() => showMessage({ messageId: result.messageId, deliveryId: result.deliveryId })}>#{result.messageId}</button></td>
          <td>{result.status === 'created' ? 'Created' : 'Already redriven'}{result.removed && ' · Original removed'}</td>
        </tr>)}</tbody>
      </table></div>
    </details>}
    {canSelect && marked.size > 0 && <div className="selection-bar" role="group" aria-label="Dead-letter selection">
      <strong role="status">{marked.size} selected</strong>
      <div className="row-actions">
        <Button onClick={() => dispatch({ type: 'clearSelection' })} variant="ghost">Clear selection</Button>
        <Button onClick={() => confirmRedrive([...marked])} variant="primary"><RotateCcw size={15} aria-hidden /> Redrive selected</Button>
      </div>
    </div>}
    <Notice message={selectionError} />
    {list.data?.items.length ? <div className="table-wrap"><table>
      <thead><tr>{canSelect && <th className="selection-cell"><input type="checkbox" checked={allOnPage} disabled={!eligible.length}
        aria-label="Select dead letters on this page" ref={input => { if (input) input.indeterminate = markedOnPage > 0 && !allOnPage }}
        onChange={event => toggleIds(eligible, event.target.checked)} /></th>}
        <th>ID</th><th>Subject</th>{dead && <th>Target</th>}<th>State</th><th>{topic ? 'Deliveries' : 'Attempt'}</th>
        <th>{dead ? 'Dead-lettered' : 'Accepted'}</th>{dead && <><th>Reason</th><th>Redrive copy</th></>}<th>Actions</th></tr></thead>
      <tbody>{items.map(item => <tr key={item.deliveryId ?? item.messageId}>
        {canSelect && <td className="selection-cell">{item.deliveryId && canRedrive(item) && <input type="checkbox"
          checked={marked.has(item.deliveryId)} aria-label={`Select delivery ${item.deliveryId}`}
          onChange={event => toggleIds([item.deliveryId!], event.target.checked)} />}</td>}
        <td className="mono">#{item.deliveryId ?? item.messageId}</td>
        <td><button className="table-link subject-link" onClick={() => showMessage(item)}>{item.subject}</button></td>
        {dead && <td className="mono">{item.namespace} / {item.target}{item.subscription && `/${item.subscription}`}</td>}
        <td><DeliveryState state={item.state} status={item.status} />
          {(item.status === 'scheduled' || item.status === 'delayed') && <small>
            {item.deliveryPaused && item.availableInMs != null ? <FrozenWait ms={item.availableInMs} />
              : <>{item.status === 'scheduled' ? 'Scheduled for' : 'Retry at'} <MessageTime value={item.availableAtMs} /></>}
          </small>}</td>
        <td>{item.attempt != null ? <Attempts count={item.attempt} limit={item.maxAttempts} /> : item.deliveryCount ?? '—'}</td>
        <td>{timestamp(dead ? item.deadLetteredAtMs : item.acceptedAtMs)}
          {topic && item.scheduledAtMs != null &&
            <small>Original schedule <MessageTime value={item.scheduledAtMs} /></small>}</td>
        {dead && <><td>{item.reason?.replaceAll('_', ' ')}</td>
          <td>{item.redriveMessageId ? <button className="table-link" onClick={() => showMessage({ messageId: item.redriveMessageId!,
            deliveryId: item.redriveDeliveryId })}>Delivery #{item.redriveDeliveryId}</button> : '—'}</td></>}
        <td><div className="row-actions">
          <Button variant="ghost" onClick={() => showMessage(item)}>View</Button>
          {item.deliveryId && canRedrive(item) &&
            <Button variant="ghost" onClick={() => confirmRedrive([item.deliveryId!])}><RotateCcw size={14} aria-hidden /> Redrive</Button>}
        </div></td>
      </tr>)}</tbody></table></div> : list.loading ? <Empty text="Loading messages…" />
      : !list.error && <Empty text={filtered ? applied.state === 'scheduled' ? 'No scheduled entries match the applied filters.'
        : 'No entries match the applied filters.' : dead ? 'No dead letters in this scope.' : 'No entries in this resource yet.'} />}
    {(list.data || cursors.length > 0) && <Pager cursors={cursors} next={list.data?.nextBefore} update={cursors => dispatch({ type: 'changePage', cursors })}
      loading={list.loading || list.refreshing} count={list.data?.items.length} />}
    {dialog?.kind === 'message' && <MessageDialog key={dialog.item.messageId} item={dialog.item} open={showMessage} auth={auth} close={closeDialog} />}
    {dialog?.kind === 'redrive' && <Redrive ids={dialog.ids} auth={auth} close={closeDialog} saved={redriven} />}
  </section>
}

function decodePayload(message: Message): { bytes: Uint8Array<ArrayBuffer>; text?: string; mode: string } | null {
  if (message.payloadBase64 == null) return null
  const bytes = Uint8Array.from(atob(message.payloadBase64), char => char.charCodeAt(0))
  const media = message.contentType.split(';', 1)[0].trim().toLowerCase()
  const json = media === 'application/json' || media.endsWith('+json')
  if (json || media.startsWith('text/')) {
    const parameters = message.contentType.matchAll(/;\s*([^=;\s]+)\s*=\s*(?:"((?:\\.|[^"\\])*)"|([^;\s]+))/g)
    const charset = Array.from(parameters).find(([, name]) => name.toLowerCase() === 'charset')
    let text: string
    try {
      text = new TextDecoder(charset ? (charset[2] ?? charset[3]).replace(/\\(.)/g, '$1') : 'utf-8', { fatal: true }).decode(bytes)
    } catch {
      return { bytes, mode: 'Text preview unavailable' }
    }
    if (json) {
      try { return { bytes, text: JSON.stringify(JSON.parse(text), null, 2), mode: 'JSON' } }
      catch { return { bytes, text, mode: 'Text' } }
    }
    return { bytes, text, mode: 'Text' }
  }
  return { bytes, mode: 'Binary' }
}
const messageTimeFormat = new Intl.DateTimeFormat(undefined, {
  year: 'numeric', month: 'short', day: 'numeric',
  hour: 'numeric', minute: '2-digit', second: '2-digit', timeZoneName: 'short',
})

function duration(ms: number) {
  return ms < 60_000 ? `${number.format(ms / 1000)} s` : `${number.format(ms / 60_000)} min`
}

function FrozenWait({ ms }: { ms: number }) {
  return <>{duration(ms)} after resume</>
}

function MessageTime({ value }: { value?: number | null }) {
  if (value == null) return <>—</>
  const time = new Date(value)
  return <time dateTime={time.toISOString()}>{messageTimeFormat.format(time)}</time>
}

function DeliveryState({ state, status }: { state?: string; status: string }) {
  return <><Status value={status} label={status === 'delayed' ? 'Delayed retry' : undefined} />
    {state && state !== status && <small>Stored as {state.replaceAll('_', ' ')}</small>}</>
}

function MessageDialog({ item, auth, close, open }: { item: MessageReference; auth: Auth; close: () => void
  open: (link: MessageReference) => void }) {
  const [expanded, setExpanded] = useState(item.focusHistory ? item.deliveryId : undefined)
  const [reveal, setReveal] = useState(false)
  const [cursors, setCursors] = useState<string[]>([])
  const [copied, setCopied] = useState(false)
  const [copyError, setCopyError] = useState('')
  const route = `/messages/${item.messageId}`
  const metadata = useLoad<Message>(route)
  const page = useLoad<Message>(cursors.length ? path(route, { before: cursors.at(-1) }) : null)
  const message = metadata.data
  const canReadPayload = !!message && canAccess(auth, 'operator', message.namespace)
  const payload = useLoad<Message>(reveal && canReadPayload ? path(route, { payload: 'true' }) : null)
  const deliveries = cursors.length ? page.data : message
  const history = useDeliveryHistory(message?.namespace, expanded)
  const refreshPage = cursors.length ? page.refresh : metadata.refresh
  const selectedOutsidePage = deliveries && item.deliveryId && !cursors.length &&
    !deliveries.deliveries.some(d => d.id === item.deliveryId)
  const toggle = (id: string) => <button className="table-link" aria-label={`History for delivery #${id}`}
    aria-expanded={expanded === id} onClick={() => {
      if (expanded) refreshPage()
      setExpanded(expanded === id ? undefined : id)
    }}>{expanded === id ? 'Hide history' : 'History'}</button>
  const timeline = expanded && message && <DeliveryHistory key={expanded} id={expanded} view={history}
    acceptedAtMs={message.acceptedAtMs} focus={!!item.focusHistory && expanded === item.deliveryId}
    open={link => open({ ...link, focusHistory: true })} />
  const body = useMemo(() => payload.data ? decodePayload(payload.data) : null, [payload.data])
  const download = () => {
    if (!body) return
    const url = URL.createObjectURL(new Blob([body.bytes], { type: 'application/octet-stream' }))
    const link = document.createElement('a'); link.href = url; link.download = `spool-message-${item.messageId}.bin`; link.click()
    window.setTimeout(() => URL.revokeObjectURL(url), 1000)
  }
  async function copyPayload() {
    if (body?.text == null) return
    setCopyError('')
    try { await navigator.clipboard.writeText(body.text); setCopied(true) }
    catch { setCopyError('Clipboard access is unavailable. Select the text or download the payload.') }
  }
  return <Modal title={`Message #${item.messageId}`} close={close} drawer>
    <Notice message={metadata.error} />
    {metadata.loading && <Empty text="Loading message…" />}
    {message && <>
      <div className="message-overview"><div><h3>{message.subject}</h3>
        <p>{message.namespace}{item.deliveryId && ` · Selected delivery #${item.deliveryId}`}</p></div></div>
      <dl className="definition message-definition">
        {Object.entries({ Accepted: <MessageTime value={message.acceptedAtMs} />,
          'Original schedule': message.scheduledAtMs != null ? <MessageTime value={message.scheduledAtMs} /> : null,
          'Original expiry': message.expiresAtMs != null ? <MessageTime value={message.expiresAtMs} /> : null,
          'TTL (ms)': message.ttlMs, 'Content type': message.contentType,
          Correlation: message.correlationId, Deduplication: message.deduplicationKey }).filter(([, value]) => value != null)
          .map(([label, value]) => <div key={label}><dt>{label}</dt><dd>{value}</dd></div>)}
      </dl>
      {message.headers.length > 0 && <details className="drawer-section"><summary>Headers ({message.headers.length})</summary>
        <pre className="payload">{JSON.stringify(message.headers, null, 2)}</pre></details>}
      <section className="drawer-section" aria-label="Payload">
        <div className="payload-head"><div><h3>Payload</h3>{body && <p>{body.mode} · {body.bytes.length.toLocaleString()} bytes</p>}</div>
          <div className="row-actions">
            {body ? <>
              {body.text != null && navigator.clipboard && <Button onClick={() => void copyPayload()}><Copy size={15} aria-hidden /> {copied ? 'Copied' : 'Copy text'}</Button>}
              <Button onClick={download}><ArrowDownToLine size={15} aria-hidden /> Download bytes</Button>
            </> : canReadPayload && <Button disabled={payload.loading} onClick={() => reveal ? payload.refresh() : setReveal(true)}>
              {payload.loading ? 'Loading payload…' : 'Show payload'}
            </Button>}
          </div>
        </div>
        <Notice message={payload.error || copyError} />
        {body?.text != null && <pre className="payload" tabIndex={0} aria-label="Payload text">{body.text}</pre>}
        {!canReadPayload && <p>Payload access requires the Operator role in this namespace.</p>}
      </section>
      <section className="drawer-section" aria-label="Delivery history">
        <div className="payload-head"><h3>Delivery details</h3>
          <Refresh run={() => { refreshPage(); if (expanded) history.refresh() }}
            busy={page.loading || page.refreshing || metadata.refreshing || history.refreshing} /></div>
        <Notice message={page.error} />
        {page.loading && <Empty text="Loading deliveries…" />}
        {selectedOutsidePage && item.deliveryId && <div className="delivery-pages">
          <p>Selected delivery #{item.deliveryId} is on another page. {toggle(item.deliveryId)}</p>
          {expanded === item.deliveryId && timeline}
        </div>}
        {deliveries && <div className="table-wrap delivery-pages"><table><thead><tr><th>ID</th><th>Target</th><th>State</th><th>Attempt</th><th>Timing</th></tr></thead>
          <tbody>{deliveries.deliveries.map(snapshot => {
            const delivery = history.data?.id === snapshot.id ? history.data : snapshot
            return <Fragment key={delivery.id}><tr>
            <td><span className="mono">#{delivery.id}</span><br />{toggle(delivery.id)}</td><td>{delivery.target}{delivery.subscription ? '/' + delivery.subscription : ''}</td>
            <td><DeliveryState state={delivery.state} status={delivery.removedAtMs ? 'removed_after_redrive' : delivery.status} />
              {delivery.reason && <small>{delivery.reason.replaceAll('_', ' ')}</small>}</td><td><Attempts count={delivery.attempt} limit={delivery.maxAttempts} /></td>
            <td>{(delivery.status === 'scheduled' || delivery.status === 'delayed') && delivery.availableInMs != null
              && <div><FrozenWait ms={delivery.availableInMs} /></div>}
              {delivery.availableAtMs != null && ['scheduled', 'delayed', 'ready'].includes(delivery.status) &&
                <div>{delivery.status === 'scheduled' ? 'Scheduled for'
                : delivery.status === 'delayed' ? 'Retry at' : 'Available since'} <MessageTime value={delivery.availableAtMs} /></div>}
              {delivery.deliveryPaused && delivery.ttlRemainingMs != null && <div>TTL remaining {duration(delivery.ttlRemainingMs)} (frozen)</div>}
              {delivery.expiresAtMs != null && <div>TTL ends <MessageTime value={delivery.expiresAtMs} /></div>}
              {delivery.leaseExpiresAtMs != null && <div>Lease end {timestamp(delivery.leaseExpiresAtMs)}</div>}
              {delivery.completedAtMs != null && <div>Completed {timestamp(delivery.completedAtMs)}</div>}
              {delivery.deadLetteredAtMs != null && <div>Dead-lettered {timestamp(delivery.deadLetteredAtMs)}</div>}
              {delivery.removedAtMs != null && <small>Removed {timestamp(delivery.removedAtMs)}</small>}
              {delivery.leaseOwner && <small>Owner {delivery.leaseOwner}</small>}</td>
          </tr>
          {expanded === delivery.id && <tr><td colSpan={5} className="history-cell">
            {timeline}
          </td></tr>}
          </Fragment>})}</tbody></table></div>}
        {(cursors.length > 0 || deliveries?.nextBefore) && <Pager cursors={cursors} next={deliveries?.nextBefore}
          update={next => { setExpanded(undefined); setCursors(next) }} loading={page.loading} count={deliveries?.deliveries.length} />}
      </section>
    </>}
  </Modal>
}
function Redrive({ ids, auth, close, saved }: { ids: string[]; auth: Auth; close: () => void; saved: (results: RedriveResult[]) => void }) {
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  async function submit(removeSource: boolean) {
    setBusy(true); setError('')
    try {
      const { results } = await request<{ results: RedriveResult[] }>('/dead-letters/redrive', 'POST',
        { deliveryIds: ids, removeSource }, auth.csrf)
      saved(results)
    } catch (error) { setError((error as Error).message) } finally { setBusy(false) }
  }
  return <Modal title={ids.length === 1 ? `Redrive delivery #${ids[0]}` : `Redrive ${ids.length} dead letters?`}
    close={() => { if (!busy) close() }}>
    <p>Each selected dead letter is sent to its original queue or subscription. Choose whether to keep the originals in the delivery lists.</p>
    <p>Replaying an already redriven item uses its existing delivery.</p>
    <Notice message={error} />
    <div className="form-actions"><Button onClick={close} disabled={busy}>Cancel</Button>
      <Button disabled={busy} onClick={() => void submit(false)}>Redrive and keep</Button>
      <Button variant="danger" disabled={busy} onClick={() => void submit(true)}>Redrive and remove</Button>
    </div>
  </Modal>
}
