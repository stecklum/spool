import { lazy, Suspense, useEffect, useMemo, useState, type FormEvent } from 'react'
import { Activity, ArrowDownToLine, ArrowLeft, ArrowUpRight, Box, Clock3, Gauge, Layers3, Plus, Radio, RotateCcw, ShieldCheck, Trash2 } from 'lucide-react'
import { activity, backlog, httpTraffic, latency, settlements, throughput } from './series'
import { Button, Empty, Field, LiveStatus, Metric, Modal, Next, Notice, Refresh, Status } from './components'
import {
  type History, type Item, type Kind, type Message,
  type Page, type Point, type Resource, type Role, type Scope,
  useLoad, useLive, path, request, scopeFor, timestamp,
} from './api'

const Chart = lazy(() => import('./charts'))
type Auth = { role: Role; csrf: string }
type Live = ReturnType<typeof useLive>
const rangeChoices = [[15, '15 minutes'], [60, '1 hour'], [360, '6 hours'], [1440, '24 hours']] as const

function useSeries(scope: Scope, live: Live, minutes: number) {
  const history = useLoad<History>(path('/telemetry/history', { ...scope, minutes }))
  const points = useMemo(() => {
    const floor = Date.now() - minutes * 60_000
    const values = new Map<number, Point>()
    for (const point of [...(history.data?.points ?? []), ...live.points]) {
      if (point.timeMs >= floor) values.set(point.timeMs, point)
    }
    return [...values.values()].sort((a, b) => a.timeMs - b.timeMs)
  }, [history.data, live.points, minutes])
  return { points, cadence: history.data?.bucketMs, error: history.error, refresh: history.refresh }
}
function Range({ minutes, change }: { minutes: number; change: (minutes: number) => void }) {
  return <select aria-label="Chart time range" className="range" value={minutes} onChange={event => change(Number(event.target.value))}>
    {rangeChoices.map(([value, name]) => <option value={value} key={value}>{name}</option>)}
  </select>
}
export function Dashboard({ live }: { live: Live }) {
  const [minutes, setMinutes] = useState(60)
  const series = useSeries({}, live, minutes)
  const metric = live.sample?.global?.values
  return <>
    <div className="page-heading"><div><h1>Overview</h1><p>Broker health, traffic and storage in one place.</p></div>
      <div className="heading-actions"><LiveStatus status={live.status} /><Range minutes={minutes} change={setMinutes} /></div>
    </div>
    <div className="health-strip"><div className="health-icon"><Activity size={21} /></div>
      <div><strong>{live.sample ? live.sample.ready ? 'Broker ready' : 'Broker not ready' : 'Waiting for broker'}</strong>
        <p>{live.sample ? `Last update at ${timestamp(live.sample.timeMs)}` : 'The console is opening a live connection.'}</p></div>
      <div className="health-version"><span>Storage</span><strong>SQLite WAL</strong></div>
    </div>
    <div className="metrics-grid">
      <Metric label="Published" value={metric?.['messages.created/s']} unit="/s" icon={<ArrowUpRight size={17} />} />
      <Metric label="Completed" value={metric?.['deliveries.completed/s']} unit="/s" icon={<ShieldCheck size={17} />} />
      <Metric label="HTTP p95" value={metric?.['http.request.duration.p95Ms']} unit="ms" icon={<Clock3 size={17} />} />
      <Metric label="Storage channel" value={metric?.['storage.channel.used']} unit="/ 32" icon={<Layers3 size={17} />} />
    </div>
    {series.error && <Notice message="Historical samples are temporarily unavailable. Live data can still appear." />}
    <Suspense fallback={<Empty text="Loading diagrams…" />}><div className="chart-grid">
      <Chart title="Message throughput" description="Published, received and completed per second" series={throughput} {...series} />
      <Chart title="HTTP & storage latency" description="Histogram upper-bound estimates in milliseconds" series={latency} {...series} />
      <Chart title="Retries & errors" description="Retry, lease loss and rejection signals per second" series={activity} {...series} />
      <Chart title="Storage pressure" description="Channel occupancy, including reserved capacity"
        series={[{ key: 'storage.channel.used', label: 'Slots in use' }]} {...series} />
      <Chart title="HTTP & webhook traffic" description="Requests, rejections and delivery attempts per second"
        series={httpTraffic} {...series} />
      <Chart title="Lease & publish activity" description="Lease renewals, abandons and deduplication per second"
        series={settlements} {...series} />
    </div></Suspense>
  </>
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

export function Resources({ kind, auth }: { kind: Kind; auth: Auth }) {
  const [namespace, setNamespace] = useState('')
  const [after, setAfter] = useState<string>()
  const [selected, setSelected] = useState<Resource>()
  const [editor, setEditor] = useState<{ resource: Resource; mode: 'create' | 'update' | 'delete' }>()
  const [message, setMessage] = useState('')
  const list = useLoad<Page<Resource>>(path('/resources', { kind, namespace: namespace || undefined, after }))
  const namespaces = useLoad<Page<Resource>>('/resources?kind=namespace')
  const [title, description] = groups[kind]
  if (selected && selected.kind !== 'namespace') {
    return <><Button onClick={() => setSelected(undefined)} variant="ghost"><ArrowLeft size={16} /> {title}</Button>
      <ResourceDetail key={`${selected.namespace}/${selected.topic}/${selected.name}`} resource={selected} auth={auth} /></>
  }
  return <>
    <div className="page-heading"><div><h1>{title}</h1><p>{description}</p></div><div className="heading-actions">
      <Refresh run={list.refresh} />
      {auth.role === 'admin' && <Button variant="primary" onClick={() => setEditor({ resource: initial(kind, namespace), mode: 'create' })}>
        <Plus size={17} /> New {kind}
      </Button>}
    </div></div>
    <Notice message={message} success />
    <Notice message={list.error} />
    <section className="panel data-panel">
      <div className="table-toolbar">
        <h2>{title}</h2>
        {kind !== 'namespace' && <div className="toolbar-field"><label htmlFor="namespace-filter">Namespace</label>
          <input id="namespace-filter" list="resource-namespaces" placeholder="All namespaces" value={namespace}
            onChange={event => { setNamespace(event.target.value); setAfter(undefined) }} />
          <datalist id="resource-namespaces">{namespaces.data?.items.map(item => <option key={item.name} value={item.name} />)}</datalist>
        </div>}
      </div>
      {list.loading ? <Empty text="Loading resources…" /> : list.data?.items.length ? <div className="table-wrap">
        <table><thead><tr><th>Name</th>{kind !== 'namespace' && <th>Namespace</th>}
          {kind === 'subscription' && <><th>Topic</th><th>Filters</th></>}<th>Actions</th></tr></thead>
          <tbody>{list.data.items.map(resource => <tr key={`${resource.namespace}/${resource.topic}/${resource.name}`}>
            <td><button className="table-link" onClick={() => resource.kind === 'namespace'
              ? window.location.assign('#queues') : setSelected(resource)}><Box size={16} />{resource.name}</button></td>
            {kind !== 'namespace' && <td className="mono">{resource.namespace}</td>}
            {kind === 'subscription' && <><td>{resource.topic}</td><td>{resource.filters.join(', ')}</td></>}
            <td><div className="row-actions">
              {kind !== 'namespace' && <Button variant="ghost" onClick={() => setSelected(resource)}>Inspect <ArrowUpRight size={14} /></Button>}
              {auth.role === 'admin' && kind === 'subscription' && <Button variant="ghost" onClick={() => setEditor({ resource, mode: 'update' })}>Edit filters</Button>}
              {auth.role === 'admin' && <Button variant="ghost" onClick={() => setEditor({ resource, mode: 'delete' })}><Trash2 size={15} /> Delete</Button>}
            </div></td>
          </tr>)}</tbody></table>
      </div> : <Empty text={`No ${title.toLowerCase()} match this view.`} />}
      <div className="pager">{after && <Button onClick={() => setAfter(undefined)}>First page</Button>}
        <Next cursor={list.data?.nextAfter} move={setAfter} /></div>
    </section>
    {editor && <ResourceEditor {...editor} auth={auth} close={() => setEditor(undefined)}
      saved={() => { setMessage(`Resource ${editor.mode === 'delete' ? 'deleted' : 'saved'}.`); list.refresh(); setEditor(undefined) }} />}
  </>
}

function ResourceEditor({ resource, mode, auth, close, saved }: { resource: Resource; mode: 'create' | 'update' | 'delete'; auth: Auth; close: () => void; saved: () => void }) {
  const [form, setForm] = useState(resource)
  const [filters, setFilters] = useState(resource.filters.join('\n'))
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  const submit = async (event: FormEvent) => {
    event.preventDefault(); setBusy(true); setError('')
    try {
      await request('/resources', mode === 'create' ? 'POST' : mode === 'update' ? 'PUT' : 'DELETE', {
        ...form, namespace: form.kind === 'namespace' ? form.name : form.namespace,
        filters: form.kind === 'subscription' ? filters.split('\n').map(line => line.trim()).filter(Boolean) : [],
      }, auth.csrf)
      saved()
    } catch (error) { setError((error as Error).message) } finally { setBusy(false) }
  }
  return <Modal title={mode === 'delete' ? `Delete ${resource.kind}` : mode === 'update' ? 'Edit subject filters' : `New ${resource.kind}`} close={close}>
    <form className="stack" onSubmit={submit}>
      {mode === 'delete' ? <p>Delete <strong>{resource.name}</strong>? The resource must be empty and unreferenced.</p> :
        <>
          {resource.kind !== 'namespace' && <Field label="Namespace"><input required disabled={mode !== 'create'}
            value={form.namespace} onChange={event => setForm({ ...form, namespace: event.target.value })} /></Field>}
          {resource.kind === 'subscription' && <Field label="Topic"><input required disabled={mode !== 'create'}
            value={form.topic ?? ''} onChange={event => setForm({ ...form, topic: event.target.value })} /></Field>}
          <Field label="Name"><input required disabled={mode !== 'create'} value={form.name}
            onChange={event => setForm({ ...form, name: event.target.value })} /></Field>
          {resource.kind === 'subscription' && <Field label="Subject filters, one per line"><textarea required rows={4} value={filters}
            onChange={event => setFilters(event.target.value)} /></Field>}
        </>}
      <Notice message={error} />
      <div className="form-actions"><Button onClick={close}>Cancel</Button>
        <Button type="submit" disabled={busy} variant={mode === 'delete' ? 'danger' : 'primary'}>{mode === 'delete' ? 'Delete resource' : 'Save resource'}</Button></div>
    </form>
  </Modal>
}

function ResourceDetail({ resource, auth }: { resource: Resource; auth: Auth }) {
  const scope = scopeFor(resource)
  const live = useLive(scope)
  const [minutes, setMinutes] = useState(60)
  const series = useSeries(scope, live, minutes)
  const counts = live.sample?.target
  return <>
    <div className="page-heading"><div><h1>{resource.name}</h1><p>{resource.namespace} / {resource.topic ? resource.topic + ' / ' : ''}{resource.kind}</p></div>
      <div className="heading-actions"><LiveStatus status={live.status} /><Range minutes={minutes} change={setMinutes} /></div>
    </div>
    <div className="metrics-grid">
      <Metric label="Pending" value={counts?.pending} icon={<Layers3 size={17} />} />
      <Metric label="Ready" value={counts?.ready} icon={<Gauge size={17} />} />
      <Metric label="Leased" value={counts?.leased} icon={<Clock3 size={17} />} />
      <Metric label="Dead letters" value={counts?.deadLettered} icon={<Radio size={17} />} />
    </div>
    <Suspense fallback={<Empty text="Loading diagrams…" />}><div className="chart-grid">
      <Chart title="Backlog over time" description="Pending, ready, leased and dead-lettered deliveries" series={backlog} {...series} />
      <Chart title="Oldest pending delivery" description="Time since acceptance in milliseconds"
        series={[{ key: 'oldestMs', label: 'Age (ms)' }]} {...series} />
    </div></Suspense>
    {series.error && <Notice message="Historical samples are temporarily unavailable." />}
    <Messages scope={scope} auth={auth} />
  </>
}

export function DeadLetters({ auth }: { auth: Auth }) {
  const [namespace, setNamespace] = useState('')
  return <>
    <div className="page-heading"><div><h1>Dead letters</h1><p>Inspect terminal failures and send a fresh delivery to the same target.</p></div>
      <Field label="Namespace"><input value={namespace} placeholder="All namespaces" onChange={event => setNamespace(event.target.value)} /></Field>
    </div>
    <Messages key={namespace} scope={{ namespace: namespace || undefined }} auth={auth} dead />
  </>
}

function Messages({ scope, auth, dead = false }: { scope: Scope; auth: Auth; dead?: boolean }) {
  const [filters, setFilters] = useState({ subject: '', id: '', state: '', from: '', to: '' })
  const [applied, setApplied] = useState(filters)
  const [before, setBefore] = useState<string>()
  const [selected, setSelected] = useState<Item>()
  const [follow, setFollow] = useState(true)
  const [replay, setReplay] = useState<string>()
  const [notice, setNotice] = useState('')
  const date = (value: string) => value ? new Date(value).getTime() : undefined
  const list = useLoad<Page<Item>>(path('/messages', { ...scope, before, subject: applied.subject,
    id: applied.id, state: dead ? 'dead_lettered' : applied.state, fromMs: date(applied.from), toMs: date(applied.to) }))
  useEffect(() => {
    if (!follow || before || selected) return
    const timer = window.setInterval(list.refresh, 10000)
    return () => clearInterval(timer)
  }, [follow, before, selected, list.refresh])
  return <section className="panel data-panel">
    <div className="table-toolbar"><div><h2>{scope.kind === 'topic' ? 'Published messages' : 'Deliveries'}</h2>
      {list.loading && <small>Loading page…</small>}</div>
      <div className="heading-actions"><label className="check"><input type="checkbox" checked={follow} onChange={event => setFollow(event.target.checked)} /> Live first page</label>
        <Refresh run={list.refresh} /></div>
    </div>
    <form className="filter-grid message-filters" onSubmit={event => { event.preventDefault(); setBefore(undefined); setApplied(filters) }}>
      <Field label={scope.kind === 'topic' ? 'Message ID' : 'Delivery ID'}><input inputMode="numeric" pattern="[0-9]*" value={filters.id}
        onChange={event => setFilters({ ...filters, id: event.target.value })} /></Field>
      <Field label="Subject prefix"><input value={filters.subject} onChange={event => setFilters({ ...filters, subject: event.target.value })} /></Field>
      {!dead && <Field label="State"><select value={filters.state} onChange={event => setFilters({ ...filters, state: event.target.value })}>
        <option value="">All states</option>{['ready', 'delayed', 'available', 'leased', 'expired_lease', 'completed', 'dead_lettered', 'ttl_due'].map(value =>
          <option value={value} key={value}>{value.replaceAll('_', ' ')}</option>)}</select></Field>}
      <Field label="Accepted after"><input type="datetime-local" value={filters.from}
        onChange={event => setFilters({ ...filters, from: event.target.value })} /></Field>
      <Field label="Accepted before"><input type="datetime-local" value={filters.to}
        onChange={event => setFilters({ ...filters, to: event.target.value })} /></Field>
      <Button type="submit">Apply filters</Button>
    </form>
    <Notice message={list.error} /><Notice message={notice} success />
    {list.data?.items.length ? <div className="table-wrap"><table>
      <thead><tr><th>ID</th><th>Subject</th><th>State</th><th>{scope.kind === 'topic' ? 'Deliveries' : 'Attempt'}</th><th>Accepted</th>{dead && <th>Reason</th>}<th>Action</th></tr></thead>
      <tbody>{list.data.items.map(item => <tr key={item.deliveryId ?? item.messageId}>
        <td className="mono">#{item.deliveryId ?? item.messageId}</td>
        <td><button className="table-link" onClick={() => setSelected(item)}>{item.subject}</button></td>
        <td><Status value={item.status} /></td><td>{item.attempt ?? item.deliveryCount ?? '—'}</td>
        <td>{timestamp(item.acceptedAtMs)}</td>{dead && <td>{item.reason?.replaceAll('_', ' ')}</td>}
        <td><div className="row-actions">
          <Button variant="ghost" onClick={() => setSelected(item)}>View</Button>
          {item.deliveryId && item.state === 'dead_lettered' && auth.role !== 'viewer' &&
            <Button variant="ghost" onClick={() => setReplay(item.deliveryId)}><RotateCcw size={14} /> Redrive</Button>}
        </div></td>
      </tr>)}</tbody></table></div> : !list.loading && <Empty text="No matching messages or deliveries." />}
    <div className="pager">{before && <Button onClick={() => setBefore(undefined)}>First page</Button>}
      <Next cursor={list.data?.nextBefore} move={setBefore} /></div>
    {selected && <MessageDialog key={selected.messageId} id={selected.messageId} auth={auth} close={() => setSelected(undefined)} />}
    {replay && <Redrive id={replay} auth={auth} close={() => setReplay(undefined)}
      saved={message => { setNotice(message); setReplay(undefined); list.refresh() }} />}
  </section>
}

function decodePayload(message: Message): { bytes: Uint8Array<ArrayBuffer>; text?: string; mode: string } | null {
  if (message.payloadBase64 == null) return null
  const bytes = Uint8Array.from(atob(message.payloadBase64), char => char.charCodeAt(0))
  const media = message.contentType.toLowerCase().split(';')[0]
  if (media === 'application/json' || media.endsWith('+json') || media.startsWith('text/')) {
    const text = new TextDecoder().decode(bytes)
    if (media === 'application/json' || media.endsWith('+json')) {
      try { return { bytes, text: JSON.stringify(JSON.parse(text), null, 2), mode: 'JSON' } } catch { return { bytes, text, mode: 'Text' } }
    }
    return { bytes, text, mode: 'Text' }
  }
  return { bytes, mode: 'Binary' }
}
function MessageDialog({ id, auth, close }: { id: string; auth: Auth; close: () => void }) {
  const [payload, setPayload] = useState(false)
  const [before, setBefore] = useState<string>()
  const data = useLoad<Message>(path(`/messages/${id}`, { payload: payload ? 'true' : undefined, before }))
  const message = data.data
  const body = message ? decodePayload(message) : null
  const download = () => {
    if (!body) return
    const url = URL.createObjectURL(new Blob([body.bytes], { type: 'application/octet-stream' }))
    const link = document.createElement('a'); link.href = url; link.download = `spool-message-${id}.bin`; link.click()
    window.setTimeout(() => URL.revokeObjectURL(url), 1000)
  }
  return <Modal title={`Message #${id}`} close={close}>
    <Notice message={data.error} />
    {data.loading && <Empty text="Loading message…" />}
    {message && <>
      <dl className="definition">
        {Object.entries({ Subject: message.subject, Namespace: message.namespace, 'Content type': message.contentType,
          Accepted: timestamp(message.acceptedAtMs), Expires: timestamp(message.expiresAtMs), 'TTL (ms)': message.ttlMs,
          Correlation: message.correlationId, Deduplication: message.deduplicationKey }).map(([label, value]) =>
          <div key={label}><dt>{label}</dt><dd>{value ?? '—'}</dd></div>)}
      </dl>
      {message.headers.length > 0 && <details><summary>Headers</summary><pre className="payload">{JSON.stringify(message.headers, null, 2)}</pre></details>}
      <h3>Delivery history</h3>
      <div className="table-wrap"><table><thead><tr><th>ID</th><th>Target</th><th>State</th><th>Attempt</th><th>Lease / completion</th></tr></thead>
        <tbody>{message.deliveries.map(delivery => <tr key={delivery.id}>
          <td className="mono">#{delivery.id}</td><td>{delivery.target}{delivery.subscription ? '/' + delivery.subscription : ''}</td>
          <td><Status value={delivery.state} />{delivery.reason && <small>{delivery.reason}</small>}</td><td>{delivery.attempt}</td>
          <td>{timestamp(delivery.leaseExpiresAtMs ?? delivery.completedAtMs ?? delivery.deadLetteredAtMs)}
            {delivery.leaseOwner && <small>{delivery.leaseOwner}</small>}</td>
        </tr>)}</tbody></table></div>
      <Next cursor={message.nextBefore} move={setBefore} />
      <div className="payload-head"><h3>Payload</h3>
        {body ? <Button onClick={download}><ArrowDownToLine size={15} /> Download bytes</Button>
          : auth.role !== 'viewer' && <Button onClick={() => setPayload(true)}>Show payload</Button>}</div>
      {body ? body.text != null ? <pre className="payload">{body.text}</pre> : <p>{body.mode} · {body.bytes.length} bytes</p> :
        auth.role === 'viewer' ? <p>Payload access requires the Operator role.</p> : null}
    </>}
  </Modal>
}
function Redrive({ id, auth, close, saved }: { id: string; auth: Auth; close: () => void; saved: (message: string) => void }) {
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  return <Modal title={`Redrive delivery #${id}`} close={close}>
    <p>A fresh delivery goes to the same target. The original dead letter remains in history.</p>
    <Notice message={error} />
    <div className="form-actions"><Button onClick={close}>Cancel</Button>
      <Button variant="primary" disabled={busy} onClick={async () => {
        setBusy(true); setError('')
        try {
          const result = await request<{ deliveryId: string; existing: boolean }>(`/deliveries/${id}/redrive`, 'POST', undefined, auth.csrf)
          saved(result.existing ? `Redrive already exists as #${result.deliveryId}.` : `Created delivery #${result.deliveryId}.`)
        } catch (error) { setError((error as Error).message) } finally { setBusy(false) }
      }}>Redrive</Button></div>
  </Modal>
}
