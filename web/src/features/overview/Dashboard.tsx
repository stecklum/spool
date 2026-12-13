import { Suspense, useMemo, useState } from 'react'
import { Activity, ArrowRight, ArrowUpRight, Layers3, ShieldCheck, TriangleAlert } from 'lucide-react'
import {
  activity,
  amqpPublishOutcomes,
  deliveryProblems,
  httpTraffic,
  latency,
  messageActivity,
  operationalFailures,
  pollingTraffic,
  receiveOutcomes,
  settlements,
  throughput,
  waitLatency,
} from '../../series'
import { overviewSeries, type OverviewHistory } from './overview-series'
import { Empty, LiveStatus, Metric, Notice } from '../../components'
import type { Point } from '../../api/contracts'
import { useLoad } from '../../hooks/useLoad'
import { useRefreshInterval } from '../../hooks/useRefreshInterval'
import { path } from '../../api/client'
import { timestamp, number } from '../../formatting'
import type { Live } from '../../hooks/useLive'
import { Chart, Range } from '../telemetry/chart'
import { useSeries } from '../../hooks/useSeries'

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
