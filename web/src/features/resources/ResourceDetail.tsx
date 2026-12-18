import { RetryControl } from '../retry/RetryControl'
import { Suspense, useState } from 'react'
import { ArrowDownToLine, ArrowRight, ChevronRight, Clock3, Gauge, Layers3, Radio } from 'lucide-react'
import { backlog, deliveryEligibility } from '../../series'
import { Button, Empty, LiveStatus, Metric, Notice } from '../../components'
import type { Resource, Auth } from '../../api/contracts'
import { useLive } from '../../hooks/useLive'
import { path } from '../../api/client'
import { scopeFor, groups, resourceLink } from './links'
import { timestamp, number } from '../../formatting'
import { Chart, Range } from '../telemetry/chart'
import { useSeries } from '../../hooks/useSeries'
import { isDeliveryTarget, DeliveryControl } from './DeliveryControl'
import { useMessageView, Messages } from '../messages/Messages'
import { FrozenWait, MessageTime } from '../messages/presentation'

const pendingAge = [{ key: 'oldestMs', label: 'Oldest pending (ms)' }]
const readyAge = { key: 'oldestReadyAgeMs', label: 'Oldest ready (ms)' }
const queueEligibility = [...deliveryEligibility, { key: 'orderingBlocked', label: 'Blocked by ordering key' }]

export function ResourceDetail({ resource, auth, listNamespace }: { resource: Resource; auth: Auth; listNamespace: string }) {
  const scope = scopeFor(resource)
  const live = useLive(scope)
  const [minutes, setMinutes] = useState(15)
  const messages = useMessageView()
  function showState(state: 'scheduled' | 'ordering_blocked') {
    messages[1]({ type: 'showState', state })
    document.getElementById('broker-results')?.focus()
  }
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
        {resource.kind === 'queue' && <div><dt>Blocked by ordering key</dt><dd>{counts?.orderingBlocked == null
          ? '—' : number.format(counts.orderingBlocked)}</dd></div>}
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
    {resource.kind !== 'topic' && (counts?.scheduled ?? 0) > 0 &&
      <Button variant="ghost" onClick={() => showState('scheduled')}>View scheduled <ArrowDownToLine size={15} aria-hidden /></Button>}
    {resource.kind === 'queue' && (counts?.orderingBlocked ?? 0) > 0 &&
      <Button variant="ghost" onClick={() => showState('ordering_blocked')}>View blocked <ArrowDownToLine size={15} aria-hidden /></Button>}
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
          description={resource.kind === 'queue' ? 'Ready, paused, scheduled, waiting for retry or blocked by an earlier delivery'
            : 'Ready now, ready after resume, scheduled or waiting for retry'}
          series={resource.kind === 'queue' ? queueEligibility : deliveryEligibility} {...series} cadence={series.cadence ?? 15000} />}
      </div></Suspense>
    </section>
    <Messages scope={scope} auth={auth} view={messages} />
  </>
}
