import { Attempts, describePolicy, duration } from '../retry/presentation'
import { deadLetterReason } from './presentation'
import type { RetrySettings } from '../retry/schedule'
import { useEffect, useRef } from 'react'
import { number } from '../../formatting'
import { useLoad } from '../../hooks/useLoad'
import { useRefreshInterval } from '../../hooks/useRefreshInterval'
import type { Delivery } from '../../api/contracts'
import { Notice, Refresh } from '../../components'

type Link = { messageId: string; deliveryId: string }
type Attempt = {
  attempt: number; startedAtMs: number | null; application: string | null; transport: string | null
  leaseExpiresAtMs: number; renewals: number; releases: number; lastReleaseMs: number | null
  finishedAtMs: number | null; outcome: 'leased' | 'released' | 'completed' | 'retry' | 'dead_lettered'
  failure: 'abandoned' | 'lease_expired' | 'ttl_expired' | 'consumer_rejected' | null; retryDelayMs: number | null
}
type History = Delivery & {
  history: { retryPolicy?: RetrySettings; partial: boolean; attempts: Attempt[]; redrivenFrom: Link | null; redrivenTo: Link | null }
}

export function useDeliveryHistory(namespace?: string, id?: string | null) {
  const view = useLoad<History>(namespace && id
    ? `/namespaces/${encodeURIComponent(namespace)}/deliveries/${id}/history` : null)
  const active = view.data?.state === 'available' || view.data?.state === 'leased'
  useRefreshInterval(view.refresh, 5000, active && !view.error && !view.refreshing)
  return { ...view, active }
}

const outcomes = { leased: 'Lease granted', released: 'Released', retry: 'Retry scheduled',
  completed: 'Completed', dead_lettered: 'Dead-lettered' }
const failures = { abandoned: 'Consumer returned the delivery', lease_expired: 'Lease expired', ttl_expired: 'TTL expired',
  consumer_rejected: 'Explicitly rejected by consumer' }
const dateTime = new Intl.DateTimeFormat(undefined, {
  year: 'numeric', month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit', second: '2-digit', fractionalSecondDigits: 3,
})
function When({ ms }: { ms: number }) {
  return <time dateTime={new Date(ms).toISOString()}>{dateTime.format(ms)}</time>
}

function AttemptRow({ attempt: a, status }: { attempt: Attempt; status: string }) {
  const end = a.finishedAtMs
  const label = a.outcome !== 'leased' ? outcomes[a.outcome]
    : status === 'ttl_due' ? 'TTL expired · awaiting recovery'
    : status === 'expired_lease' ? 'Lease expired · awaiting recovery' : outcomes.leased
  return <li data-outcome={a.outcome}>
    <div><strong>{label}</strong> · Attempt {a.attempt}</div>
    <p>{a.application || 'Unknown application'} · {a.transport?.toUpperCase() ?? 'Unknown transport'}</p>
    <p>{a.startedAtMs != null ? <>Reserved <When ms={a.startedAtMs} /></> : 'Reservation time unavailable'}</p>
    {end != null && <p>Ended <When ms={end} />
      {a.startedAtMs != null && end >= a.startedAtMs && <> · {number.format(end - a.startedAtMs)} ms</>}</p>}
    <p>Lease deadline <When ms={a.leaseExpiresAtMs} /> · Renewals {a.renewals}</p>
    {a.lastReleaseMs != null && <p>AMQP releases {a.releases} · Last <When ms={a.lastReleaseMs} /></p>}
    {a.failure && <p>{failures[a.failure]}
      {a.retryDelayMs != null && <> · Retry delay {duration(a.retryDelayMs)}</>}
    </p>}
  </li>
}

export function DeliveryHistory({ id, acceptedAtMs, view, open, focus }: {
  id: string; acceptedAtMs: number; view: ReturnType<typeof useDeliveryHistory>; open: (link: Link) => void; focus: boolean
}) {
  const panel = useRef<HTMLElement>(null)
  useEffect(() => { if (focus) panel.current?.focus() }, [focus])
  const delivery = view.data
  const row = delivery?.history
  const latest = row?.attempts[0]
  return <section ref={panel} tabIndex={-1} className="attempt-history" aria-label={`History of delivery #${id}`}>
    <div className="payload-head">
      <h4>Delivery #{id}{delivery && ' · ' + delivery.target + (delivery.subscription ? '/' + delivery.subscription : '')}</h4>
      <Refresh run={view.refresh} busy={view.refreshing || view.loading} />
    </div>
    {view.loading && <p role="status">Loading delivery history…</p>}
    <Notice message={view.error} />
    {!view.error && row && delivery && <>
      {view.active && <p>Updates every 5 seconds</p>}
      {row.retryPolicy && <p><strong>{row.partial ? 'Effective policy after upgrade' : 'Policy at creation'}</strong> · {describePolicy(row.retryPolicy)}<br />
        Attempts used <Attempts count={delivery.attempt} limit={row.retryPolicy.maxAttempts} /></p>}
      {row.partial && <p>Partial history. Activity before the broker upgrade may be missing.</p>}
      {row.redrivenFrom && <button className="table-link" onClick={() => open(row.redrivenFrom!)}>
        Original message #{row.redrivenFrom.messageId} · Delivery #{row.redrivenFrom.deliveryId}</button>}
      {row.redrivenTo && <button className="table-link" onClick={() => open(row.redrivenTo!)}>
        Redrive copy #{row.redrivenTo.messageId} · Delivery #{row.redrivenTo.deliveryId}</button>}
      {delivery.removedAtMs != null && <p>Removed after redrive <When ms={delivery.removedAtMs} /></p>}
      {!latest && <p>{row.partial ? 'No attempts recorded since upgrade.' : 'No delivery attempts yet.'}</p>}
      <ol aria-label="Delivery events, newest first">
        {delivery.deadLetteredAtMs != null && <li data-outcome="dead_lettered">
          <strong>{deadLetterReason(delivery.reason)}</strong>
          <p>Dead-lettered <When ms={delivery.deadLetteredAtMs} /></p></li>}
        {delivery.completedAtMs != null && !latest && <li><strong>Completed</strong> <When ms={delivery.completedAtMs} /></li>}
        {row.attempts.map(a => <AttemptRow key={a.attempt} attempt={a} status={delivery.status} />)}
        <li><strong>Published</strong> <When ms={acceptedAtMs} /></li>
      </ol>
    </>}
  </section>
}
