import { useEffect } from 'react'
import { number, useLoad, useRefreshInterval, type Delivery } from './api'
import { Notice, Refresh } from './components'

type Link = { messageId: string; deliveryId: string }
type Attempt = {
  attempt: number; startedAtMs: number | null; application: string | null; transport: string | null
  leaseExpiresAtMs: number; renewals: number; releases: number; lastReleaseMs: number | null
  finishedAtMs: number | null; outcome: 'leased' | 'released' | 'completed' | 'retry' | 'dead_lettered'
  failure: 'abandoned' | 'lease_expired' | 'ttl_expired' | null; retryDelayMs: number | null
}
type History = {
  acceptedAtMs: number
  deliveries: {
    state: string; attemptCount: number; partial: boolean; attempts: Attempt[]
    completedAtMs: number | null; deadLetteredAtMs: number | null; deadLetterReason: string | null
    redrivenFrom: Link | null; redrivenTo: Link | null; removedAtMs: number | null
  }[]
}
const outcomes = { leased: 'Lease granted', released: 'Released', retry: 'Retry scheduled',
  completed: 'Completed', dead_lettered: 'Dead-lettered' }
const failures = { abandoned: 'Consumer returned the delivery', lease_expired: 'Lease expired', ttl_expired: 'TTL expired' }
const dateTime = new Intl.DateTimeFormat(undefined, {
  year: 'numeric', month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit', second: '2-digit', fractionalSecondDigits: 3,
})
function When({ ms }: { ms: number }) {
  return <time dateTime={new Date(ms).toISOString()}>{dateTime.format(ms)}</time>
}

function AttemptRow({ attempt: a, terminal }: { attempt: Attempt; terminal: string | null }) {
  const end = a.finishedAtMs
  const label = a.outcome === 'leased' && a.leaseExpiresAtMs <= Date.now() ? 'Lease expired · awaiting recovery' : outcomes[a.outcome]
  return <li data-outcome={a.outcome}>
    <div><strong>{label}</strong> · Attempt {a.attempt}</div>
    <p>{a.application || 'Unknown application'} · {a.transport?.toUpperCase() ?? 'Unknown transport'}</p>
    <p>{a.startedAtMs != null ? <>Reserved <When ms={a.startedAtMs} /></> : 'Reservation time unavailable'}</p>
    {end != null && <p>Ended <When ms={end} />
      {a.startedAtMs != null && end >= a.startedAtMs && <> · {number.format(end - a.startedAtMs)} ms</>}</p>}
    <p>Lease deadline <When ms={a.leaseExpiresAtMs} /> · Renewals {a.renewals}</p>
    {a.lastReleaseMs != null && <p>AMQP releases {a.releases} · Last <When ms={a.lastReleaseMs} /></p>}
    {a.failure && <p>{failures[a.failure]}
      {a.retryDelayMs != null && <> · Retry delay {number.format(a.retryDelayMs / 1000)} s</>}
      {a.outcome === 'dead_lettered' && terminal === 'max_attempts' && ' · Attempt limit reached'}</p>}
  </li>
}

export function DeliveryHistory({ namespace, delivery, open, refreshDetails }: {
  namespace: string; delivery: Delivery; open: (link: Link) => void; refreshDetails: () => void
}) {
  const view = useLoad<History>(`/namespaces/${encodeURIComponent(namespace)}/deliveries/${delivery.id}/history`)
  const row = view.data?.deliveries[0]
  const active = row?.state === 'available' || row?.state === 'leased'
  useRefreshInterval(view.refresh, 5000, active && !view.error && !view.refreshing)
  useEffect(() => {
    if (row && (row.state !== delivery.state || row.attemptCount !== delivery.attempt ||
        (row.state === 'leased' && row.attempts[0]?.leaseExpiresAtMs !== delivery.leaseExpiresAtMs))) refreshDetails()
  }, [row, delivery.state, delivery.attempt, delivery.leaseExpiresAtMs, refreshDetails])
  const latest = row?.attempts[0]
  return <section className="attempt-history" aria-label={`History of delivery #${delivery.id}`}>
    <div className="payload-head">
      <h4>Delivery #{delivery.id} · {delivery.target}{delivery.subscription && '/' + delivery.subscription}</h4>
      <Refresh run={view.refresh} busy={view.refreshing || view.loading} />
    </div>
    {view.loading && <p role="status">Loading delivery history…</p>}
    <Notice message={view.error} />
    {!view.error && row && view.data && <>
      {active && <p>Updates every 5 seconds</p>}
      {row.partial && <p>Partial history. Activity before the broker upgrade may be missing.</p>}
      {row.redrivenFrom && <button className="table-link" onClick={() => open(row.redrivenFrom!)}>
        Original message #{row.redrivenFrom.messageId} · Delivery #{row.redrivenFrom.deliveryId}</button>}
      {row.redrivenTo && <button className="table-link" onClick={() => open(row.redrivenTo!)}>
        Redrive copy #{row.redrivenTo.messageId} · Delivery #{row.redrivenTo.deliveryId}</button>}
      {row.removedAtMs != null && <p>Removed after redrive <When ms={row.removedAtMs} /></p>}
      {!latest && <p>{row.partial ? 'No attempts recorded since upgrade.' : 'No delivery attempts yet.'}</p>}
      <ol aria-label="Delivery events, newest first">
        {row.deadLetteredAtMs != null && <li data-outcome="dead_lettered">
          <strong>{row.deadLetterReason === 'ttl_expired' ? 'TTL expired' : 'Attempt limit reached'}</strong>
          <p>Dead-lettered <When ms={row.deadLetteredAtMs} /></p></li>}
        {row.completedAtMs != null && !latest && <li><strong>Completed</strong> <When ms={row.completedAtMs} /></li>}
        {row.attempts.map(a => <AttemptRow key={a.attempt} attempt={a} terminal={row.deadLetterReason} />)}
        <li><strong>Published</strong> <When ms={view.data.acceptedAtMs} /></li>
      </ol>
    </>}
  </section>
}
