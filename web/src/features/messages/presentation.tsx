import { Status } from '../../components'
import { number } from '../../formatting'

const messageTimeFormat = new Intl.DateTimeFormat(undefined, {
  year: 'numeric', month: 'short', day: 'numeric',
  hour: 'numeric', minute: '2-digit', second: '2-digit', timeZoneName: 'short',
})

export function duration(ms: number) {
  return ms < 60_000 ? `${number.format(ms / 1000)} s` : `${number.format(ms / 60_000)} min`
}

export function deadLetterReason(reason?: string | null) {
  switch (reason) {
    case 'consumer_rejected': return 'Consumer rejected'
    case 'ttl_expired': return 'TTL expired'
    case 'max_attempts': return 'Attempt limit reached'
    default: return reason?.replaceAll('_', ' ') || 'Unknown reason'
  }
}

export function FrozenWait({ ms }: { ms: number }) {
  return <>{duration(ms)} after resume</>
}

export function MessageTime({ value }: { value?: number | null }) {
  if (value == null) return <>—</>
  const time = new Date(value)
  return <time dateTime={time.toISOString()}>{messageTimeFormat.format(time)}</time>
}

export function DeliveryState({ state, status }: { state?: string | null; status: string }) {
  const label = status === 'delayed' ? 'Delayed retry' : status === 'ordering_blocked' ? 'Blocked by ordering key' : undefined
  return <><Status value={status} label={label} />
    {state && state !== status && <small>Stored as {state.replaceAll('_', ' ')}</small>}</>
}
