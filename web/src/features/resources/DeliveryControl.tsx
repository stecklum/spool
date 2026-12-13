import { useState, type FormEvent } from 'react'
import { Pause, Play } from 'lucide-react'
import { Button, Modal, Notice, Status } from '../../components'
import type { DeliveryState as ResourceDeliveryState, Kind, Resource, Auth } from '../../api/contracts'
import { canAccess } from '../../auth/permissions'
import { useLoad } from '../../hooks/useLoad'
import { useRefreshInterval } from '../../hooks/useRefreshInterval'
import { path, request } from '../../api/client'
import { timestamp } from '../../formatting'
import type { Live } from '../../hooks/useLive'

export function isDeliveryTarget(kind: Kind) {
  return kind === 'queue' || kind === 'subscription'
}

export function TargetDeliveryBadge({ paused }: { paused: boolean }) {
  return <Status value={paused ? 'paused' : 'active'} label={paused ? 'Paused' : 'Active'} />
}

export function DeliveryControl({ resource, auth, live }: { resource: Resource; auth: Auth; live: Live }) {
  const route = path('/resources/delivery-state', {
    kind: resource.kind, namespace: resource.namespace, name: resource.name, topic: resource.topic,
  })
  const liveState = live.status === 'live' && live.sample?.deliveryState ? live.sample.deliveryState : undefined
  const fallback = useLoad<ResourceDeliveryState>(liveState ? null : route)
  useRefreshInterval(fallback.refresh, 10_000, !liveState)
  const [confirmed, setConfirmed] = useState<{ state: ResourceDeliveryState; sampleTime?: number | null }>()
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
