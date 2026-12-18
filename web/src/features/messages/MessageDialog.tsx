import { Attempts } from '../retry/presentation'
import { DeliveryHistory, useDeliveryHistory } from './DeliveryHistory'
import { Fragment, useMemo, useState } from 'react'
import { ArrowDownToLine, Copy } from 'lucide-react'
import type { MessageReference } from './message-view-state'
import { Button, Empty, Modal, Notice, Pager, Refresh } from '../../components'
import type { Message, Auth } from '../../api/contracts'
import { canAccess } from '../../auth/permissions'
import { useLoad } from '../../hooks/useLoad'
import { path } from '../../api/client'
import { timestamp } from '../../formatting'
import { deadLetterReason, duration, DeliveryState, FrozenWait, MessageTime } from './presentation'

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

export function MessageDialog({ item, auth, close, open }: { item: MessageReference; auth: Auth; close: () => void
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
          'Ordering key': message.orderingKey, Correlation: message.correlationId,
          Deduplication: message.deduplicationKey }).filter(([, value]) => value != null)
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
              {delivery.reason && <small>{deadLetterReason(delivery.reason)}</small>}</td><td><Attempts count={delivery.attempt} limit={delivery.maxAttempts} /></td>
            <td>{delivery.status === 'ordering_blocked' && <div>Waiting for an earlier delivery with the same key.</div>}
              {(delivery.status === 'scheduled' || delivery.status === 'delayed') && delivery.availableInMs != null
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
