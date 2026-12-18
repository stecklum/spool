import { Attempts } from '../retry/presentation'
import { useReducer } from 'react'
import { RotateCcw, SlidersHorizontal } from 'lucide-react'
import {
  createMessageViewState,
  followsFirstPage,
  messageViewReducer,
  summarizeRedrive,
  type MessageReference,
  type RedriveResult,
} from './message-view-state'
import { Button, Empty, Field, Notice, Pager, Refresh } from '../../components'
import type { Item, Page, Scope, Auth } from '../../api/contracts'
import { canAccess } from '../../auth/permissions'
import { useLoad } from '../../hooks/useLoad'
import { useRefreshInterval } from '../../hooks/useRefreshInterval'
import { path } from '../../api/client'
import { timestamp } from '../../formatting'
import { MessageDialog } from './MessageDialog'
import { deadLetterReason, DeliveryState, FrozenWait, MessageTime } from './presentation'
import { Redrive } from './Redrive'

const deliveryStates: Record<string, string> = {
  ready: 'Ready now', paused: 'Ready after resume', scheduled: 'Scheduled', retry_delayed: 'Delayed retry', available: 'Stored as available', leased: 'Stored as leased',
  ordering_blocked: 'Blocked by ordering key',
  expired_lease: 'Expired lease', completed: 'Completed', dead_lettered: 'Dead lettered', ttl_due: 'TTL due',
  attempts_exhausted: 'Attempts exhausted',
}
const dateResult = (value: string) => value ? new Date(value).getTime() : undefined

export function useMessageView() {
  return useReducer(messageViewReducer, undefined, createMessageViewState)
}

export function Messages({ scope, auth, view, dead = false }: {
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
          <option value="">All states</option>{Object.entries(deliveryStates)
            .filter(([value]) => value !== 'ordering_blocked' || scope.kind === 'queue' || !scope.kind)
            .map(([value, label]) => <option value={value} key={value}>{label}</option>)}</select></Field>}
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
        {dead && <><td>{deadLetterReason(item.reason)}</td>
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
