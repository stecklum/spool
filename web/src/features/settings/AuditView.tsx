import { useState } from 'react'
import { Button, Empty, Field, Notice, Pager, Refresh } from '../../components'
import type { Page } from '../../api/contracts'
import { useLoad } from '../../hooks/useLoad'
import { path } from '../../api/client'
import { timestamp } from '../../formatting'

type AuditRow = { id: string; timeMs: number; actor: string; action: string; target: string }
const emptyAuditFilters = { actor: '', action: '', target: '' }
export function AuditView() {
  const [cursors, setCursors] = useState<string[]>([])
  const [filters, setFilters] = useState(emptyAuditFilters)
  const [applied, setApplied] = useState(emptyAuditFilters)
  const history = useLoad<Page<AuditRow>>(path('/audit', { ...applied, before: cursors.at(-1) }))
  const filtered = Object.values(applied).some(Boolean)
  return <>
    <div className="page-heading"><div><h1>Audit log</h1><p>Review administrative changes, retention actions and payload access.</p></div>
      <Refresh run={history.refresh} busy={history.loading || history.refreshing} /></div>
    <Notice message={history.error} />
    <section className="panel data-panel">
      <form className="table-toolbar audit-filters" onSubmit={event => {
        event.preventDefault()
        setCursors([])
        setApplied({ actor: filters.actor.trim(), action: filters.action.trim(), target: filters.target.trim() })
      }}>
        <Field label="Actor"><input value={filters.actor} onChange={event => setFilters({ ...filters, actor: event.target.value })} maxLength={128} /></Field>
        <Field label="Action"><input value={filters.action} onChange={event => setFilters({ ...filters, action: event.target.value })} maxLength={128} /></Field>
        <Field label="Target"><input value={filters.target} onChange={event => setFilters({ ...filters, target: event.target.value })} maxLength={128} /></Field>
        <Button type="submit">Apply filters</Button>
        {(filtered || Object.values(filters).some(Boolean)) && <Button variant="ghost" onClick={() => {
          setCursors([]); setFilters(emptyAuditFilters); setApplied(emptyAuditFilters)
        }}>Clear filters</Button>}
      </form>
      {filtered && <ul className="filter-summary" aria-label="Applied audit filters">
        {Object.entries(applied).filter(([, value]) => value).map(([field, value]) => <li key={field}>{field} <strong>{value}</strong></li>)}
      </ul>}
      {history.data?.items.length ? <div className="table-wrap"><table><thead><tr><th>Time</th><th>Actor</th><th>Action</th><th>Target</th></tr></thead>
        <tbody>{history.data.items.map(item => <tr key={item.id}><td>{timestamp(item.timeMs)}</td>
          <td>{item.actor}</td><td className="mono">{item.action}</td><td className="mono">{item.target}</td></tr>)}</tbody></table></div>
        : !history.error && <Empty text={history.loading ? 'Loading the audit log…'
          : filtered ? 'No audit events match the applied filters.' : 'No audit events to display.'} />}
      {(history.data || cursors.length > 0) && <Pager cursors={cursors} next={history.data?.nextBefore}
        update={setCursors} loading={history.loading || history.refreshing} count={history.data?.items.length} />}
    </section>
  </>
}
