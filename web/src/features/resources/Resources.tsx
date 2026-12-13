import { useState } from 'react'
import { ArrowUpRight, Box, GitBranch, Layers3, ListTodo, Plus, Search, Trash2 } from 'lucide-react'
import { Button, Empty, Field, Notice, Pager, Refresh } from '../../components'
import type { Kind, Page, Resource, Auth } from '../../api/contracts'
import { canAccess, namespacesWithRole } from '../../auth/permissions'
import { useLoad } from '../../hooks/useLoad'
import { useRefreshInterval } from '../../hooks/useRefreshInterval'
import { path } from '../../api/client'
import { timestamp, number } from '../../formatting'
import { groups, resourceLink } from './links'
import { ResourceEditor } from './ResourceEditor'
import { isDeliveryTarget, TargetDeliveryBadge } from './DeliveryControl'
import { ResourceDetail } from './ResourceDetail'

function initial(kind: Kind, namespace: string): Resource {
  return { kind, namespace, name: '', topic: kind === 'subscription' ? '' : undefined, filters: kind === 'subscription' ? ['*'] : [] }
}
const resourceIcons = { namespace: Box, queue: ListTodo, topic: GitBranch, subscription: Layers3 }

export function Resources({ kind, auth, params }: { kind: Kind; auth: Auth; params: URLSearchParams }) {
  const namespace = kind === 'namespace' ? '' : params.get('namespace') ?? ''
  const name = params.get('name')
  const topic = params.get('topic') ?? undefined
  if (kind !== 'namespace' && name && namespace && (kind !== 'subscription' || topic)) {
    const resource = { kind, namespace, name, topic, filters: [] }
    return <ResourceDetail key={params.toString()} resource={resource} auth={auth} listNamespace={params.get('filter') ?? ''} />
  }
  return <ResourceCatalog key={namespace} kind={kind} auth={auth} namespace={namespace} />
}

function ResourceCatalog({ kind, auth, namespace }: { kind: Kind; auth: Auth; namespace: string }) {
  const [namespaceInput, setNamespaceInput] = useState(namespace)
  const [cursors, setCursors] = useState<string[]>([])
  const [editor, setEditor] = useState<{ resource: Resource; mode: 'create' | 'update' | 'delete' }>()
  const [message, setMessage] = useState('')
  const list = useLoad<Page<Resource>>(path('/resources', { kind, namespace, after: cursors.at(-1), counts: 'true' }))
  useRefreshInterval(list.refresh, 15_000, !editor)
  const namespaces = useLoad<Page<Resource>>(kind === 'namespace' ? null : '/resources?kind=namespace')
  const [title, description] = groups[kind]
  const ResourceIcon = resourceIcons[kind]
  const adminNamespaces = namespacesWithRole(auth, 'admin')
  const canCreate = kind === 'namespace' ? canAccess(auth, 'admin')
    : namespace ? canAccess(auth, 'admin', namespace) : canAccess(auth, 'admin') || adminNamespaces.length > 0
  return <>
    <div className="page-heading"><div><h1>{title}</h1><p>{description}</p></div><div className="heading-actions">
      <Refresh run={list.refresh} busy={list.loading || list.refreshing} />
      {canCreate && <Button variant="primary" onClick={() => setEditor({ resource: initial(kind, namespace || (adminNamespaces.length === 1 ? adminNamespaces[0] : '')), mode: 'create' })}>
        <Plus size={17} /> New {kind}
      </Button>}
    </div></div>
    <Notice message={message} success />
    <Notice message={list.error} />
    <section className="panel data-panel" aria-label={title} aria-busy={list.loading}>
      {kind !== 'namespace' && <form className="table-toolbar resource-filter" onSubmit={event => {
        event.preventDefault()
        window.location.hash = resourceLink(kind, namespaceInput.trim())
      }}>
        <Field label="Namespace"><input list="resource-namespaces" placeholder="All namespaces" value={namespaceInput}
          onChange={event => setNamespaceInput(event.target.value)} /></Field>
        <datalist id="resource-namespaces">{namespaces.data?.items.map(item => <option key={item.name} value={item.name} />)}</datalist>
        <Button type="submit"><Search size={15} aria-hidden /> Filter</Button>
        {namespace && <a className="button ghost" href={resourceLink(kind, '')}>Clear namespace</a>}
      </form>}
      {list.loading ? <Empty text="Loading resources…" /> : list.data?.items.length ? <div className="table-wrap">
        <table><thead><tr><th>Name</th>{kind !== 'namespace' && <th>Namespace</th>}
          {kind === 'subscription' && <><th>Topic</th><th>Filters</th></>}
          {isDeliveryTarget(kind) && <th>Delivery</th>}
          <th>Pending</th><th>Dead letters</th><th>Actions</th></tr></thead>
          <tbody>{list.data.items.map(resource => {
            const url = resource.kind === 'namespace' ? resourceLink('queue', resource.name)
              : resourceLink(kind, resource.namespace, resource.name, resource.topic, namespace)
            const canManage = canAccess(auth, 'admin', kind === 'namespace' ? undefined : resource.namespace)
            return <tr key={`${resource.namespace}/${resource.topic}/${resource.name}`}>
              <td><a className="table-link" href={url}><ResourceIcon size={16} aria-hidden />{resource.name}</a></td>
              {kind !== 'namespace' && <td className="mono">{resource.namespace}</td>}
              {kind === 'subscription' && <><td>{resource.topic}</td><td>{resource.filters.join(', ')}</td></>}
              {isDeliveryTarget(kind) && <td>{resource.deliveryState
                ? <TargetDeliveryBadge paused={resource.deliveryState.paused} /> : '—'}</td>}
              <td>{resource.counts ? number.format(resource.counts.pending) : '—'}</td>
              <td>{resource.counts ? number.format(resource.counts.deadLettered) : '—'}</td>
              <td><div className="row-actions">
                <a className="button ghost" href={url}>{kind === 'namespace' ? 'Browse queues' : 'Inspect'} <ArrowUpRight size={14} aria-hidden /></a>
                {canManage && kind === 'subscription' && <Button variant="ghost" onClick={() => setEditor({ resource, mode: 'update' })}>Edit filters</Button>}
                {canManage && <Button variant="ghost" onClick={() => setEditor({ resource, mode: 'delete' })}><Trash2 size={15} aria-hidden /> Delete</Button>}
              </div></td>
            </tr>
          })}</tbody></table>
      </div> : !list.error && <Empty text={namespace ? `No ${title.toLowerCase()} in ${namespace}.` : `No ${title.toLowerCase()} yet.`} />}
      {!!list.data?.items.length && <p className="sample-time">{list.data.sampledAtMs != null
        ? `${list.error ? 'Last available snapshot' : 'Delivery totals sampled'} ${timestamp(list.data.sampledAtMs)}`
        : 'Delivery totals unavailable for this page.'}</p>}
      {(list.data || cursors.length > 0) && <Pager cursors={cursors} next={list.data?.nextAfter} update={setCursors}
        loading={list.loading || list.refreshing} count={list.data?.items.length} />}
    </section>
    {editor && <ResourceEditor {...editor} auth={auth} close={() => setEditor(undefined)}
      saved={() => {
        setMessage(`Resource ${editor.mode === 'delete' ? 'deleted' : 'saved'}.`)
        list.refresh()
        setEditor(current => current === editor ? undefined : current)
      }} />}
  </>
}
