import { useState, type FormEvent } from 'react'
import { Button, Field, Modal, Notice } from '../../components'
import type { Resource, Auth } from '../../api/contracts'
import { canAccess, namespacesWithRole } from '../../auth/permissions'
import { request } from '../../api/client'

export function ResourceEditor({ resource, mode, auth, close, saved }: { resource: Resource; mode: 'create' | 'update' | 'delete'; auth: Auth; close: () => void; saved: () => void }) {
  const [form, setForm] = useState({
    kind: resource.kind, namespace: resource.namespace, name: resource.name, topic: resource.topic,
  })
  const [filters, setFilters] = useState(resource.filters.join('\n'))
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  const submit = async (event: FormEvent) => {
    event.preventDefault()
    if (busy) return
    setBusy(true); setError('')
    try {
      await request('/resources', mode === 'create' ? 'POST' : mode === 'update' ? 'PUT' : 'DELETE', {
        ...form, namespace: form.kind === 'namespace' ? form.name : form.namespace,
        filters: form.kind === 'subscription' ? filters.split('\n').map(line => line.trim()).filter(Boolean) : [],
      }, auth.csrf)
      saved()
    } catch (error) { setError((error as Error).message) } finally { setBusy(false) }
  }
  return <Modal title={mode === 'delete' ? `Delete ${resource.kind}` : mode === 'update' ? 'Edit subject filters' : `New ${resource.kind}`} close={close} busy={busy}>
    <form className="stack" onSubmit={submit}>
      <fieldset className="stack dialog-fields" disabled={busy}>
        {mode === 'delete' ? <p>Delete <strong>{resource.name}</strong>? The resource must be empty and unreferenced.</p> :
          <>
            {resource.kind !== 'namespace' && <Field label="Namespace">
              {mode === 'create' && !canAccess(auth, 'admin') ?
                <select required value={form.namespace} onChange={event => setForm({ ...form, namespace: event.target.value })}>
                  <option value="">Choose a namespace</option>
                  {namespacesWithRole(auth, 'admin').map(namespace => <option key={namespace}>{namespace}</option>)}
                </select> :
                <input required disabled={mode !== 'create'} value={form.namespace}
                  onChange={event => setForm({ ...form, namespace: event.target.value })} />}
            </Field>}
            {resource.kind === 'subscription' && <Field label="Topic"><input required disabled={mode !== 'create'}
              value={form.topic ?? ''} onChange={event => setForm({ ...form, topic: event.target.value })} /></Field>}
            <Field label="Name"><input required disabled={mode !== 'create'} value={form.name}
              onChange={event => setForm({ ...form, name: event.target.value })} /></Field>
            {resource.kind === 'subscription' && <Field label="Subject filters, one per line"><textarea required rows={4} value={filters}
              onChange={event => setFilters(event.target.value)} /></Field>}
          </>}
      </fieldset>
      <Notice message={error} />
      <div className="form-actions"><Button onClick={close} disabled={busy}>Cancel</Button>
        <Button type="submit" disabled={busy} variant={mode === 'delete' ? 'danger' : 'primary'}>
          {mode === 'delete' ? busy ? 'Deleting…' : 'Delete resource' : busy ? 'Saving…' : 'Save resource'}</Button></div>
    </form>
  </Modal>
}
