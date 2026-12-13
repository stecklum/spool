import { useState } from 'react'
import type { RedriveResult } from './message-view-state'
import { Button, Modal, Notice } from '../../components'
import { request } from '../../api/client'
import type { Auth } from '../../api/contracts'

export function Redrive({ ids, auth, close, saved }: { ids: string[]; auth: Auth; close: () => void; saved: (results: RedriveResult[]) => void }) {
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  async function submit(removeSource: boolean) {
    setBusy(true); setError('')
    try {
      const { results } = await request<{ results: RedriveResult[] }>('/dead-letters/redrive', 'POST',
        { deliveryIds: ids, removeSource }, auth.csrf)
      saved(results)
    } catch (error) { setError((error as Error).message) } finally { setBusy(false) }
  }
  return <Modal title={ids.length === 1 ? `Redrive delivery #${ids[0]}` : `Redrive ${ids.length} dead letters?`}
    close={() => { if (!busy) close() }}>
    <p>Each selected dead letter is sent to its original queue or subscription. Choose whether to keep the originals in the delivery lists.</p>
    <p>Replaying an already redriven item uses its existing delivery.</p>
    <Notice message={error} />
    <div className="form-actions"><Button onClick={close} disabled={busy}>Cancel</Button>
      <Button disabled={busy} onClick={() => void submit(false)}>Redrive and keep</Button>
      <Button variant="danger" disabled={busy} onClick={() => void submit(true)}>Redrive and remove</Button>
    </div>
  </Modal>
}
