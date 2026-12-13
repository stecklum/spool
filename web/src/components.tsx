import { useEffect, useId, useRef, type ReactNode } from 'react'
import { AlertCircle, ArrowLeft, ArrowRight, CheckCircle2, Radio, RefreshCw, X } from 'lucide-react'
import { base } from './api/client'
import { number } from './formatting'

export function Notice({ message, success = false }: { message?: string; success?: boolean }) {
  return message ? <div role={success ? 'status' : 'alert'} className={`notice ${success ? 'positive' : ''}`}>
    {success ? <CheckCircle2 size={16} aria-hidden /> : <AlertCircle size={16} aria-hidden />}{message}
  </div> : null
}
export function Empty({ text = 'There is nothing to show yet.' }: { text?: string }) {
  return <div className="empty"><Radio size={25} aria-hidden /><p>{text}</p></div>
}
export function Button({ children, onClick, variant = 'secondary', disabled = false, type = 'button' }: {
  children: ReactNode; onClick?: () => void; variant?: 'secondary' | 'primary' | 'danger' | 'ghost'; disabled?: boolean;
  type?: 'button' | 'submit'
}) {
  return <button type={type} onClick={onClick} disabled={disabled} className={`button ${variant}`}>{children}</button>
}
export function Refresh({ run, busy = false }: { run: () => void; busy?: boolean }) {
  return <Button onClick={run} disabled={busy}><RefreshCw size={15} aria-hidden /> Refresh</Button>
}
export function Next({ cursor, move }: { cursor?: string | null; move: (cursor: string) => void }) {
  return cursor && <Button onClick={() => move(cursor)}>Next page <ArrowRight size={14} aria-hidden /></Button>
}
export function Pager({ cursors, next, update, loading, count }: {
  cursors: string[]; next?: string | null; update: (cursors: string[]) => void; loading?: boolean; count?: number
}) {
  return <div className="pager">
    <span className="page-count">Page {cursors.length + 1}{count != null ? ` · ${count} shown` : ''}</span>
    <div className="row-actions">
      <Button disabled={!cursors.length || loading} onClick={() => update(cursors.slice(0, -1))}><ArrowLeft size={14} /> Previous</Button>
      <Button disabled={!next || loading} onClick={() => { if (next) update([...cursors, next]) }}>Next <ArrowRight size={14} /></Button>
    </div>
  </div>
}
export function ReauthenticateLink() {
  return <a className="button secondary" href={base + '/session/reauthenticate'} target="_blank" rel="noopener">
    Sign in again for security changes (opens in a new tab)
  </a>
}

export function Modal({ title, children, close, drawer = false, busy = false }: {
  title: string; children: ReactNode; close: () => void; drawer?: boolean; busy?: boolean
}) {
  const panel = useRef<HTMLDialogElement>(null)
  const titleId = useId()
  useEffect(() => {
    const dialog = panel.current
    dialog?.showModal()
    return () => { dialog?.close() }
  }, [])
  return <dialog ref={panel} className={drawer ? 'drawer' : undefined}
    onCancel={event => { event.preventDefault(); if (!busy) close() }} aria-labelledby={titleId} aria-busy={busy || undefined}>
    <div className="modal-head"><h2 id={titleId}>{title}</h2>
      <button className="icon-button" aria-label="Close" onClick={close} disabled={busy}><X size={20} /></button>
    </div>
    <div className="modal-body">{children}</div>
  </dialog>
}
export function Status({ value, label }: { value: string; label?: string }) {
  return <span className={`state ${value.replace(/[^a-z_]/g, '')}`}>
    <span aria-hidden />{label ?? value.replaceAll('_', ' ')}
  </span>
}
export function Metric({ label, value, unit, icon }: { label: string; value?: number | null; unit?: string; icon: ReactNode }) {
  return <div className="metric panel" role="group" aria-label={label}><div>{label}<span>{icon}</span></div>
    <strong>{value == null ? '—' : number.format(value)}{value != null && unit && <small>{unit}</small>}</strong></div>
}
export function Field({ label, children }: { label: string; children: ReactNode }) {
  return <label className="field"><span>{label}</span>{children}</label>
}
export function LiveStatus({ status }: { status: 'connecting' | 'live' | 'stale' }) {
  return <span role="status" className={`live-status ${status}`}><i aria-hidden />{status === 'live' ? 'Live' : status === 'stale' ? 'Reconnecting' : 'Connecting'}</span>
}
