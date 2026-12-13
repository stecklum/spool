import { useState, type FormEvent } from 'react'
import { ArrowRight, Copy, Eye, EyeOff } from 'lucide-react'
import { ApiError } from '../../api/errors'
import { request } from '../../api/client'
import type { Session } from '../../api/contracts'
import { Button, Field, Modal, Notice } from '../../components'

function Password({ value, change, creating, id, label = 'Admin password' }: {
  value: string; change: (value: string) => void; creating: boolean; id: string; label?: string
}) {
  const [visible, setVisible] = useState(false)
  return <div className="field">
    <label htmlFor={id}>{label}</label>
    <div className="password-field">
      <input id={id} type={visible ? 'text' : 'password'} required maxLength={creating ? 256 : undefined}
        autoComplete={creating ? 'new-password' : 'current-password'} value={value}
        onChange={event => change(event.target.value)} />
      <button type="button" className="icon-button" aria-label={visible ? 'Hide password' : 'Show password'}
        onClick={() => setVisible(!visible)}>{visible ? <EyeOff size={17} /> : <Eye size={17} />}</button>
    </div>
  </div>
}

export function LocalSignIn({ data, onSignIn }: {
  data: Extract<Session, { signedIn: false }>; onSignIn: (firstSetup: boolean) => void
}) {
  const [resetChoice, setResetChoice] = useState<boolean>()
  const [code, setCode] = useState('')
  const [password, setPassword] = useState('')
  const [confirm, setConfirm] = useState('')
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const resetting = !data.setupRequired && (resetChoice ?? Boolean(data.resetPending))
  const creating = Boolean(data.setupRequired || resetting)
  const command = resetting ? 'docker exec spool spoolctl admin reset-password' : 'docker exec spool spoolctl setup-code'

  function showReset(show: boolean) {
    setResetChoice(show); setCode(''); setPassword(''); setConfirm(''); setError('')
  }

  async function submit(event: FormEvent) {
    event.preventDefault()
    setError('')
    if (creating && password !== confirm) { setError('The passwords do not match.'); return }
    setBusy(true)
    try {
      await request(creating ? '/session/local/setup' : '/session/local/login', 'POST',
        creating ? { code: code.trim(), password } : { password })
      setCode(''); setPassword(''); setConfirm('')
      onSignIn(Boolean(data.setupRequired))
    } catch (failure) { setError((failure as Error).message) }
    finally { setBusy(false) }
  }

  return <>
    <h1>{data.setupRequired ? 'Set up SPOOL' : resetting ? 'Reset admin password' : 'Sign in'}</h1>
    <Notice message={error} />
    {creating ? <>
      {data.setupRequired && <p><code>default/jobs</code> is ready. Set your admin password to manage the broker and issue an application key.</p>}
      <p>Run this command on the Docker host. Replace <code>spool</code> if your container has a different name.</p>
      <Command text={command} label="Copy setup command" />
    </> : <p>Enter the password for the local <strong>admin</strong> account.</p>}
    <form className="stack" onSubmit={submit}>
      {creating && <Field label="One-time code">
        <input required value={code} onChange={event => setCode(event.target.value)} autoComplete="one-time-code"
          autoCapitalize="none" spellCheck={false} />
      </Field>}
      <input type="hidden" name="username" value="admin" autoComplete="username" />
      <Password value={password} change={setPassword} creating={creating} id="local-password" />
      {creating && <>
        <p className="sample-time">Use 15 to 128 characters.</p>
        <Field label="Confirm password"><input type="password" autoComplete="new-password" required
          value={confirm} onChange={event => setConfirm(event.target.value)} /></Field>
      </>}
      <Button type="submit" variant="primary" disabled={busy}>{busy ? 'Please wait…'
        : creating ? 'Save password' : 'Sign in'} <ArrowRight size={17} /></Button>
    </form>
    {!data.setupRequired && <Button variant="ghost" disabled={busy} onClick={() => showReset(!resetting)}>
      {resetting ? 'Back to sign-in' : 'Forgot password?'}
    </Button>}
  </>
}

function Command({ text, label }: { text: string; label: string }) {
  const [feedback, setFeedback] = useState('')
  async function copy() {
    try { await navigator.clipboard.writeText(text); setFeedback('Copied') }
    catch { setFeedback('Select the text to copy it.') }
  }
  return <div className="stack">
    <pre className="setup-command"><code>{text}</code></pre>
    <div className="setup-copy"><Button variant="ghost" onClick={() => void copy()}><Copy size={16} /> {label}</Button>
      <span className="sample-time" aria-live="polite">{feedback}</span></div>
  </div>
}

const examples = `# Set SPOOL_KEY to the application key before running.
base=http://127.0.0.1:3000/v1/namespaces/default
curl -fsS "$base/publish" \\
  -H "Authorization: Bearer $SPOOL_KEY" \\
  -H 'Content-Type: application/json' \\
  -d '{"target":{"kind":"queue","name":"jobs"},"subject":"jobs.test","contentType":"text/plain","payloadBase64":"aGVsbG8="}'

# Receive a delivery, then read deliveryId and lease.token from the response.
curl -fsS "$base/receive" \\
  -H "Authorization: Bearer $SPOOL_KEY" \\
  -H 'Content-Type: application/json' \\
  -d '{"target":{"kind":"queue","name":"jobs"},"limit":1}'

# Set DELIVERY_ID and LEASE_TOKEN to those values.
curl -fsS "$base/deliveries/$DELIVERY_ID/complete" \\
  -H "Authorization: Bearer $SPOOL_KEY" \\
  -H 'Content-Type: application/json' \\
  -d "{\\"leaseToken\\":\\"$LEASE_TOKEN\\"}"`

export function StarterQueue({ csrf, refresh, finish }: { csrf: string; refresh: () => void; finish: (destination?: 'access') => void }) {
  const [issued, setIssued] = useState<{ apiKey: string }>()
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  const [challengedSession, setChallengedSession] = useState<string>()
  const [checkKeys, setCheckKeys] = useState(false)
  async function issue() {
    if (busy) return
    setBusy(true); setError(''); setChallengedSession(undefined)
    try {
      setIssued(await request('/keys', 'POST', { namespace: 'default', application: 'starter' }, csrf))
    } catch (failure) {
      if (failure instanceof ApiError && failure.code === 'reauthentication_required') {
        setChallengedSession(csrf)
        return
      }
      const confirmedRejection = failure instanceof ApiError
        && failure.status >= 400 && failure.status < 500 && failure.status !== 408
      setCheckKeys(!confirmedRejection)
      setError(confirmedRejection ? failure.message
        : 'Could not confirm key issuance. Check the key list before issuing another key.')
    }
    finally { setBusy(false) }
  }

  return <>
    <h1>Connect to your first queue</h1>
    <p>Send and receive messages on <code>default/jobs</code> at <code>http://127.0.0.1:3000</code>.</p>
    <Notice message={error} />
    {challengedSession === csrf && <LocalConfirmation csrf={csrf} refresh={refresh} />}
    {issued ? <>
      <p>Save the key now. It is shown once and expires in 24 hours.</p>
      <Field label="Application API key"><textarea className="code-input" readOnly rows={2} value={issued.apiKey} /></Field>
      <details className="setup-examples"><summary>Publish, receive and acknowledge a message</summary>
        <Command text={examples} label="Copy examples" /></details>
    </> : <p>Create a key with permission to publish to and consume from this queue.</p>}
    <div className="setup-actions">
      {!issued && !checkKeys && <Button variant="primary" disabled={busy} onClick={() => void issue()}>
        {busy ? 'Issuing key…' : error ? 'Retry key issuance' : 'Create application key'}
      </Button>}
      {checkKeys && <Button variant="primary" onClick={() => finish('access')}>Open API keys</Button>}
      <Button variant={issued ? 'primary' : 'ghost'} disabled={busy} onClick={() => finish()}>
        {issued ? 'Open queue' : checkKeys ? 'Open console' : 'Skip for now'} <ArrowRight size={17} />
      </Button>
    </div>
  </>
}

export function LocalConfirmation({ csrf, refresh }: { csrf: string; refresh: () => void }) {
  const [confirming, setConfirming] = useState(false)
  return <>
    <Button onClick={() => setConfirming(true)}>Confirm admin password</Button>
    {confirming && <ConfirmLocalPassword csrf={csrf} close={() => setConfirming(false)} refresh={refresh} />}
  </>
}

function ConfirmLocalPassword({ csrf, close, refresh }: { csrf: string; close: () => void; refresh: () => void }) {
  const [password, setPassword] = useState('')
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  async function confirm(event: FormEvent) {
    event.preventDefault(); setBusy(true); setError('')
    try {
      await request('/session/local/reauthenticate', 'POST', { password }, csrf)
      refresh(); close()
    } catch (failure) { setError((failure as Error).message) }
    finally { setBusy(false) }
  }
  return <Modal title="Confirm admin password" close={close}><form className="stack" onSubmit={confirm}>
    <Notice message={error} />
    <Password id="confirm-admin-password" value={password} change={setPassword} creating={false} />
    <Button type="submit" variant="primary" disabled={busy}>Confirm password</Button>
  </form></Modal>
}
