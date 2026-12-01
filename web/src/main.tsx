import { useEffect, useState, type FormEvent } from 'react'
import { Activity, ArrowRight, Box, ChartNoAxesCombined, CircleAlert, Database, GitBranch, Layers3, ListTodo, LogOut, ScrollText, Settings2, ShieldCheck, Trash2 } from 'lucide-react'
import { createRoot } from 'react-dom/client'
import { ApiError, base, request, useLive, useLoad, type Role, type Session } from './api'
import { Button, Notice } from './components'
import { Dashboard, DeadLetters, Resources } from './views'
import { AccessView, AuditView, ConfigurationView, RetentionView, TelemetryView } from './admin-views'
import './styles.css'

const sections = [
  { title: 'Broker', links: [
    { id: 'overview', name: 'Overview', icon: ChartNoAxesCombined },
    { id: 'namespaces', name: 'Namespaces', icon: Box },
    { id: 'queues', name: 'Queues', icon: ListTodo },
    { id: 'topics', name: 'Topics', icon: GitBranch },
    { id: 'subscriptions', name: 'Subscriptions', icon: Layers3 },
    { id: 'dead-letters', name: 'Dead letters', icon: CircleAlert },
  ] },
  { title: 'Operations', links: [
    { id: 'diagnostics', name: 'Diagnostics', icon: Activity },
    { id: 'retention', name: 'Retention', icon: Trash2, role: 'operator' },
    { id: 'configuration', name: 'Configuration', icon: Settings2, role: 'admin' },
    { id: 'access', name: 'Access', icon: ShieldCheck, role: 'admin' },
    { id: 'audit', name: 'Audit log', icon: ScrollText, role: 'admin' },
  ] },
] as const
const ranks: Record<Role, number> = { viewer: 0, operator: 1, admin: 2 }

function Brand() {
  return <div className="brand"><div className="brand-mark"><Database size={22} strokeWidth={2} /></div>
    <div><strong>SPOOL</strong><span>Broker console</span></div></div>
}

function SignIn({ data, loadError, refresh }: { data?: Extract<Session, { signedIn: false }>; loadError?: string; refresh: () => void }) {
  const [token, setToken] = useState('')
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  async function signIn(event: FormEvent) {
    event.preventDefault(); setBusy(true); setError('')
    try { await request('/session/bootstrap', 'POST', { token }); setToken(''); refresh() }
    catch (failure) { setError((failure as Error).message) }
    finally { setBusy(false) }
  }
  return <main className="sign-in"><section className="panel sign-in-card">
    <Brand /><h1>Sign in</h1>
    <Notice message={loadError || error} />
    {!data && !loadError && <p>Connecting to the broker…</p>}
    {loadError && <Button onClick={refresh}>Try again</Button>}
    {data?.oidc && <a className="button primary" href={base + '/session/login'}>Sign in with your identity provider <ArrowRight size={17} /></a>}
    {data?.recovery && <form className="stack" onSubmit={signIn}>
      <p>Use your bootstrap token on this private recovery listener.</p>
      <label className="field"><span>Bootstrap token</span><input type="password" autoComplete="off" value={token} required onChange={event => setToken(event.target.value)} /></label>
      <Button type="submit" variant="primary" disabled={busy}>Sign in <ArrowRight size={17} /></Button>
    </form>}
    {data && !data.oidc && !data.recovery && <p>Sign-in is available on the configured private recovery listener.</p>}
    <p className="license-link"><a href="/admin/assets/third-party-notices.txt">Third-party notices</a></p>
  </section></main>
}

function Console({ session, refresh }: { session: Extract<Session, { signedIn: true }>; refresh: () => void }) {
  const [location, setLocation] = useState(() => window.location.hash.slice(1))
  const [error, setError] = useState('')
  useEffect(() => {
    const navigate = () => setLocation(window.location.hash.slice(1))
    window.addEventListener('hashchange', navigate)
    return () => window.removeEventListener('hashchange', navigate)
  }, [])
  useEffect(() => {
    const timer = window.setInterval(refresh, 60_000)
    return () => window.clearInterval(timer)
  }, [refresh])
  const visible = sections.map(section => ({
    ...section, links: section.links.filter(link => !('role' in link) || ranks[session.role] >= ranks[link.role]),
  }))
  const page = visible.flatMap(section => section.links).find(link => link.id === location)?.id ?? 'overview'
  const live = useLive({}, page === 'overview')
  useEffect(() => { if (live.status === 'stale') refresh() }, [live.status, refresh])
  const auth = { role: session.role, csrf: session.csrf }
  async function signOut() {
    try { await request('/session/logout', 'POST', undefined, session.csrf); refresh() }
    catch (failure) {
      if (failure instanceof ApiError && failure.status === 401) refresh()
      else setError((failure as Error).message)
    }
  }
  return <div className="layout">
    <a className="skip" href="#main-content" onClick={event => {
      event.preventDefault(); window.document.getElementById('main-content')?.focus()
    }}>Skip to content</a>
    <aside className="sidebar">
      <Brand />
      <nav aria-label="Console navigation">
        {visible.map(section => <div className="nav-section" key={section.title}><h2>{section.title}</h2>
          {section.links.map(({ id, name, icon: Icon }) => <a href={`#${id}`} key={id}
            className={id === page ? 'active' : ''} aria-current={id === page ? 'page' : undefined}>
            <Icon size={17} strokeWidth={1.75} aria-hidden />{name}
          </a>)}
        </div>)}
      </nav>
      <div className="sidebar-footer"><div><strong>{session.role}</strong><span title={session.actor}>{session.actor}</span></div>
        <button type="button" className="icon-button" aria-label="Sign out" onClick={() => void signOut()}><LogOut size={18} /></button></div>
    </aside>
    <div className="workspace">
      <header className="topbar"><span>SPOOL</span><span aria-hidden>/</span><strong>{visible.flatMap(section => section.links).find(link => link.id === page)?.name}</strong></header>
      <main id="main-content" className="content" tabIndex={-1}>
        <Notice message={error} />
        {page === 'overview' && <Dashboard live={live} />}
        {page === 'namespaces' && <Resources key={page} kind="namespace" auth={auth} />}
        {page === 'queues' && <Resources key={page} kind="queue" auth={auth} />}
        {page === 'topics' && <Resources key={page} kind="topic" auth={auth} />}
        {page === 'subscriptions' && <Resources key={page} kind="subscription" auth={auth} />}
        {page === 'dead-letters' && <DeadLetters auth={auth} />}
        {page === 'diagnostics' && <TelemetryView />}
        {page === 'retention' && <RetentionView auth={auth} />}
        {page === 'configuration' && <ConfigurationView auth={auth} />}
        {page === 'access' && <AccessView auth={auth} />}
        {page === 'audit' && <AuditView />}
      </main>
    </div>
  </div>
}

function App() {
  const identity = useLoad<Session>('/session')
  return identity.data?.signedIn ? <Console session={identity.data} refresh={identity.refresh} />
    : <SignIn data={identity.data} loadError={identity.error} refresh={identity.refresh} />
}
createRoot(document.getElementById('root')!).render(<App />)
