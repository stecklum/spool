import { useEffect, useRef, useState, type FormEvent } from 'react'
import { Activity, ArrowRight, Box, ChartNoAxesCombined, CircleAlert, Database, Eye, EyeOff, GitBranch, Layers3, ListTodo, LogOut, Menu, ScrollText, Settings2, ShieldCheck, Trash2, X } from 'lucide-react'
import { createRoot } from 'react-dom/client'
import { ApiError } from './api/errors'
import { base, request } from './api/client'
import { useLive } from './hooks/useLive'
import { useLoad } from './hooks/useLoad'
import type { Session } from './api/contracts'
import { hasRole } from './auth/permissions'
import { Button, Notice, ReauthenticateLink } from './components'
import { LocalConfirmation, LocalSignIn, StarterQueue } from './features/setup/LocalSetup'
import { Dashboard } from './features/overview/Dashboard'
import { DeadLetters } from './features/messages/DeadLetters'
import { Resources } from './features/resources/Resources'
import { AccessView } from './features/settings/AccessView'
import { AuditView } from './features/settings/AuditView'
import { ConfigurationView } from './features/settings/ConfigurationView'
import { RetentionView } from './features/settings/RetentionView'
import { TelemetryView } from './features/telemetry/TelemetryView'
import { ThemePicker, ThemeProvider } from './theme'
import './styles.css'

const sections = [
  { title: 'Broker', links: [
    { id: 'overview', name: 'Overview', icon: ChartNoAxesCombined, brokerRole: 'viewer' },
    { id: 'namespaces', name: 'Namespaces', icon: Box },
    { id: 'queues', name: 'Queues', icon: ListTodo },
    { id: 'topics', name: 'Topics', icon: GitBranch },
    { id: 'subscriptions', name: 'Subscriptions', icon: Layers3 },
    { id: 'dead-letters', name: 'Dead letters', icon: CircleAlert },
  ] },
  { title: 'Operations', links: [
    { id: 'diagnostics', name: 'Diagnostics', icon: Activity, brokerRole: 'viewer' },
    { id: 'retention', name: 'Retention', icon: Trash2, role: 'operator' },
    { id: 'configuration', name: 'Configuration', icon: Settings2, brokerRole: 'admin' },
    { id: 'access', name: 'Access', icon: ShieldCheck, role: 'admin' },
    { id: 'audit', name: 'Audit log', icon: ScrollText, brokerRole: 'admin' },
  ] },
] as const

function Brand() {
  return <div className="brand"><div className="brand-mark"><Database size={22} strokeWidth={2} /></div>
    <div><strong>SPOOL</strong><span>Broker console</span></div></div>
}

function SignInHeader() {
  return <header className="sign-in-header"><Brand /><ThemePicker /></header>
}

function SignIn({ data, loadError, refresh }: { data?: Extract<Session, { signedIn: false }>; loadError?: string; refresh: () => void }) {
  const [token, setToken] = useState('')
  const [showToken, setShowToken] = useState(false)
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  async function signIn(event: FormEvent) {
    event.preventDefault(); setBusy(true); setError('')
    try { await request('/session/bootstrap', 'POST', { token: token.trim() }); setToken(''); refresh() }
    catch (failure) { setError(failure instanceof ApiError && failure.status === 401
      ? 'The bootstrap token was rejected. Check the token configured for this broker.' : (failure as Error).message) }
    finally { setBusy(false) }
  }
  return <main className="sign-in"><section className="panel sign-in-card">
    <SignInHeader /><h1>Sign in</h1>
    <Notice message={loadError || error} />
    {!data && !loadError && <p>Connecting to the broker…</p>}
    {loadError && <Button onClick={refresh}>Try again</Button>}
    {data?.oidc && <a className="button primary" href={base + '/session/login'}>Sign in with your identity provider <ArrowRight size={17} /></a>}
    {data?.recovery && <form className="stack" onSubmit={signIn}>
      <p>Enter the bootstrap token for this private recovery listener.</p>
      <div className="field"><label htmlFor="bootstrap-token">Bootstrap token</label>
        <div className="password-field">
          <input id="bootstrap-token" type={showToken ? 'text' : 'password'} autoComplete="off"
            autoCapitalize="none" spellCheck={false} value={token} required onChange={event => setToken(event.target.value)} />
          <button type="button" className="icon-button" aria-label={showToken ? 'Hide token' : 'Show token'} onClick={() => setShowToken(!showToken)}>
            {showToken ? <EyeOff size={17} /> : <Eye size={17} />}
          </button>
        </div>
      </div>
      <Button type="submit" variant="primary" disabled={busy || !token.trim()}>{busy ? 'Signing in…' : 'Sign in'} <ArrowRight size={17} /></Button>
    </form>}
    {data && !data.oidc && !data.recovery && <p>Sign-in is available on the configured private recovery listener.</p>}
    <p className="license-link"><a href="/admin/assets/third-party-notices.txt">Third-party notices</a></p>
  </section></main>
}

const sessionChannel = 'spool-console-session'

function Overview({ refresh }: { refresh: () => void }) {
  const live = useLive()
  useEffect(() => { if (live.status === 'stale') refresh() }, [live.status, refresh])
  return <Dashboard live={live} />
}

function SignInResult({ success, assurance }: { success: boolean; assurance?: boolean }) {
  useEffect(() => {
    if (!success || typeof BroadcastChannel === 'undefined') return
    const channel = new BroadcastChannel(sessionChannel)
    channel.postMessage('renewed')
    channel.close()
  }, [success])
  return <main className="sign-in"><section className="panel sign-in-card">
    <SignInHeader />
    <h1>{success ? 'Security confirmation complete' : 'Sign-in could not be completed'}</h1>
    <p>{success ? 'Return to your original console tab to continue. You can close this tab.'
      : assurance ? 'Your identity provider did not confirm a recent sign-in with the required authentication method. Ask your operator to check the MFA policy and ID token claims (auth_time, acr and amr). Return to your original tab to keep your draft.'
      : 'Return to the console and try again. If you opened this tab to confirm a change, return to your original tab.'}</p>
    <a className="button secondary" href="/admin/">Open console</a>
  </section></main>
}

function Console({ session, refresh, sessionError }: {
  session: Extract<Session, { signedIn: true }>; refresh: () => void; sessionError?: string
}) {
  const [location, setLocation] = useState(() => window.location.hash.slice(1))
  const [error, setError] = useState('')
  const [menuOpen, setMenuOpen] = useState(false)
  const [signingOut, setSigningOut] = useState(false)
  const main = useRef<HTMLElement>(null)
  const menuToggle = useRef<HTMLButtonElement>(null)
  useEffect(() => {
    const navigate = () => {
      setLocation(window.location.hash.slice(1))
      setMenuOpen(false)
      main.current?.focus({ preventScroll: true })
      window.scrollTo(0, 0)
    }
    window.addEventListener('hashchange', navigate)
    return () => window.removeEventListener('hashchange', navigate)
  }, [])
  useEffect(() => {
    const timer = window.setInterval(refresh, 60_000)
    window.addEventListener('focus', refresh)
    const channel = typeof BroadcastChannel !== 'undefined' ? new BroadcastChannel(sessionChannel) : undefined
    if (channel) {
      channel.onmessage = event => { if (event.data === 'renewed') refresh() }
    }
    return () => {
      window.clearInterval(timer)
      window.removeEventListener('focus', refresh)
      channel?.close()
    }
  }, [refresh])
  const visible = sections.map(section => ({
    ...section,
    links: section.links.filter(link => {
      if ('brokerRole' in link) {
        return hasRole(session.brokerRole, link.brokerRole)
      }
      return !('role' in link) || hasRole(session.role, link.role)
    }),
  }))
  const [route, search] = location.split('?', 2)
  const params = new URLSearchParams(search)
  const active = visible.flatMap(section => section.links).find(link => link.id === route) ?? visible[0].links[0]
  const page = active.id
  const confirmationAction = session.local
    ? <LocalConfirmation csrf={session.csrf} refresh={refresh} />
    : <ReauthenticateLink />
  const auth = session
  async function signOut() {
    setSigningOut(true)
    try { await request('/session/logout', 'POST', undefined, session.csrf); refresh() }
    catch (failure) {
      if (failure instanceof ApiError && failure.status === 401) refresh()
      else setError((failure as Error).message)
    } finally { setSigningOut(false) }
  }
  return <div className="layout">
    <a className="skip" href="#main-content" onClick={event => {
      event.preventDefault(); window.document.getElementById('main-content')?.focus()
    }}>Skip to content</a>
    <aside className={`sidebar${menuOpen ? ' menu-open' : ''}`} onKeyDown={event => {
      if (event.key === 'Escape' && menuOpen) {
        setMenuOpen(false)
        menuToggle.current?.focus()
      }
    }}>
      <Brand />
      <button ref={menuToggle} type="button" className="icon-button menu-toggle"
        aria-label={menuOpen ? 'Close navigation' : 'Open navigation'} aria-expanded={menuOpen}
        aria-controls="console-nav" onClick={() => setMenuOpen(!menuOpen)}>{menuOpen ? <X size={21} /> : <Menu size={21} />}</button>
        <nav id="console-nav" aria-label="Console navigation">
        {visible.filter(section => section.links.length > 0).map(section => <div className="nav-section" key={section.title}><h2>{section.title}</h2>
          {section.links.map(({ id, name, icon: Icon }) => <a href={`#${id}`} key={id} onClick={() => {
            if (menuOpen && window.location.hash === `#${id}`) menuToggle.current?.focus()
            setMenuOpen(false)
          }}
            className={id === page ? 'active' : ''} aria-current={id === page ? 'page' : undefined}>
            <Icon size={17} strokeWidth={1.75} aria-hidden />{name}
          </a>)}
        </div>)}
      </nav>
      <div className="sidebar-footer"><div><strong>{session.role}</strong><span title={session.actor}>{session.actor}</span></div>
        <button type="button" className="icon-button" disabled={signingOut} aria-label="Sign out" onClick={() => void signOut()}><LogOut size={18} /></button></div>
    </aside>
    <div className="workspace">
      <header className="topbar"><active.icon size={16} aria-hidden /><strong>{active.name}</strong><ThemePicker /></header>
      <main ref={main} id="main-content" className="content" tabIndex={-1}>
        <Notice message={error || (sessionError && 'Could not verify the session. The console will retry.')} />
        {page === 'overview' && <Overview refresh={refresh} />}
        {page === 'namespaces' && <Resources key={page} kind="namespace" auth={auth} params={params} />}
        {page === 'queues' && <Resources key={page} kind="queue" auth={auth} params={params} />}
        {page === 'topics' && <Resources key={page} kind="topic" auth={auth} params={params} />}
        {page === 'subscriptions' && <Resources key={page} kind="subscription" auth={auth} params={params} />}
        {page === 'dead-letters' && <DeadLetters key={params.toString()} auth={auth} params={params} />}
        {page === 'diagnostics' && <TelemetryView key={params.toString()} params={params} />}
        {page === 'retention' && <RetentionView auth={auth} />}
        {page === 'configuration' && <ConfigurationView auth={auth} managedPolicy={session.managedPolicy} confirmationAction={confirmationAction} />}
        {page === 'access' && <AccessView auth={auth} confirmationAction={confirmationAction} managedPolicy={session.managedPolicy} canIssueKeys={session.canIssueKeys}
          keyTtlSeconds={session.keyTtlSeconds} local={session.local} />}
        {page === 'audit' && <AuditView />}
      </main>
    </div>
  </div>
}

function App() {
  const identity = useLoad<Session>('/session')
  const [starter, setStarter] = useState(false)
  const session = identity.data
  const authResult = new URLSearchParams(window.location.search).get('auth')
  if (authResult === 'failed' || authResult === 'assurance') return <SignInResult success={false} assurance={authResult === 'assurance'} />
  if (authResult === 'renewed' && !identity.loading) return <SignInResult success={session?.signedIn === true} />
  if (session?.signedIn && session.local && starter) {
    return <main className="sign-in"><section className="panel sign-in-card setup-card">
      <SignInHeader /><StarterQueue refresh={identity.refresh} csrf={session.csrf} finish={destination => {
        window.location.hash = destination === 'access' ? 'access' : 'queues?namespace=default'
        setStarter(false)
      }} />
    </section></main>
  }
  if (session?.signedIn) return <Console session={session} refresh={identity.refresh} sessionError={identity.error} />
  if (session?.local) {
    return <main className="sign-in"><section className="panel sign-in-card setup-card">
      <SignInHeader /><Notice message={identity.error} />
      <LocalSignIn data={session} onSignIn={firstSetup => { setStarter(firstSetup); identity.refresh() }} />
      <p className="license-link"><a href="/admin/assets/third-party-notices.txt">Third-party notices</a></p>
    </section></main>
  }
  return <SignIn data={session} loadError={identity.error} refresh={identity.refresh} />
}
createRoot(document.getElementById('root')!).render(<ThemeProvider><App /></ThemeProvider>)
