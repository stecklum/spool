import { useState } from 'react'
import { Button, Field } from '../../components'
import type { Scope, Auth } from '../../api/contracts'
import { path } from '../../api/client'
import { useMessageView, Messages } from './Messages'

export function DeadLetters({ auth, params }: { auth: Auth; params: URLSearchParams }) {
  const namespace = params.get('namespace') ?? ''
  const kind = params.get('kind') ?? undefined
  const name = params.get('name') ?? undefined
  const subscription = params.get('subscription') ?? undefined
  const target = kind === 'subscription' && subscription ? `${name}/${subscription}` : name
  const [namespaceInput, setNamespaceInput] = useState(namespace)
  return <>
    <div className="page-heading"><div><h1>Dead letters</h1><p>Inspect terminal failures and redrive deliveries.</p></div>
      <form className="heading-actions" onSubmit={event => {
        event.preventDefault()
        window.location.hash = path('#dead-letters', { namespace: namespaceInput.trim() })
      }}>
        <Field label="Namespace"><input value={namespaceInput} placeholder="All namespaces" onChange={event => setNamespaceInput(event.target.value)} /></Field>
        <Button type="submit">Filter</Button>
      </form>
    </div>
    {target && <div className="scope-banner"><span>Target <strong>{namespace} / {target}</strong></span>
      <a className="button ghost" href={path('#dead-letters', { namespace })}>All dead letters in {namespace}</a>
    </div>}
    <DeadLetterMessages key={params.toString()} scope={{ namespace: namespace || undefined, kind, name, subscription }} auth={auth} />
  </>
}

function DeadLetterMessages({ scope, auth }: { scope: Scope; auth: Auth }) {
  const view = useMessageView()
  return <Messages scope={scope} auth={auth} view={view} dead />
}
