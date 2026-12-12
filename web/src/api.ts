import { useCallback, useEffect, useState } from 'react'

export const base = '/admin/api/v1'
export type Role = 'viewer' | 'operator' | 'admin'
export type Auth = { csrf: string; brokerRole: Role | null; namespaceRoles: Record<string, Role> }
export type Session = { signedIn: false; oidc: boolean; recovery: boolean; local?: boolean; setupRequired?: boolean; resetPending?: boolean } |
  (Auth & { signedIn: true; actor: string; role: Role; managedPolicy: boolean; canIssueKeys: boolean; local?: boolean; keyTtlSeconds?: number | null })

const roleRank: Record<Role, number> = { viewer: 0, operator: 1, admin: 2 }

export function canAccess(auth: Auth, minimum: Role, namespace?: string): boolean {
  const local = namespace && Object.hasOwn(auth.namespaceRoles, namespace) ? auth.namespaceRoles[namespace] : undefined
  return (auth.brokerRole != null && roleRank[auth.brokerRole] >= roleRank[minimum]) ||
    (local != null && roleRank[local] >= roleRank[minimum])
}

export function namespacesWithRole(auth: Auth, minimum: Role): string[] {
  return Object.keys(auth.namespaceRoles).filter(namespace => canAccess(auth, minimum, namespace)).sort()
}

export type Kind = 'namespace' | 'queue' | 'topic' | 'subscription'
export type DeliveryState = { paused: boolean; pausedSinceMs: number | null }
export type Resource = { kind: Kind; namespace: string; name: string; topic?: string; filters: string[];
  counts?: { pending: number; deadLettered: number }; deliveryState?: DeliveryState }
export type Scope = { namespace?: string; kind?: string; name?: string; subscription?: string }
export type Page<T> = { items: T[]; nextAfter?: string; nextBefore?: string; sampledAtMs?: number | null }
export type Item = {
  messageId: string; deliveryId?: string; subject: string; contentType: string; status: string;
  state?: string; acceptedAtMs: number; expiresAtMs?: number; scheduledAtMs?: number | null; namespace: string; target: string;
  subscription?: string; attempt?: number; maxAttempts?: number; deliveryCount?: number; bytes: number; reason?: string
  availableAtMs?: number | null; leaseExpiresAtMs?: number; deadLetteredAtMs?: number
  availableInMs?: number | null; deliveryPaused?: boolean; ttlRemainingMs?: number | null
  redriveMessageId?: string; redriveDeliveryId?: string
}
export type Delivery = { id: string; kind: string; target: string; subscription?: string; state: string; status: string;
  attempt: number; maxAttempts?: number; availableAtMs?: number | null; leaseExpiresAtMs?: number; completedAtMs?: number;
  deliveryPaused?: boolean; availableInMs?: number | null; expiresAtMs?: number | null; ttlRemainingMs?: number | null;
  deadLetteredAtMs?: number; reason?: string; leaseOwner?: string; removedAtMs?: number }
export type Message = { messageId: string; namespace: string; subject: string; contentType: string;
  headers: [string, string][]; acceptedAtMs: number; expiresAtMs?: number; scheduledAtMs?: number | null; ttlMs?: number;
  correlationId?: string; deduplicationKey?: string; payloadBase64?: string; deliveries: Delivery[]; nextBefore?: string }
export type Values = Record<string, number | null>
export type Point = { timeMs: number; values: Values }
export type Sample = { timeMs: number; scope: string; ready?: boolean; readinessReason?: string | null; amqpEnabled?: boolean; global?: Point;
  deliveryState?: DeliveryState | null; target?: Values; targetAtMs?: number; targetStatus?: 'fresh' | 'unavailable' | 'missing'; targetHistoryEnabled?: boolean }
export type History = { scope: string; bucketMs: number; points: Point[]; aggregation?: 'peaks' }
export type Document = { authorizationToml: string; oauth2Toml: string; monitoringToml: string;
  webhook: { namespace: string; target: string; url: string } | null; historyTargets: { namespace: string; target: string }[] }
export type Revision = { revision: number; document: Document }
export type ApiKey = { keyId: string; application: string; createdAtMs: number; revokedAtMs?: number; expiresAtMs?: number;
  status: 'valid' | 'no_policy' | 'expired' | 'revoked' | 'disabled' }
export type Diagnostic = { id: string; timeMs: number; kind: string; traceId?: string; level?: string;
  data: { message?: string; component?: string; target?: string; name?: string; parentSpanId?: string; spanId?: string;
    durationMs?: number; fields?: Record<string, string>; attributes?: Record<string, string> } }

export class ApiError extends Error {
  constructor(public readonly status: number, message: string, public readonly code?: string) { super(message) }
}
export async function request<T>(route: string, method = 'GET', body?: unknown, csrf?: string, signal?: AbortSignal): Promise<T> {
  const headers: Record<string, string> = { Accept: 'application/json' }
  if (body !== undefined) headers['Content-Type'] = 'application/json'
  if (csrf) headers['X-CSRF-Token'] = csrf
  const response = await fetch(base + route, {
    method, headers, body: body === undefined ? undefined : JSON.stringify(body), signal, cache: 'no-store',
  }).catch(error => {
    if (signal?.aborted) throw error
    throw new Error(method === 'GET'
      ? 'Could not reach the broker. Check the connection and try again.'
      : 'The broker did not respond. Refresh before retrying to see whether the change was applied.')
  })
  if (!response.ok) {
    const format = response.headers.get('Content-Type') ?? ''
    const error = format.includes('application/json') ? await response.json().catch(() => null) : null
    const fallback: Record<number, string> = {
      400: 'Check the values in this form and try again.',
      401: 'Your session has ended. Sign in again.',
      403: 'Your session does not allow this action.',
      404: 'This resource could not be found.',
      409: 'The resource changed. Refresh and try again.',
      413: 'The request is too large. Reduce the amount of data and try again.',
      422: 'One or more values have an invalid format. Check this form and try again.',
      429: 'The broker is busy. Wait a moment and retry.',
      503: 'The broker is temporarily unavailable. Try again shortly.',
    }
    throw new ApiError(response.status, typeof error?.message === 'string' ? error.message
      : fallback[response.status] ?? `The broker returned HTTP ${response.status}.`,
    typeof error?.code === 'string' ? error.code : undefined)
  }
  return response.status === 204 ? undefined as T : response.json()
}
export function path(route: string, fields: Record<string, string | number | null | undefined>): string {
  const params = new URLSearchParams()
  for (const [key, value] of Object.entries(fields)) if (value != null && value !== '') params.set(key, String(value))
  return params.size ? `${route}?${params}` : route
}
export function useLoad<T>(route: string | null) {
  const [stamp, setStamp] = useState(0)
  const refresh = useCallback(() => setStamp(value => value + 1), [])
  const [result, setResult] = useState<{ route: string | null; stamp: number; data?: T; error?: string }>({ route: null, stamp: -1 })
  useEffect(() => {
    if (!route) return
    const controller = new AbortController()
    request<T>(route, 'GET', undefined, undefined, controller.signal).then(data => {
      if (!controller.signal.aborted) setResult({ route, stamp, data })
    }).catch(error => {
      if (!controller.signal.aborted) {
        const accessDenied = error instanceof ApiError && (error.status === 401 || error.status === 403)
        setResult(previous => ({
          route, stamp, error: error instanceof Error ? error.message : 'The request failed.',
          data: !accessDenied && previous.route === route ? previous.data : undefined,
        }))
      }
    })
    return () => controller.abort()
  }, [route, stamp])
  const pending = !!route && (result.route !== route || result.stamp !== stamp)
  return {
    data: result.route === route ? result.data : undefined,
    error: result.route === route ? result.error : undefined,
    loading: pending && (result.route !== route || result.data === undefined),
    refreshing: pending && result.route === route && result.data !== undefined,
    replace: (data: T) => setResult({ route, stamp, data }),
    refresh,
  }
}
export function useLive(scope: Scope = {}) {
  const route = path('/telemetry/live', scope)
  const [state, setState] = useState<{ route: string; sample?: Sample; status: 'connecting' | 'live' | 'stale'; points: Point[] }>({
    route: '', status: 'connecting', points: [],
  })
  useEffect(() => {
    const events = new EventSource(base + route)
    let lastReceived = performance.now()
    events.addEventListener('sample', event => {
      const sample: Sample = JSON.parse((event as MessageEvent).data)
      lastReceived = performance.now()
      const point = sample.scope === 'broker' ? sample.global
        : sample.target && sample.targetAtMs ? { timeMs: sample.targetAtMs, values: sample.target } : undefined
      setState(previous => {
        const points = previous.route === route ? previous.points : []
        return { route, sample, status: 'live',
          points: point && points.at(-1)?.timeMs !== point.timeMs ? [...points.slice(-359), point] : points }
      })
    })
    const markStale = () => setState(previous => previous.route === route
      ? previous.status === 'stale' ? previous : { ...previous, status: 'stale' }
      : { route, status: 'stale', points: [] })
    events.onerror = markStale
    const watchdog = window.setInterval(() => {
      if (performance.now() - lastReceived >= 15_000) markStale()
    }, 5000)
    return () => { events.close(); window.clearInterval(watchdog) }
  }, [route])
  return state.route === route ? state : { status: 'connecting' as const, points: [] as Point[], sample: undefined }
}
export function useRefreshInterval(refresh: () => void, interval: number, enabled = true) {
  useEffect(() => {
    if (!enabled) return
    const refreshVisible = () => { if (!document.hidden) refresh() }
    const timer = window.setInterval(refreshVisible, interval)
    document.addEventListener('visibilitychange', refreshVisible)
    return () => {
      window.clearInterval(timer)
      document.removeEventListener('visibilitychange', refreshVisible)
    }
  }, [refresh, interval, enabled])
}
export const number = new Intl.NumberFormat('en', { maximumFractionDigits: 2 })
export function timestamp(ms?: number | null) { return ms == null ? '—' : new Date(ms).toLocaleString() }
export function scopeFor(resource: Resource): Scope {
  return resource.kind === 'namespace' ? { namespace: resource.namespace }
    : resource.kind === 'subscription'
      ? { namespace: resource.namespace, kind: resource.kind, name: resource.topic, subscription: resource.name }
      : { namespace: resource.namespace, kind: resource.kind, name: resource.name }
}
