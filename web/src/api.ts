import { useCallback, useEffect, useState } from 'react'

export const base = '/admin/api/v1'
export type Role = 'viewer' | 'operator' | 'admin'
export type Session = { signedIn: false; oidc: boolean; recovery: boolean } |
  { signedIn: true; actor: string; role: Role; csrf: string }
export type Kind = 'namespace' | 'queue' | 'topic' | 'subscription'
export type Resource = { kind: Kind; namespace: string; name: string; topic?: string; filters: string[] }
export type Scope = { namespace?: string; kind?: string; name?: string; subscription?: string }
export type Page<T> = { items: T[]; nextAfter?: string; nextBefore?: string }
export type Item = {
  messageId: string; deliveryId?: string; subject: string; contentType: string; status: string;
  state?: string; acceptedAtMs: number; expiresAtMs?: number; namespace: string; target: string;
  subscription?: string; attempt?: number; deliveryCount?: number; bytes: number; reason?: string
}
export type Delivery = { id: string; kind: string; target: string; subscription?: string; state: string;
  attempt: number; availableAtMs: number; leaseExpiresAtMs?: number; completedAtMs?: number;
  deadLetteredAtMs?: number; reason?: string; leaseOwner?: string }
export type Message = { messageId: string; namespace: string; subject: string; contentType: string;
  headers: [string, string][]; acceptedAtMs: number; expiresAtMs?: number; ttlMs?: number;
  correlationId?: string; deduplicationKey?: string; payloadBase64?: string; deliveries: Delivery[]; nextBefore?: string }
export type Values = Record<string, number | null>
export type Point = { timeMs: number; values: Values }
export type Sample = { timeMs: number; scope: string; ready: boolean; global?: Point;
  target?: Values; targetAtMs?: number }
export type History = { scope: string; bucketMs: number; points: Point[] }
export type Document = { authorizationToml: string; oauth2Toml: string; monitoringToml: string;
  webhook: { namespace: string; target: string; url: string } | null; historyTargets: { namespace: string; target: string }[] }
export type Revision = { revision: number; document: Document }
export type ApiKey = { keyId: string; application: string; createdAtMs: number; revokedAtMs?: number }
export type Diagnostic = { id: string; timeMs: number; kind: string; traceId?: string; level?: string;
  data: { message?: string; target?: string; name?: string; parentSpanId?: string; spanId?: string;
    durationMs?: number; fields?: Record<string, string>; attributes?: Record<string, string> } }

export class ApiError extends Error {
  constructor(public readonly status: number, message: string) { super(message) }
}
export async function request<T>(route: string, method = 'GET', body?: unknown, csrf?: string, signal?: AbortSignal): Promise<T> {
  const headers: Record<string, string> = { Accept: 'application/json' }
  if (body !== undefined) headers['Content-Type'] = 'application/json'
  if (csrf) headers['X-CSRF-Token'] = csrf
  const response = await fetch(base + route, {
    method, headers, body: body === undefined ? undefined : JSON.stringify(body), signal, cache: 'no-store',
  })
  if (!response.ok) {
    const error = await response.json().catch(() => null)
    throw new ApiError(response.status, error?.message ?? `Request returned HTTP ${response.status}.`)
  }
  return response.status === 204 ? undefined as T : response.json()
}
export function path(route: string, fields: Record<string, string | number | undefined>): string {
  const params = new URLSearchParams()
  for (const [key, value] of Object.entries(fields)) if (value !== undefined && value !== '') params.set(key, String(value))
  return params.size ? `${route}?${params}` : route
}
export function useLoad<T>(route: string | null) {
  const [stamp, setStamp] = useState(0)
  const refresh = useCallback(() => setStamp(value => value + 1), [])
  const [result, setResult] = useState<{ route: string | null; data?: T; error?: string }>({ route: null })
  useEffect(() => {
    if (!route) return
    const controller = new AbortController()
    request<T>(route, 'GET', undefined, undefined, controller.signal).then(data => {
      if (!controller.signal.aborted) setResult({ route, data })
    }).catch(error => {
      if (!controller.signal.aborted) setResult({ route, error: error.message })
    })
    return () => controller.abort()
  }, [route, stamp])
  return {
    data: result.route === route ? result.data : undefined,
    error: result.route === route ? result.error : undefined,
    loading: !!route && result.route !== route,
    refresh,
  }
}
export function useLive(scope: Scope = {}, enabled = true) {
  const route = path('/telemetry/live', scope)
  const [state, setState] = useState<{ route: string; sample?: Sample; status: 'connecting' | 'live' | 'stale'; points: Point[] }>({
    route: '', status: 'connecting', points: [],
  })
  useEffect(() => {
    if (!enabled) return
    const events = new EventSource(base + route)
    events.addEventListener('sample', event => {
      const sample: Sample = JSON.parse((event as MessageEvent).data)
      const point = sample.scope === 'broker' ? sample.global
        : sample.target && sample.targetAtMs ? { timeMs: sample.targetAtMs, values: sample.target } : undefined
      setState(previous => {
        const points = previous.route === route ? previous.points : []
        return { route, sample, status: 'live',
          points: point && points.at(-1)?.timeMs !== point.timeMs ? [...points.slice(-359), point] : points }
      })
    })
    events.onerror = () => setState(previous => ({
      ...previous, route, status: 'stale', points: previous.route === route ? previous.points : [],
    }))
    return () => events.close()
  }, [route, enabled])
  return state.route === route ? state : { status: 'connecting' as const, points: [] as Point[], sample: undefined }
}
export const number = new Intl.NumberFormat('en', { maximumFractionDigits: 2 })
export function timestamp(ms?: number | null) { return ms == null ? '—' : new Date(ms).toLocaleString() }
export function scopeFor(resource: Resource): Scope {
  return resource.kind === 'namespace' ? { namespace: resource.namespace }
    : resource.kind === 'subscription'
      ? { namespace: resource.namespace, kind: resource.kind, name: resource.topic, subscription: resource.name }
      : { namespace: resource.namespace, kind: resource.kind, name: resource.name }
}
