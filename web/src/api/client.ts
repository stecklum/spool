import { responseError } from './errors'

export const base = '/admin/api/v1'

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
  if (!response.ok) throw await responseError(response)
  return response.status === 204 ? undefined as T : response.json()
}
export function path(route: string, fields: Record<string, string | number | null | undefined>): string {
  const params = new URLSearchParams()
  for (const [key, value] of Object.entries(fields)) if (value != null && value !== '') params.set(key, String(value))
  return params.size ? `${route}?${params}` : route
}
