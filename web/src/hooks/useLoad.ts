import { useCallback, useEffect, useState } from 'react'
import { request } from '../api/client'
import { ApiError } from '../api/errors'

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
