import { useEffect, useState } from 'react'
import { base, path } from '../api/client'
import type { Sample, Scope, Point } from '../api/contracts'

export type Live = ReturnType<typeof useLive>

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
