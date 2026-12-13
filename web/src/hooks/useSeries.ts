import { useEffect, useMemo, useRef } from 'react'
import type { History, Point, Scope } from '../api/contracts'
import { useLoad } from './useLoad'
import { useRefreshInterval } from './useRefreshInterval'
import { path } from '../api/client'
import type { Live } from './useLive'

export function useSeries(scope: Scope, live: Live, minutes: number) {
  const history = useLoad<History>(path('/telemetry/history', { ...scope, minutes, aggregation: 'peaks' }))
  useRefreshInterval(history.refresh, 60_000)
  const previousStatus = useRef(live.status)
  useEffect(() => {
    if (previousStatus.current === 'stale' && live.status === 'live') history.refresh()
    previousStatus.current = live.status
  }, [live.status, history.refresh])
  const end = live.sample?.timeMs
  const peakIntervalMs = history.data?.aggregation === 'peaks' ? history.data.bucketMs : undefined
  const points = useMemo(() => {
    const floor = (end ?? Date.now()) - minutes * 60_000
    const values = new Map<number, Point>()
    for (const point of [...(history.data?.points ?? []), ...live.points]) {
      const timeMs = peakIntervalMs ? Math.floor(point.timeMs / peakIntervalMs) * peakIntervalMs : point.timeMs
      if (timeMs + (peakIntervalMs ?? 0) < floor) continue
      if (peakIntervalMs == null) {
        values.set(timeMs, point)
        continue
      }
      const peak = values.get(timeMs) ?? { timeMs, values: {} }
      for (const [key, value] of Object.entries(point.values)) {
        const previous = peak.values[key]
        if (value != null && (previous == null || value > previous)) peak.values[key] = value
      }
      values.set(timeMs, peak)
    }
    return [...values.values()].sort((a, b) => a.timeMs - b.timeMs)
  }, [history.data, live.points, minutes, end, peakIntervalMs])
  const start = end == null ? undefined : end - minutes * 60_000
  return {
    points, cadence: history.data?.bucketMs, peakIntervalMs, error: history.error,
    loading: history.loading, bounds: start == null || end == null ? undefined
      : [peakIntervalMs ? Math.floor(start / peakIntervalMs) * peakIntervalMs : start, end] as const,
  }
}
