import type { Point, Values } from '../../api/contracts'
import { deliveryProblems, messageActivity } from '../../series'

type OverviewBucket = Point & { firstSampleAtMs: number; lastSampleAtMs: number; hasGaps: boolean }
type OverviewPoint = Point & { incomplete: boolean }
export type OverviewHistory = {
  bucketMs: number; asOfMs: number; latestSampleAtMs: number | null; points: OverviewBucket[]
}

const bucketSizes: Record<number, number> = { 15: 30_000, 60: 60_000, 360: 120_000, 1440: 300_000 }
const countKeys = [...messageActivity, ...deliveryProblems].map(({ key }) => key)
const maxSampleGapMs = 7_500

export function overviewSeries(minutes: number, asOfMs: number | undefined, history: OverviewHistory | undefined,
  live: Point[]) {
  const bucketMs = bucketSizes[minutes]
  const end = history == null ? asOfMs : Math.max(asOfMs ?? 0, history.asOfMs)
  const totals: Values = {}
  const points: OverviewPoint[] = []
  if (end == null) return { bucketMs, points, totals, complete: false }

  const bucketStart = (timeMs: number) => Math.floor(timeMs / bucketMs) * bucketMs
  const first = bucketStart(end) + bucketMs - minutes * 60_000
  const buckets = new Map<number, OverviewBucket>()
  for (const point of history?.points ?? []) {
    if (point.timeMs >= first)
      buckets.set(point.timeMs, { ...point, values: { ...point.values } })
  }
  let watermark = Math.max(history?.latestSampleAtMs ?? 0, first - 1)
  for (const sample of [...live].sort((a, b) => a.timeMs - b.timeMs)) {
    if (sample.timeMs <= watermark || sample.timeMs > end) continue
    watermark = sample.timeMs
    const timeMs = bucketStart(sample.timeMs)
    const bucket = buckets.get(timeMs) ?? {
      timeMs, firstSampleAtMs: sample.timeMs, lastSampleAtMs: sample.timeMs, hasGaps: false, values: {},
    }
    bucket.hasGaps ||= sample.timeMs - bucket.lastSampleAtMs > maxSampleGapMs
    bucket.lastSampleAtMs = sample.timeMs
    for (const key of countKeys) {
      const count = sample.values[key]
      if (count == null) bucket.hasGaps = true
      else bucket.values[key] = (bucket.values[key] ?? 0) + count
    }
    buckets.set(timeMs, bucket)
  }

  let complete = true
  let previousSampleAtMs = first
  for (let timeMs = first; timeMs <= end; timeMs += bucketMs) {
    const bucket = buckets.get(timeMs)
    const intervalEnd = Math.min(end, timeMs + bucketMs)
    const incomplete = bucket == null ? intervalEnd - timeMs > maxSampleGapMs
      : bucket.hasGaps || bucket.firstSampleAtMs - previousSampleAtMs > maxSampleGapMs
        || intervalEnd - bucket.lastSampleAtMs > maxSampleGapMs
    points.push({ timeMs, values: bucket?.values ?? {}, incomplete })
    if (incomplete) complete = false
    if (!bucket) continue
    previousSampleAtMs = bucket.lastSampleAtMs
    for (const key of countKeys) {
      const count = bucket.values[key]
      if (count != null) totals[key] = (totals[key] ?? 0) + count
    }
  }
  return { bucketMs, points, totals, complete: complete && end - previousSampleAtMs <= maxSampleGapMs
    && countKeys.every(key => totals[key] != null) }
}
