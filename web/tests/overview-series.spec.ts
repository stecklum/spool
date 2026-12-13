import { expect, test } from '@playwright/test'
import { overviewSeries, type OverviewHistory } from '../src/features/overview/overview-series'
import { deliveryProblems, messageActivity } from '../src/series'

const start = 1_800_000_000_000
const published = messageActivity[0].key
const completed = messageActivity[1].key
const deadLetters = deliveryProblems[1].key
const zero = Object.fromEntries([...messageActivity, ...deliveryProblems].map(({ key }) => [key, 0]))

test('overview keeps sparse activity and adds live samples once', () => {
  const end = start + 895_000
  const points = Array.from({ length: 30 }, (_, index) => {
    const timeMs = start + index * 30_000
    const activity = [1, 11, 21].includes(index) ? 1 : 0
    return {
      timeMs, firstSampleAtMs: timeMs, lastSampleAtMs: timeMs + (index === 29 ? 15_000 : 25_000),
      hasGaps: false, values: { ...zero, [published]: activity, [completed]: activity },
    }
  })
  const history: OverviewHistory = {
    bucketMs: 30_000, asOfMs: end - 10_000, latestSampleAtMs: end - 10_000, points,
  }
  const inBoth = { timeMs: start + 635_000, values: { ...zero, [published]: 1, [completed]: 1 } }
  const live = { timeMs: end - 5_000, values: { ...zero, [deadLetters]: 1 } }
  const quiet = { timeMs: end, values: zero }
  const series = overviewSeries(15, end, history, [live, inBoth, quiet, live])
  expect(series.complete).toBe(true)
  expect(series.totals).toMatchObject({ [published]: 3, [completed]: 3, [deadLetters]: 1 })
  expect(series.points.filter(point => point.values[published] === 1).map(point => point.timeMs))
    .toEqual([start + 30_000, start + 330_000, start + 630_000])
  expect(history.points.at(-1)?.values[deadLetters]).toBe(0)
})

test('overview distinguishes measured zero from missing or legacy samples', () => {
  for (const [minutes, bucketMs] of [[15, 30_000], [60, 60_000], [360, 120_000], [1440, 300_000]]) {
    const series = overviewSeries(minutes, start + 20_000, undefined, [
      { timeMs: start + 5_000, values: { 'messages.created/s': 1 } },
      { timeMs: start + 20_000, values: zero },
    ])
    expect(series.bucketMs).toBe(bucketMs)
    expect(series.points).toHaveLength(minutes * 60_000 / bucketMs)
    expect(series.points[0].values[published]).toBeUndefined()
    expect(series.points[0].incomplete).toBe(true)
    expect(series.points.at(-1)?.values[published]).toBe(0)
    expect(series.totals[published]).toBe(0)
    expect(series.complete).toBe(false)
  }
})
