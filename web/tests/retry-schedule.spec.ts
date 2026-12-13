import { readFileSync } from 'node:fs'
import { expect, test } from '@playwright/test'
import { previewSchedule, type RetrySettings } from '../src/features/retry/schedule'

const cases: { settings: RetrySettings; schedule: number[] }[] = JSON.parse(
  readFileSync(new URL('../../tests/fixtures/retry-schedules.json', import.meta.url), 'utf8'),
)

test('retry previews agree with the broker on rounding, caps and attempt counts', () => {
  for (const { settings, schedule } of cases) {
    expect(previewSchedule(settings, 10)).toEqual(schedule)
  }
})
