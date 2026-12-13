import type { RetrySettings } from './schedule'

export const units = { h: 3600000, min: 60000, s: 1000, ms: 1 }
export type Unit = keyof typeof units
export const unitNames = Object.keys(units) as Unit[]
export const unitFor = (ms: number) => unitNames.find(key => ms % units[key] === 0) ?? 'ms'

export function duration(ms: number) {
  const unit = unitFor(ms)
  return (ms / units[unit]).toLocaleString() + ' ' + unit
}

export function describePolicy(p: RetrySettings) {
  return p.maxAttempts === 1 ? 'One attempt, no retries'
    : p.maxAttempts + ' attempts · ' + duration(p.initialDelayMs) + ' initial delay · ×' + p.multiplier
      + ' · ' + duration(p.maxDelayMs) + ' maximum delay'
}

export function Attempts({ count, limit }: { count: number; limit?: number | null }) {
  if (!limit) return <>{count}</>
  if (count > limit) return <span title="Recorded before the current limit applied">{count} (historical)</span>
  return <span title="Attempts used / limit">{count} / {limit}</span>
}
