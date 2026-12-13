export type RetrySettings = {
  initialDelayMs: number; multiplier: number; maxDelayMs: number; maxAttempts: number
}
export type RetryLimits = {
  minDelayMs: number; maxDelayMs: number; minAttempts: number; maxAttempts: number
  minMultiplier: number; maxMultiplier: number; multiplierScale: number
}

// Preview only. Persisted schedules are supplied by the broker.
export function previewSchedule(p: RetrySettings, scale: number) {
  let numerator = BigInt(p.initialDelayMs)
  let divisor = 1n
  const factor = BigInt(Math.round(p.multiplier * scale))
  return Array.from({ length: p.maxAttempts - 1 }, () => {
    const delay = Math.min(p.maxDelayMs, Number((numerator + divisor / 2n) / divisor))
    numerator *= factor
    divisor *= BigInt(scale)
    return delay
  })
}
