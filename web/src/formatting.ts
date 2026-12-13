export const number = new Intl.NumberFormat('en', { maximumFractionDigits: 2 })
export function timestamp(ms?: number | null) { return ms == null ? '—' : new Date(ms).toLocaleString() }
