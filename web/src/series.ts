export type Series = { key: string; label: string }

export const throughput = [
  { key: 'messages.created/s', label: 'Published' }, { key: 'deliveries.received/s', label: 'Received' },
  { key: 'deliveries.completed/s', label: 'Completed' },
]
export const activity = [
  { key: 'deliveries.retries_scheduled/s', label: 'Retries' }, { key: 'deliveries.dead_lettered/s', label: 'Dead letters' },
  { key: 'deliveries.lease_lost/s', label: 'Lease losses' }, { key: 'http.requests.rejected/s', label: 'HTTP rejections' },
]
export const latency = [
  { key: 'http.request.duration.p95Ms', label: 'HTTP p95' },
  { key: 'storage.command.duration.p95Ms', label: 'Storage p95' },
  { key: 'storage.command.queue_wait.p95Ms', label: 'Queue wait p95' },
]
export const backlog = [{ key: 'pending', label: 'Pending' }, { key: 'ready', label: 'Ready' },
  { key: 'leased', label: 'Leased' }, { key: 'deadLettered', label: 'Dead letters' }]

export const httpTraffic = [{ key: 'http.requests/s', label: 'Requests' },
  { key: 'http.requests.rejected/s', label: 'Rejections' }, { key: 'webhook.attempts/s', label: 'Webhook attempts' }]

export const settlements = [{ key: 'deliveries.renewed/s', label: 'Lease renewals' },
  { key: 'deliveries.abandoned/s', label: 'Abandons' }, { key: 'messages.deduplicated/s', label: 'Deduplicated publishes' }]
