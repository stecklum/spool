export type Series = { key: string; label: string }

export const throughput = [
  { key: 'messages.created/s', label: 'Published' }, { key: 'deliveries.received/s', label: 'Received' },
  { key: 'deliveries.completed/s', label: 'Completed' },
]
export const messageActivity = [
  { key: 'messages.created/count', label: 'Messages published' },
  { key: 'deliveries.completed/count', label: 'Deliveries completed' },
]
export const deliveryProblems = [
  { key: 'deliveries.retries_scheduled/count', label: 'Retries scheduled' },
  { key: 'deliveries.dead_lettered/count', label: 'New dead letters' },
  { key: 'deliveries.lease_lost/count', label: 'Lease losses' },
]
export const activity = [
  { key: 'deliveries.retries_scheduled/s', label: 'Retries' }, { key: 'deliveries.dead_lettered/s', label: 'Dead letters' },
  { key: 'deliveries.lease_lost/s', label: 'Lease losses' },
]
export const latency = [
  { key: 'http.operation.duration.p95Ms', label: 'API p95' },
  { key: 'storage.command.duration.p95Ms', label: 'Storage p95' },
  { key: 'storage.command.queue_wait.p95Ms', label: 'Queue wait p95' },
]
export const backlog = [{ key: 'pending', label: 'Pending' }, { key: 'ready', label: 'Ready' },
  { key: 'leased', label: 'Leased' }, { key: 'deadLettered', label: 'Dead letters' }]

export const httpTraffic = [
  { key: 'http.operation.requests/s', label: 'API requests' }, { key: 'http.other.requests/s', label: 'Other HTTP' },
  { key: 'webhook.attempts/s', label: 'Webhook attempts' },
]
export const pollingTraffic = [
  { key: 'http.receive.requests/s', label: 'Receive requests' },
  { key: 'http.probe.requests/s', label: 'Health probes' },
]
export const receiveOutcomes = [
  { key: 'http.receive.outcomes.delivered/s', label: 'With deliveries' },
  { key: 'http.receive.outcomes.empty/s', label: 'Empty' },
  { key: 'http.receive.outcomes.failed/s', label: 'Failed' },
]
export const amqpPublishOutcomes = [
  { key: 'amqp.publish.outcomes.accepted/s', label: 'Accepted' },
  { key: 'amqp.publish.outcomes.rejected/s', label: 'Rejected' },
  { key: 'amqp.publish.outcomes.unknown/s', label: 'Commit unconfirmed' },
]
export const operationalFailures = [
  { key: 'http.client_rejections/s', label: 'HTTP 4xx' },
  { key: 'http.server_errors/s', label: 'HTTP 5xx' },
  { key: 'storage.command.failures/s', label: 'Storage failures' },
  { key: 'webhook.failures/s', label: 'Webhook failures' },
]
export const deliveryEligibility = [
  { key: 'readyAfterResume', label: 'Ready after resume' },
  { key: 'ready', label: 'Ready' },
  { key: 'scheduled', label: 'Scheduled' },
  { key: 'retryDelayed', label: 'Delayed retry' },
  { key: 'orderingBlocked', label: 'Blocked by ordering key' },
]
export const waitLatency = [
  { key: 'http.receive.duration.p95Ms', label: 'Receive p95' },
  { key: 'http.probe.duration.p95Ms', label: 'Health probe p95' },
]

export const settlements = [{ key: 'deliveries.renewed/s', label: 'Lease renewals' },
  { key: 'deliveries.abandoned/s', label: 'Abandons' }, { key: 'messages.deduplicated/s', label: 'Deduplicated publishes' }]
