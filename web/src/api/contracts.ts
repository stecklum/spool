export type Role = 'viewer' | 'operator' | 'admin'
export type Auth = { csrf: string; brokerRole: Role | null; namespaceRoles: Record<string, Role> }
export type Session = { signedIn: false; oidc: boolean; recovery: boolean; local?: boolean; setupRequired?: boolean; resetPending?: boolean } |
  (Auth & { signedIn: true; actor: string; role: Role; managedPolicy: boolean; canIssueKeys: boolean; local?: boolean; keyTtlSeconds?: number | null })

export type Kind = 'namespace' | 'queue' | 'topic' | 'subscription'
export type DeliveryState = { paused: boolean; pausedSinceMs: number | null }
export type Resource = { kind: Kind; namespace: string; name: string; topic?: string | null; filters: string[];
  counts?: { pending: number; deadLettered: number }; deliveryState?: DeliveryState }
export type Scope = { namespace?: string; kind?: string; name?: string; subscription?: string }
export type Page<T> = { items: T[]; nextAfter?: string | null; nextBefore?: string | null; sampledAtMs?: number | null }
export type Item = {
  messageId: string; deliveryId?: string | null; subject: string; contentType: string; status: string;
  state?: string | null; acceptedAtMs: number; expiresAtMs?: number | null; scheduledAtMs?: number | null; namespace: string; target: string;
  subscription?: string | null; attempt?: number | null; maxAttempts?: number | null; deliveryCount?: number | null; bytes: number; reason?: string | null
  availableAtMs?: number | null; leaseExpiresAtMs?: number | null; deadLetteredAtMs?: number | null
  availableInMs?: number | null; deliveryPaused?: boolean | null; ttlRemainingMs?: number | null
  redriveMessageId?: string | null; redriveDeliveryId?: string | null
}
export type Delivery = { id: string; kind: string; target: string; subscription?: string | null; state: string; status: string;
  attempt: number; maxAttempts?: number | null; availableAtMs?: number | null; leaseExpiresAtMs?: number | null; completedAtMs?: number | null;
  deliveryPaused?: boolean | null; availableInMs?: number | null; expiresAtMs?: number | null; ttlRemainingMs?: number | null;
  deadLetteredAtMs?: number | null; reason?: string | null; leaseOwner?: string | null; removedAtMs?: number | null }
export type Message = { messageId: string; namespace: string; subject: string; contentType: string;
  headers: [string, string][]; acceptedAtMs: number; expiresAtMs?: number | null; scheduledAtMs?: number | null; ttlMs?: number | null;
  correlationId?: string | null; deduplicationKey?: string | null; orderingKey?: string | null;
  payloadBase64?: string | null; deliveries: Delivery[]; nextBefore?: string | null }
export type Values = Record<string, number | null>
export type Point = { timeMs: number; values: Values }
export type Sample = { timeMs: number; scope: string; ready?: boolean; readinessReason?: string | null; amqpEnabled?: boolean; global?: Point | null;
  deliveryState?: DeliveryState | null; target?: Values | null; targetAtMs?: number | null; targetStatus?: 'fresh' | 'unavailable' | 'missing' | null; targetHistoryEnabled?: boolean }
export type History = { scope: string; bucketMs: number; points: Point[]; aggregation?: 'peaks' }
export type Document = { authorizationToml: string; oauth2Toml: string; monitoringToml: string;
  webhook: { namespace: string; target: string; url: string } | null; historyTargets: { namespace: string; target: string }[] }
export type Revision = { revision: number; document: Document }
export type ApiKey = { keyId: string; application: string; createdAtMs: number; revokedAtMs?: number | null; expiresAtMs?: number | null;
  status: 'valid' | 'no_policy' | 'expired' | 'revoked' | 'disabled' }
export type Diagnostic = { id: string; timeMs: number; kind: string; traceId?: string | null; level?: string | null;
  data: { message?: string; component?: string; target?: string; name?: string; parentSpanId?: string; spanId?: string;
    durationMs?: number; fields?: Record<string, string>; attributes?: Record<string, string> } }
