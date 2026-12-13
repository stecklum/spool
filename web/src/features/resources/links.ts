import type { Kind, Resource, Scope } from '../../api/contracts'
import { path } from '../../api/client'

export const groups: Record<Kind, [string,string]> = {
  namespace: ['Namespaces','Create isolated environments for queues, topics and applications.'],
  queue: ['Queues','Inspect and manage work waiting for a consumer.'],
  topic: ['Topics','Trace each event to the subscriptions that received it.'],
  subscription: ['Subscriptions','Inspect delivery state and adjust subject filters.'],
}

const resourcePages: Record<Kind, string> = {
  namespace: 'namespaces', queue: 'queues', topic: 'topics', subscription: 'subscriptions',
}

export function resourceLink(kind: Kind, namespace: string, name?: string, topic?: string | null, filter?: string) {
  return path('#' + resourcePages[kind], { namespace, name, topic, filter })
}

export function scopeFor(resource: Resource): Scope {
  return resource.kind === 'namespace' ? { namespace: resource.namespace }
    : resource.kind === 'subscription'
      ? { namespace: resource.namespace, kind: resource.kind, name: resource.topic ?? undefined, subscription: resource.name }
      : { namespace: resource.namespace, kind: resource.kind, name: resource.name }
}
