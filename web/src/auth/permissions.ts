import type { Auth, Role } from '../api/contracts'

const roleRank: Record<Role, number> = { viewer: 0, operator: 1, admin: 2 }

export function hasRole(role: Role | null | undefined, minimum: Role): boolean {
  return role != null && roleRank[role] >= roleRank[minimum]
}

export function canAccess(auth: Auth, minimum: Role, namespace?: string): boolean {
  const local = namespace && Object.hasOwn(auth.namespaceRoles, namespace) ? auth.namespaceRoles[namespace] : undefined
  return hasRole(auth.brokerRole, minimum) || hasRole(local, minimum)
}

export function namespacesWithRole(auth: Auth, minimum: Role): string[] {
  return Object.keys(auth.namespaceRoles).filter(namespace => canAccess(auth, minimum, namespace)).sort()
}
