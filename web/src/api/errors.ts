export class ApiError extends Error {
  constructor(public readonly status: number, message: string, public readonly code?: string) { super(message) }
}

export async function responseError(response: Response) {
  const format = response.headers.get('Content-Type') ?? ''
  const error = format.includes('application/json') ? await response.json().catch(() => null) : null
  const fallback: Record<number, string> = {
    400: 'Check the values in this form and try again.',
    401: 'Your session has ended. Sign in again.',
    403: 'Your session does not allow this action.',
    404: 'This resource could not be found.',
    409: 'The resource changed. Refresh and try again.',
    413: 'The request is too large. Reduce the amount of data and try again.',
    422: 'One or more values have an invalid format. Check this form and try again.',
    429: 'The broker is busy. Wait a moment and retry.',
    503: 'The broker is temporarily unavailable. Try again shortly.',
  }
  return new ApiError(response.status, typeof error?.message === 'string' ? error.message
    : fallback[response.status] ?? `The broker returned HTTP ${response.status}.`,
  typeof error?.code === 'string' ? error.code : undefined)
}
