export class ApiError extends Error {
  readonly status: number

  readonly code?: string

  constructor(status: number, message: string, code?: string) {
    super(message)
    this.status = status
    this.code = code
  }
}

export function isStartCancelled(error: unknown) {
  return error instanceof ApiError && error.status === 409 && error.code === 'task_start_cancelled'
}

/**
 * Check a fetch Response and throw a descriptive Error if not ok.
 *
 * Tries to extract `{ error: "..." }` from the response body (the format
 * produced by the backend's `WebError::into_response`).  Falls back to raw
 * text so we never silently swallow non-JSON error pages.
 */
export async function throwIfError(res: Response): Promise<void> {
  if (res.ok) return
  const text = await res.text()
  let msg: string
  let code: string | undefined
  try {
    const body = JSON.parse(text)
    msg = body.error || text
    if (typeof body.code === 'string') code = body.code
  } catch {
    msg = text
  }
  throw new ApiError(res.status, msg, code)
}
