import { abortableSleep } from '~/core/fallback/async.js'
import type { Logger } from '~/core/logger.js'

/** Node codes of a connection that a later try can open: the server starts, restarts or is busy. */
const TRANSIENT_CONNECTION_CODES = new Set(['ECONNREFUSED', 'ECONNRESET', 'ETIMEDOUT', 'EPIPE', 'EAI_AGAIN'])

/** Node codes of a request that did not get to the server, or got no answer from it. */
const CONNECTION_CODES = new Set([...TRANSIENT_CONNECTION_CODES, 'ENOTFOUND', 'EHOSTUNREACH', 'ENETUNREACH'])

/** The pauses between the tries to reach a database at start: about 30 s in total. */
export const START_RETRY_DELAYS_MS = [500, 1_000, 2_000, 4_000, 8_000, 15_000]

export function isTransientConnectionCode(code: unknown): boolean {
  return typeof code === 'string' && TRANSIENT_CONNECTION_CODES.has(code)
}

/**
 * The Node code of a failed connection, from the error, its `cause` chain or, for an
 * `AggregateError`, its errors. `undefined` when the server got the request and answered.
 */
export function connectionErrorCode(error: unknown): string | undefined {
  if (!error || typeof error !== 'object') {
    return undefined
  }

  const { code, cause, errors } = error as { code?: unknown; cause?: unknown; errors?: unknown }

  if (typeof code === 'string' && CONNECTION_CODES.has(code)) {
    return code
  }

  if (Array.isArray(errors)) {
    for (const item of errors) {
      const itemCode = connectionErrorCode(item)
      if (itemCode) {
        return itemCode
      }
    }
  }

  return connectionErrorCode(cause)
}

export function isTransientConnectionError(error: unknown): boolean {
  return isTransientConnectionCode(connectionErrorCode(error))
}

/**
 * The text of an error for a log line. When all addresses of a host refuse, Node gives an
 * `AggregateError` with an empty message, so the text comes from its errors.
 */
export function errorText(error: unknown): string {
  if (!(error instanceof Error)) {
    return String(error)
  }

  const message = error.message.trim()
  if (message) {
    return message
  }

  if (error instanceof AggregateError && error.errors.length > 0) {
    return error.errors.map(errorText).join('; ')
  }

  const { code } = error as { code?: unknown }

  return typeof code === 'string' ? code : error.name
}

/**
 * Runs `probe` until it succeeds, with a pause from `delaysMs` after each transient failure.
 * A failure that is not transient throws at once. When the pauses are spent, the last failure
 * goes through `unreachable`. A stop on `signal` ends the wait, and the caller must check it.
 */
export async function waitForServer({
  name,
  probe,
  isTransient,
  unreachable,
  logger,
  signal,
  delaysMs = START_RETRY_DELAYS_MS,
}: {
  name: string
  probe: () => Promise<unknown>
  isTransient: (error: unknown) => boolean
  unreachable: (error: unknown) => Error
  logger: Logger
  signal?: AbortSignal
  delaysMs?: number[]
}): Promise<void> {
  for (let attempt = 0; ; attempt++) {
    try {
      await probe()

      if (attempt > 0) {
        logger.info(`${name} is reachable`)
      }

      return
    } catch (error) {
      if (!isTransient(error)) {
        throw error
      }

      const delay = delaysMs[attempt]
      if (delay === undefined) {
        throw unreachable(error)
      }

      const triesLeft = delaysMs.length - attempt
      logger.warn(`${name} is not reachable: ${errorText(error)}. Next try in ${delay / 1000} s, ${triesLeft} left`)

      await abortableSleep(delay, signal)

      if (signal?.aborted) {
        return
      }
    }
  }
}
