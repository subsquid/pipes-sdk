import { BlockStreamClient, PortalBlockStreamOptions, PortalQuery, isForkException } from '~/portal-client/index.js'

import { BlockCursor } from '../types.js'
import { abortableSleep, safeReturn, withTimeout } from './async.js'
import { SourceErrorInfo, classifyError, isTransientError } from './diagnostics.js'

export interface CapabilityProbeOptions {
  /** Report not-capable if the probe slice stays outstanding longer than this. Default 30s. */
  timeoutMs?: number
}

/** A capability probe's verdict: `ok`, plus *why* it failed (for logs + metrics) when it didn't. */
export interface ProbeResult {
  ok: boolean
  cause?: SourceErrorInfo
  /**
   * The source could not answer, which says nothing about what it can serve: a rate limit or a
   * failing gateway. It counts as a liveness failure, not as incapability.
   */
  transient?: boolean
}

type ProbeSettings = CapabilityProbeOptions & {
  /** The stream's own options, so a forced commitment is probed as the stream will read it. */
  streamOptions?: PortalBlockStreamOptions
}

const DEFAULT_TIMEOUT_MS = 30_000

/** Pauses before each retry of a slice that failed transiently. */
const TRANSIENT_RETRY_DELAYS_MS = [1000, 5000]

/**
 * A generic capability probe: it reads a one-block slice of the full query at the pipe's position.
 * This catches a source that is reachable but cannot serve the data, for example an RPC node without
 * the trace API or with pruned state. A fork counts as capable: the source served data.
 */
export function makeCapabilityProbe(
  client: BlockStreamClient,
  query: PortalQuery,
  settings: ProbeSettings = {},
): (atCursor?: BlockCursor, signal?: AbortSignal) => Promise<ProbeResult> {
  const timeoutMs = settings.timeoutMs ?? DEFAULT_TIMEOUT_MS

  return async (atCursor?: BlockCursor, signal?: AbortSignal): Promise<ProbeResult> => {
    // At the last delivered block, never past it: `atCursor + 1` parks the slice at the tip, where
    // an RPC source re-fetches its head every ~100ms.
    const from = atCursor ? atCursor.number : query.fromBlock
    // No `parentBlockHash`: a probe that faults on a reorg would misreport it as incapability.
    const probeQuery = { ...query, fromBlock: from, toBlock: from, parentBlockHash: undefined }
    const sliceOptions = withSignal(settings.streamOptions, signal)
    const abort = sliceOptions?.request?.abort

    const readSlice = async (): Promise<ProbeResult> => {
      const iterator = client.getStream(probeQuery as never, sliceOptions)[Symbol.asyncIterator]()
      try {
        await withTimeout(iterator.next(), timeoutMs, () => new Error(`probe timed out after ${timeoutMs}ms`))

        return { ok: true }
      } catch (e) {
        if (isForkException(e)) {
          return { ok: true }
        }

        return { ok: false, cause: classifyError('capability', e), transient: isTransientError(e) }
      } finally {
        safeReturn(iterator)
      }
    }

    // An RPC source sends its first request before it reads the signal.
    if (abort?.aborted) {
      return { ok: false, cause: classifyError('capability', abort.reason), transient: true }
    }

    let result = await readSlice()
    for (const pause of TRANSIENT_RETRY_DELAYS_MS) {
      if (!result.transient) {
        break
      }

      await abortableSleep(pause, abort)
      if (abort?.aborted) {
        break
      }

      result = await readSlice()
    }

    return result
  }
}

/** The stream's options, with a request that also aborts on `signal`. */
function withSignal(
  options: PortalBlockStreamOptions | undefined,
  signal: AbortSignal | undefined,
): PortalBlockStreamOptions | undefined {
  if (!signal) {
    return options
  }

  const own = options?.request?.abort
  const abort = own ? AbortSignal.any([own, signal]) : signal

  return { ...options, request: { ...options?.request, abort } }
}
