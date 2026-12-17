import { BlockStreamClient, PortalBlockStreamOptions, PortalQuery, isForkException } from '~/portal-client/index.js'

import { BlockCursor } from '../types.js'
import { abortableSleep, safeReturn, unlessAborted } from './async.js'
import { SourceErrorInfo, classifyError, isTransientError } from './diagnostics.js'

export interface CapabilityProbeOptions {
  /** Report not-capable if the probe slice stays outstanding longer than this. Default 30s. */
  timeoutMs?: number
}

/** A capability probe's verdict: `ok`, plus *why* it failed (for logs + metrics) when it didn't. */
export interface ProbeResult {
  ok: boolean
  /**
   * `check: 'liveness'` when the source could not answer, for example a rate limit or a failing
   * gateway: that says nothing about what it can serve. The next probe then waits the cooldown.
   */
  cause?: SourceErrorInfo
}

/**
 * Confirms a source can serve the query at `atCursor`. `signal` ends when the verdict counts for
 * nothing: with the stream, or when the stream's request aborts.
 */
export type Probe = (atCursor?: BlockCursor, signal?: AbortSignal) => Promise<ProbeResult>

type ProbeSettings = CapabilityProbeOptions & {
  /** The stream's own options, so a forced commitment is probed as the stream will read it. */
  streamOptions?: PortalBlockStreamOptions
}

const DEFAULT_TIMEOUT_MS = 30_000

/** Pauses before each retry of a slice the source could not answer. */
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
): Probe {
  const timeoutMs = settings.timeoutMs ?? DEFAULT_TIMEOUT_MS

  return async (atCursor?: BlockCursor, signal?: AbortSignal): Promise<ProbeResult> => {
    // The fallback keeps `atCursor` below the source's head: a slice parked at the tip makes an RPC
    // source re-fetch its head every ~100ms.
    const from = atCursor ? atCursor.number : query.fromBlock
    // No `parentBlockHash`: a probe that faults on a reorg would misreport it as incapability.
    const probeQuery = { ...query, fromBlock: from, toBlock: from, parentBlockHash: undefined }

    // The time-box covers the retries and their pauses too (WP-65). Its end also aborts the slice
    // request: a source whose `return()` waits for the read in flight would poll on.
    const deadline = Date.now() + timeoutMs
    const expired = new AbortController()
    const timer = setTimeout(() => expired.abort(new Error(`probe timed out after ${timeoutMs}ms`)), timeoutMs)
    const own = signal ?? settings.streamOptions?.request?.abort
    const ends = own ? AbortSignal.any([own, expired.signal]) : expired.signal
    const sliceOptions = { ...settings.streamOptions, request: { ...settings.streamOptions?.request, abort: ends } }

    // A timeout is no transient failure; a probe stopped with its stream counts for nothing.
    const ended = (): ProbeResult => ({ ok: false, cause: probeFailureCause(ends.reason, !expired.signal.aborted) })

    const readSlice = async (): Promise<ProbeResult> => {
      let iterator: AsyncIterator<unknown> | undefined
      try {
        iterator = client.getStream(probeQuery as never, sliceOptions)[Symbol.asyncIterator]()
        await unlessAborted(iterator.next(), ends)
        // A source can end its read early on the signal, as if it served the slice.
        if (ends.aborted) {
          return ended()
        }

        return { ok: true }
      } catch (e) {
        if (ends.aborted) {
          return ended()
        }

        if (isForkException(e)) {
          return { ok: true }
        }

        return { ok: false, cause: probeFailureCause(e) }
      } finally {
        if (iterator) {
          safeReturn(iterator)
        }
      }
    }

    try {
      // An RPC source sends its first request before it reads the signal.
      if (ends.aborted) {
        return ended()
      }

      let result = await readSlice()
      for (const pause of TRANSIENT_RETRY_DELAYS_MS) {
        const couldNotAnswer = result.cause?.check === 'liveness'
        const pauseFits = Date.now() + pause < deadline
        if (!couldNotAnswer || !pauseFits) {
          break
        }

        await abortableSleep(pause, ends)
        // A timer can fire late.
        const pastDeadline = Date.now() >= deadline
        if (ends.aborted || pastDeadline) {
          break
        }

        result = await readSlice()
      }

      return result
    } finally {
      clearTimeout(timer)
    }
  }
}

/** A source that could not answer failed liveness, not capability: it tells nothing about what it can serve. */
export function probeFailureCause(err: unknown, transient = isTransientError(err)): SourceErrorInfo {
  return classifyError(transient ? 'liveness' : 'capability', err)
}
