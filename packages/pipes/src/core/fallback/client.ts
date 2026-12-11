import { nonNullable } from '~/internal/array.js'
import { ApiDataset, BlockRef, PortalRequestOptions } from '~/portal-client/client.js'
import {
  BlockStreamClient,
  GetBlock,
  PortalBlockStream,
  PortalBlockStreamOptions,
  Query,
  StreamData,
  isForkException,
} from '~/portal-client/index.js'

import { Logger, defaultLogger } from '../logger.js'
import { cursorFromHeader } from '../portal-source.js'
import { BlockCursor } from '../types.js'
import { abortableSleep, delay, safeReturn, withTimeout } from './async.js'
import { ProbeResult, makeCapabilityProbe } from './capability.js'
import { SourceErrorInfo, capabilityFailure, classifyError, freshnessFailure } from './diagnostics.js'
import {
  AllSourcesDownError,
  FallbackDetectionOptions,
  FallbackHealth,
  ResolvedFallbackDetection,
  SourceHealth,
  resolveFallbackDetection,
} from './health.js'
import { LagInput, isLagging, needsActiveClaim } from './lag.js'
import { PaceAssessment, PaceReport, PaceVerdict, describePace } from './pace.js'
import { ReclaimBackoff } from './reclaim.js'
import { StarvationWindow, WindowJudgement, WindowPoint } from './starvation.js'
import {
  DEFAULT_MAX_RECLAIM_BACKOFF_MS,
  DEFAULT_RECLAIM_BACKOFF_MS,
  FallbackCommand,
  FallbackEvent,
  FallbackStrategy,
  FallbackStrategyOptions,
  SourceSnapshot,
  fallbackStrategy,
  fresherSourceAhead,
} from './strategy.js'

/** One ranked underlying source: any {@link BlockStreamClient} plus its display name. */
export interface FallbackClientSource {
  name: string
  client: BlockStreamClient
  /**
   * Custom capability probe for this source, replacing the generic one built from the stream's
   * query. It should confirm the source can serve the configured data at `atCursor` and
   * resolve not-`ok` (with a cause) when it cannot. `signal` ends with the stream or when its read
   * is aborted: the verdict then counts for nothing, so a probe should stop sending requests.
   */
  probeCapability?: (atCursor?: BlockCursor, signal?: AbortSignal) => Promise<ProbeResult>
}

export interface FallbackClientOptions {
  /** Underlying sources in preference order — index 0 is the primary. */
  sources: FallbackClientSource[]
  /** How failure and recovery are detected. See {@link FallbackDetectionOptions}. */
  detection?: FallbackDetectionOptions
  /** What to do about the detected state. See {@link FallbackStrategyOptions}. */
  strategy?: FallbackStrategyOptions
  logger?: Logger
}

/** A structured snapshot of the fallback's observable state, for a metrics surface. */
export interface FallbackMetrics {
  activeIndex: number | undefined
  switchCount: number
  /**
   * Delivery lag: the others' best head minus the last delivered block; a slow consumer adds to it.
   * Absent, not zero, when unknown: "0 blocks behind" for "we cannot tell" misleads a dashboard.
   */
  lag: number | undefined
  /** Source lag: the others' best head minus the active source's head. The lag failover uses it. */
  sourceLag: number | undefined
  /** The active source's unproductive wait in ms (DEF-69). */
  staleness: number
  chainHead: number | undefined
  /** Set when every source is stuck at the same head (no fresher alternative to switch to). */
  chainStalled: boolean
  sources: {
    name: string
    health: FallbackHealth
    active: boolean
    cause?: SourceErrorInfo
    servedHeight?: number
    claimedHeight?: number
  }[]
  /** The last judged pace window (WP-71); absent near the tip. */
  pace: PaceReport | undefined
}

/** Blocks of ordinary ingestion jitter tolerated when `maxLagBlocks` is disabled (see `#isBehind`). */
const DEFAULT_BEHIND_ALLOWANCE = 10

type Probe = (atCursor?: BlockCursor, signal?: AbortSignal) => Promise<ProbeResult>

/** One source's probe state for the stream in flight: a probe is built from that stream's query. */
type SourceRun = {
  probe: Probe | undefined
  /** A probe is in flight; one source never has two. */
  probing: boolean
  /** Throttles the full-query standby probe. */
  nextProbeAt: number
}

/**
 * A head poll, with the clock, the pipe position and the forced commitment it was sampled at. `at`
 * starts the cache TTL; `askedAt` is when the request went out, which a late answer keeps.
 */
type HeadSample = {
  value: number | undefined
  at: number
  askedAt: number
  cursorAt?: number
  finalized: true | undefined
}

/** One configured source: everything but `run` outlives a stream. */
type Source = {
  readonly index: number
  readonly name: string
  readonly client: BlockStreamClient
  readonly probeCapability?: Probe
  readonly health: SourceHealth
  readonly reclaim: ReclaimBackoff
  head: HeadSample | undefined
  /** The last head the source answered with: a failed poll replaces `head`, not this. */
  answeredHead: number | undefined
  served: number | undefined
  /**
   * Head requests out, possibly for a poll that timed out: a timeout stops the wait, not the
   * request. A poll that finds one out sends none and records nothing. A count, not a flag: the
   * startup lookup can send a second request before the first settles.
   */
  headsInFlight: number
  /**
   * Left for not making progress: it must be level with the pipe before it is driven again
   * (ADR-25 §4). It outlives the stream, so a stream restarted after a fork does not select an
   * exhausted finalized-only source straight back into the stall.
   */
  leftUnproductive: boolean
  run: SourceRun
}

/**
 * The state of the stream in flight. Each stream starts from a fresh one: the tip latch must arm
 * again, and a probe that outlives its stream must not rule on the next one.
 */
type StreamRun = {
  /** `true` when the consumer forces finalized blocks; a consumer only raises a commitment (INV-63). */
  finalized: true | undefined
  sourceOptions: PortalBlockStreamOptions | undefined
  /** The last block delivered to the pipe: the resume point of any switch. */
  cursor: BlockCursor | undefined
  /** The block the stream resumes after: the pipe's position before this stream delivers a block. */
  resumedAfter: number | undefined
  /** The active source's unproductive wait before the request in flight (DEF-69, ADR-25 §3). */
  unproductiveMs: number
  /** When the request in flight went out; unset while none is on the stall clock. */
  requestSince: number | undefined
  /** The independent head at the last boundary, and the cursor it was measured against. */
  reference: { head: number | undefined; cursor: number | undefined } | undefined
  /**
   * When the outage began: the first select with no eligible source. Only a delivered batch ends it,
   * so a source back from cooldown that fails again does not restart the all-down timeout (LIV-64).
   */
  allDownSince: number | undefined
  /**
   * Sources failed while driven since the last batch. Selection passes over them until every other
   * source was tried: a failure slower than `cooldownMs`, such as a timeout, lets the first one cool
   * down while the next one fails, and selection would go back and forth between the two.
   */
  exhausted: Set<Source>
  /** Aborts when the stream ends, so work started for it, such as a probe, stops. */
  ended: AbortController
  /** Aborts when the stream ends or its consumer aborts the read: a probe verdict then counts for nothing. */
  stopped: AbortSignal
  starvation: Starvation | undefined
  /** A window on this read found the active source fast enough. */
  paceShown: boolean
  pace: PaceReport | undefined
}

/** The heads that the other sources answered in this boundary; `head` is the best, from `by`. */
type Reference = { head: number; by: Source; heads: ReadonlyMap<Source, number> }

/**
 * A pace window, with the source whose heads measure the chain's growth over it: the best head
 * at each end can come from two sources at different heights.
 */
type Starvation = { window: StarvationWindow; by: Source }

type SlowWindow = { judgement: WindowJudgement; reference: Reference }

type Boundary = { event: Extract<FallbackEvent, { type: 'batch' }>; slow?: SlowWindow }

type BoundaryInput = LagInput & { askedAt: number }

type BatchTiming = { empty: boolean; waitedMs: number; consumerMs: number }

type HeadRole = 'standby' | 'active'

/** How a read of one source ended while the stream goes on. */
type Handoff = { type: 'fail'; cause: SourceErrorInfo } | { type: 'use'; source: Source }

/** The stall-aware fetch: a batch, a source error, or a failover decided mid-request. */
type Fetched = IteratorResult<StreamData<any>> | { error: unknown } | { failover: SourceErrorInfo }

function idleRun(probe?: Probe): SourceRun {
  return { probe, probing: false, nextProbeAt: 0 }
}

/**
 * A {@link BlockStreamClient} over an ordered list of them: it drives one source at a time and,
 * when that source fails or falls behind, resumes another from the last delivered block (spec/16).
 * One stream at a time (INV-65): the freshness state describes the stream in flight.
 *
 * A source *claims* a head, which is not verified, and *serves* the blocks it delivers. The lag
 * failover compares claims (`lag.ts`); the pace check compares served blocks with time (`pace.ts`).
 */
export class FallbackClient implements BlockStreamClient {
  readonly #sources: Source[]
  readonly #detection: ResolvedFallbackDetection
  readonly #strategy: FallbackStrategy
  readonly #reclaims: boolean
  readonly #logger: Logger
  readonly finalized: boolean

  #active: Source | undefined
  /** The last source driven: survives the all-down gap, so a resume on the same source is no switch. */
  #lastActive: Source | undefined
  #switchCount = 0
  /** The stream in flight. Every method below `getStream` runs inside one. */
  #current: StreamRun | undefined

  constructor(options: FallbackClientOptions) {
    if (options.sources.length === 0) {
      throw new Error('FallbackClient requires at least one source')
    }
    // One hot source is enough to make a fork reachable, so the list is finalized only if every
    // source is (ADR-25 §2).
    this.finalized = options.sources.every((s) => s.client.finalized)

    this.#detection = resolveFallbackDetection(options.detection)
    this.#strategy = fallbackStrategy(options.strategy)
    this.#reclaims = (options.strategy?.preferPrimary ?? 'eager') === 'eager'
    this.#logger = options.logger ?? defaultLogger({ id: 'fallback' })

    const reclaimBackoffMs = options.strategy?.reclaimBackoffMs ?? DEFAULT_RECLAIM_BACKOFF_MS
    const maxReclaimBackoffMs = options.strategy?.maxReclaimBackoffMs ?? DEFAULT_MAX_RECLAIM_BACKOFF_MS
    const probed = (s: FallbackClientSource) => s.probeCapability != null || this.#detection.capabilityProbe !== false
    this.#sources = options.sources.map((s, index) => ({
      index,
      name: s.name,
      client: s.client,
      probeCapability: s.probeCapability,
      health: new SourceHealth(this.#detection, probed(s)),
      reclaim: new ReclaimBackoff(reclaimBackoffMs, maxReclaimBackoffMs),
      head: undefined,
      answeredHead: undefined,
      served: undefined,
      headsInFlight: 0,
      leftUnproductive: false,
      run: idleRun(),
    }))
  }

  getUrl(): string {
    return (this.#active ?? this.#lastActive ?? this.#sources[0]).client.getUrl()
  }

  /** First source that can answer — so a portal's metadata wins over an RPC client's synthetic one. */
  getMetadata(options?: PortalRequestOptions): Promise<ApiDataset> {
    return this.#firstAnswer((client) => client.getMetadata(options))
  }

  /**
   * The highest head any source reports. It throws when no source answers: resolving
   * `from: 'latest'` runs through here, and `undefined` would resolve to block 0 (WP-69).
   *
   * The first answer has no time limit, because a cold start can take seconds on every source.
   * After it, the other sources get `headPollTimeoutMs`, so one hung endpoint cannot block startup.
   */
  async getHead(options?: PortalRequestOptions & { finalized?: boolean }): Promise<BlockRef | undefined> {
    // Each lookup is the source's head request in flight, so a poll does not send a second one.
    const polls = this.#sources.map((s) => this.#trackHead(s, s.client.getHead(options)))
    const heads: (PromiseSettledResult<BlockRef | undefined> | undefined)[] = polls.map(() => undefined)
    const allSettled = Promise.all(
      polls.map((poll, i) =>
        poll.then(
          (value) => {
            heads[i] = { status: 'fulfilled', value }
          },
          (reason) => {
            heads[i] = { status: 'rejected', reason }
          },
        ),
      ),
    )

    // Wait for the first answer (or for every poll to fail), then give the rest a grace window.
    await Promise.any(polls).catch(() => allSettled)
    await this.#headWithTimeout(allSettled).catch(() => {})

    let best: BlockRef | undefined
    let answered = false
    for (const h of heads) {
      if (h?.status !== 'fulfilled') {
        continue
      }

      answered = true
      if (h.value && (!best || h.value.number > best.number)) {
        best = h.value
      }
    }

    if (!answered) {
      throw new AggregateError(
        heads.map((h) => (h?.status === 'rejected' ? h.reason : undefined)).filter(Boolean),
        'no fallback source could report a chain head',
      )
    }

    return best
  }

  /** First source that can resolve it (an RPC-backed client typically cannot; a portal can). */
  resolveTimestamp(seconds: number, options?: PortalRequestOptions): Promise<number> {
    return this.#firstAnswer((client) => client.resolveTimestamp(seconds, options))
  }

  async #firstAnswer<T>(ask: (client: BlockStreamClient) => Promise<T>): Promise<T> {
    let lastError: unknown
    for (const s of this.#sources) {
      try {
        return await ask(s.client)
      } catch (e) {
        lastError = e
      }
    }

    throw lastError
  }

  getStream<Q extends Query>(query: Q, options?: PortalBlockStreamOptions): PortalBlockStream<GetBlock<Q>> {
    return this.#run(query, options)
  }

  /** The supervisor: switches sources internally; only `ForkException` (and completion) escape. */
  async *#run<Q extends Query>(query: Q, options?: PortalBlockStreamOptions): AsyncGenerator<StreamData<GetBlock<Q>>> {
    if (this.#current) {
      throw new Error(
        'FallbackClient drives one stream at a time: its freshness state and gauges describe the ' +
          'stream in flight. Build a separate client (or `evmStream`) per concurrent stream.',
      )
    }

    this.#current = this.#startRun(query, options)
    try {
      yield* this.#drive(query, options?.request?.abort)
    } finally {
      // A probe still out now answers for no stream (OB-60).
      this.#current?.ended.abort()
      this.#current = undefined
      this.#active = undefined
    }
  }

  #startRun(query: Query, options: PortalBlockStreamOptions | undefined): StreamRun {
    // `PortalStream` forwards `false` for a mixed list, and a source lets that option win over its
    // own config: forwarded as is, it would put a finalized-only source on the hot stream (INV-63).
    const finalized = options?.finalized === true ? true : undefined
    const sourceOptions = options == null ? undefined : { ...options, finalized }

    const probeOptions = this.#detection.capabilityProbe
    for (const source of this.#sources) {
      let probe = source.probeCapability
      if (!probe && probeOptions !== false) {
        const tuning = probeOptions === true ? undefined : probeOptions
        probe = makeCapabilityProbe(source.client, query, { ...tuning, streamOptions: sourceOptions })
      }

      source.run = idleRun(probe)
      source.served = undefined
      // A head depends on the forced commitment: one sampled under another means nothing here.
      if (source.head?.finalized !== finalized) {
        source.head = undefined
        source.answeredHead = undefined
      }
    }

    const fromBlock = query.fromBlock ?? 0
    const ended = new AbortController()
    const abort = options?.request?.abort

    return {
      finalized,
      sourceOptions,
      cursor: undefined,
      resumedAfter: fromBlock > 0 ? fromBlock - 1 : undefined,
      unproductiveMs: 0,
      requestSince: undefined,
      reference: undefined,
      allDownSince: undefined,
      exhausted: new Set(),
      ended,
      stopped: abort ? AbortSignal.any([ended.signal, abort]) : ended.signal,
      starvation: undefined,
      paceShown: false,
      pace: undefined,
    }
  }

  async *#drive<Q extends Query>(query: Q, abort: AbortSignal | undefined): AsyncGenerator<StreamData<GetBlock<Q>>> {
    let forced: Source | undefined

    while (true) {
      // Sources end their streams quietly on abort; without this check that end would look like a
      // fault and the supervisor would re-drive another source.
      if (abort?.aborted) {
        return
      }

      const active = forced ?? (await this.#selectSource(abort))
      if (active === undefined) {
        return
      }

      forced = undefined
      this.#setActive(active)

      const handoff = yield* this.#readSource(active, query, abort)
      if (handoff === undefined) {
        return
      }

      if (handoff.type === 'use') {
        forced = handoff.source
        continue
      }

      this.#current!.exhausted.add(active)
      this.#failSource(active, handoff.cause)
    }
  }

  /** Reads the active source from just after the cursor. No handoff ends the stream; a fork throws. */
  async *#readSource<Q extends Query>(
    active: Source,
    query: Q,
    abort: AbortSignal | undefined,
  ): AsyncGenerator<StreamData<GetBlock<Q>>, Handoff | undefined> {
    const run = this.#current!

    const q: Query = { ...query }
    if (run.cursor) {
      q.fromBlock = run.cursor.number + 1
      q.parentBlockHash = run.cursor.hash
    }

    let iterator: AsyncIterator<StreamData<any>>
    try {
      iterator = active.client.getStream(q, run.sourceOptions)[Symbol.asyncIterator]()
    } catch (e) {
      return this.#asFault(e, abort)
    }

    try {
      while (true) {
        const asked = this.#detection.clock()
        const next = await this.#nextWithStallTicks(iterator, active)
        const waitedMs = this.#detection.clock() - asked
        if ('error' in next) {
          return this.#asFault(next.error, abort)
        }
        if ('failover' in next) {
          return { type: 'fail', cause: next.failover }
        }
        if (next.done) {
          return undefined
        }

        const batch = next.value

        // The standby probe never runs for the active source, so without this a cold-start primary
        // would never leave `unknown`.
        active.health.onServed()
        run.allDownSince = undefined

        if (batch.blocks.length > 0) {
          try {
            run.cursor = cursorFromHeader(batch.blocks[batch.blocks.length - 1])
          } catch (e) {
            // A malformed batch is the source's fault: resume before it on another source.
            return this.#asFault(e, abort)
          }

          active.served = run.cursor.number
          // Only progress ends the round: an empty batch is an answer, not progress (DEF-69).
          run.exhausted.clear()
        }

        const handedOver = this.#detection.clock()
        yield batch as StreamData<GetBlock<Q>>
        const consumerMs = this.#detection.clock() - handedOver

        const timing: BatchTiming = { empty: batch.blocks.length === 0, waitedMs, consumerMs }
        const boundary = await this.#observeBoundary(active, timing)
        const command = this.#decide(boundary.event)
        if (command.action === 'use' && command.index !== active.index) {
          return { type: 'use', source: this.#sources[command.index] }
        }
        if (command.action === 'failover') {
          return { type: 'fail', cause: this.#boundaryFailoverCause(active, command, boundary.slow) }
        }
        if (boundary.slow) {
          this.#keepTooSlow(active, boundary.slow)
        }
      }
    } finally {
      safeReturn(iterator)
    }
  }

  /** A source error as a handoff. A fork is not a source fault (INV-62), and after an abort nothing is. */
  #asFault(error: unknown, abort: AbortSignal | undefined): Handoff | undefined {
    if (isForkException(error)) {
      throw error
    }
    if (abort?.aborted) {
      return undefined
    }

    return { type: 'fail', cause: classifyError('stream', error) }
  }

  /**
   * The *behind* verdict: taking this source over would only stall the pipe again. Why the source
   * was left selects the check (ADR-25 §4). The jitter allowance is `maxLagBlocks`, and its default
   * still applies when lag failover is off.
   */
  #isBehind(source: Source): boolean {
    const sample = source.head
    // Head and cursor are compared as sampled at the same instant: against the live cursor, a head
    // cached for `headTtlMs` reads as behind by everything the chain produced since. With no such
    // sample, a source left for not progressing has not shown it is level again; one left for a
    // fault gets the benefit of the doubt.
    if (sample?.cursorAt == null) {
      return source.leftUnproductive
    }

    const head = sample.value
    // Dropped for not making progress: it must be level with the pipe again, or the pipe would
    // stall, fail over and crawl back in a loop. Ahead of a tip-following source is a bar nothing clears.
    if (source.leftUnproductive) {
      return head == null || head < sample.cursorAt
    }

    // Dropped for a fault: only a structural gap disqualifies it, never ordinary ingestion jitter.
    const allowance = this.#detection.maxLagBlocks ?? DEFAULT_BEHIND_ALLOWANCE

    return head != null && head + allowance < sample.cursorAt
  }

  /** The active source's unproductive wait, the request in flight included. */
  #staleness(): number {
    const run = this.#current
    if (!run || !this.#active) {
      return 0
    }

    const outstandingMs = run.requestSince === undefined ? 0 : this.#detection.clock() - run.requestSince

    return run.unproductiveMs + outstandingMs
  }

  #isStale(): boolean {
    const max = this.#detection.maxStalenessMs

    return max != null && this.#staleness() > max
  }

  #decide(event: FallbackEvent, allDownMs?: number): FallbackCommand {
    return this.#strategy({
      event,
      activeIndex: this.#active?.index,
      sources: this.#snapshot(),
      cursor: this.#current!.cursor,
      allDownMs,
    })
  }

  #snapshot(): SourceSnapshot[] {
    const exhausted = this.#current?.exhausted
    const now = this.#detection.clock()

    return this.#sources.map((s) => ({
      index: s.index,
      health: s.health.state,
      active: s === this.#active,
      head: s.head?.value,
      behind: this.#isBehind(s),
      exhausted: exhausted?.has(s) ?? false,
      keptAway: s.reclaim.keptAway(now),
      supplyRate: s.reclaim.supplyRate,
    }))
  }

  /** Pick the source to drive, waiting out an all-down gap. `undefined` when `abort` fires. */
  async #selectSource(abort: AbortSignal | undefined): Promise<Source | undefined> {
    const run = this.#current!

    while (true) {
      if (abort?.aborted) {
        this.#active = undefined

        return undefined
      }

      const eligible = this.#sources.some((s) => s.health.state !== 'unhealthy')
      if (!eligible) {
        run.allDownSince ??= this.#detection.clock()
      }

      const allDownMs = run.allDownSince !== undefined ? this.#detection.clock() - run.allDownSince : undefined
      const command = this.#decide({ type: 'select' }, allDownMs)

      if (command.action === 'use') {
        const source = this.#sources[command.index]
        // Every eligible source failed in this round: the next round starts with this one.
        if (run.exhausted.has(source)) {
          run.exhausted.clear()
        }

        return source
      }

      this.#active = undefined
      if (command.action === 'abort') {
        throw new AllSourcesDownError()
      }

      await abortableSleep(this.#detection.allDownPollMs, abort)
    }
  }

  async #observeBoundary(active: Source, timing: BatchTiming): Promise<Boundary> {
    const run = this.#current!
    const maxLag = this.#detection.maxLagBlocks
    const stale = this.#isStale()

    // Poll standbys only when something reads the heads (WP-63): at tip pace the batch cadence
    // outruns `headTtlMs`, so this gate, not the cache, bounds the standby traffic.
    const canReclaim = this.#reclaims && active.index > 0
    const wantHeads = maxLag != null || stale || canReclaim
    const askedAt = this.#detection.clock()
    const others = wantHeads ? await this.#chainHeadOthers(active) : undefined

    // A boundary can come before any block was delivered (a portal answers 204 with an empty
    // batch), so the cursor may be unset: the lag is then not computable rather than measured from -1.
    run.reference = { head: others, cursor: run.cursor?.number }

    if (maxLag == null) {
      return { event: { type: 'batch', lagging: false, stale } }
    }

    const input: BoundaryInput = { others, frontier: this.#frontier(), maxLag, askedAt }
    const claim = await this.#activeClaim(active, input, timing.empty)
    const lagging = isLagging({ ...input, activeClaim: claim.value })
    if (lagging) {
      return { event: { type: 'batch', lagging: true, stale } }
    }

    // The pipe reads nothing while it waits for the active head: that is source time too.
    const sourceWaitMs = timing.waitedMs + claim.waitedMs
    const slow = await this.#advancePace(active, input, { ...timing, waitedMs: sourceWaitMs })
    const tooSlow = slow ? { supplyRate: slow.judgement.supplyRate } : undefined

    return { event: { type: 'batch', lagging: false, stale, tooSlow }, slow }
  }

  #frontier(): number {
    const run = this.#current!

    return run.cursor?.number ?? run.resumedAfter ?? -1
  }

  /** The active head, only as much as `isLagging` needs, and the time the boundary waited for it. */
  async #activeClaim(
    active: Source,
    input: BoundaryInput,
    emptyBatch: boolean,
  ): Promise<{ value: number | undefined; waitedMs: number }> {
    if (!needsActiveClaim(input)) {
      return { value: undefined, waitedMs: 0 }
    }

    // A head does not go back by more than a fork, so an old answer still shows a backlog. An empty
    // batch can mean that the source went back: refresh in the background.
    const known = active.answeredHead
    if (known != null && known - input.frontier > input.maxLag) {
      if (emptyBatch) {
        void this.#getCachedHead(active, 'active')
      }

      return { value: known, waitedMs: 0 }
    }

    // An unknown head decides nothing: do not wait for one more failure.
    const failedLast = active.head != null && active.head.value == null
    if (known == null && failedLast) {
      void this.#getCachedHead(active, 'active')

      return { value: undefined, waitedMs: 0 }
    }

    const asked = this.#detection.clock()
    let value = await this.#getCachedHead(active, 'active')

    // A cached active head can be older than the reference. Read it again before a failover.
    if (isLagging({ ...input, activeClaim: value })) {
      value = await this.#getCachedHead(active, 'active', input.askedAt)
    }

    return { value, waitedMs: this.#detection.clock() - asked }
  }

  /**
   * The pace check (WP-71). Returns a window found too slow, for the strategy. To open, judge or
   * close a window, the lag must use heads requested in this boundary: cached heads distort it.
   */
  async #advancePace(active: Source, input: BoundaryInput, timing: BatchTiming): Promise<SlowWindow | undefined> {
    const run = this.#current!
    const { others, frontier, maxLag } = input
    const maxWaitMs = this.#detection.paceWindowMs
    if (maxWaitMs == null) {
      return undefined
    }

    // A cached head only reads lower, so "behind" needs no fresh heads, and "caught up" does.
    const behind = others != null && others - frontier > maxLag
    const starvation = run.starvation
    if (starvation == null && !behind) {
      return undefined
    }

    starvation?.window.add(timing.waitedMs, timing.consumerMs)
    const due = starvation?.window.due(maxWaitMs) ?? false
    if (starvation != null && behind && !due) {
      return undefined
    }

    // No fresh head shows neither a catch-up nor the chain's growth: judge at a later boundary.
    const reference = await this.#freshReference(active, input.askedAt)
    if (reference == null) {
      return undefined
    }

    if (reference.head - this.#frontier() <= maxLag) {
      run.starvation = undefined
      run.pace = undefined

      return undefined
    }

    if (starvation == null) {
      this.#openWindow(reference, 0)

      return undefined
    }

    if (!due) {
      return undefined
    }

    // The source that opened the window must answer, and stay within `maxLag` of the best head: a
    // frozen or falling-behind source shows too little growth, and would pass a slow one.
    const growthHead = reference.heads.get(starvation.by)
    const comparable = growthHead != null && reference.head - growthHead <= maxLag
    if (!comparable) {
      this.#openWindow(reference, starvation.window.slowMs)

      return undefined
    }

    return this.#judgeWindow(active, starvation.window, { reference, growthHead })
  }

  /** The best standby head requested since `since`. */
  async #freshReference(active: Source, since: number): Promise<Reference | undefined> {
    const run = this.#current!
    const heads = await this.#standbyHeads(active, since)

    let best: { head: number; by: Source } | undefined
    for (const [by, head] of heads) {
      if (best == null || head > best.head) {
        best = { head, by }
      }
    }
    if (best == null) {
      return undefined
    }

    run.reference = { head: best.head, cursor: run.cursor?.number }

    return { ...best, heads }
  }

  #openWindow(reference: Reference, slowMs: number): void {
    const start = { at: this.#detection.clock(), frontier: this.#frontier(), reference: reference.head }
    this.#current!.starvation = { window: new StarvationWindow(start, slowMs), by: reference.by }
  }

  #judgeWindow(
    active: Source,
    window: StarvationWindow,
    { reference, growthHead }: { reference: Reference; growthHead: number },
  ): SlowWindow | undefined {
    const run = this.#current!
    const end: WindowPoint = { at: this.#detection.clock(), frontier: this.#frontier(), reference: growthHead }
    const judgement = window.judge(end, {
      headroom: this.#detection.consumerHeadroom,
      slowdownGraceMs: this.#detection.slowdownGraceMs,
      paceShown: run.paceShown,
    })

    if (judgement.outcome === 'passed') {
      run.paceShown = true
      this.#openWindow(reference, 0)
      const verdict = judgement.pace.consumerTooSlow ? 'consumer_too_slow' : 'keeping_up'
      this.#reportPace(active, judgement.pace, verdict)

      return undefined
    }

    active.reclaim.foundSlow(window.start.at, end.at)

    if (judgement.outcome === 'slowdown') {
      this.#openWindow(reference, judgement.slowMs)
      this.#reportPace(active, judgement.pace, 'slowdown_allowed')

      return undefined
    }

    return { judgement, reference }
  }

  #keepTooSlow(active: Source, slow: SlowWindow): void {
    this.#openWindow(slow.reference, slow.judgement.slowMs)
    this.#reportPace(active, slow.judgement.pace, 'no_better_source')
  }

  /** A failover is logged by `#failSource`. */
  #reportPace(active: Source, pace: PaceAssessment, verdict: PaceVerdict): void {
    this.#current!.pace = { verdict, shortfall: pace.shortfall, rates: pace.rates }

    const name = active.name
    const fields = { source: name, verdict, shortfall: pace.shortfall, rates: pace.rates }
    const what = describePace(pace)
    switch (verdict) {
      case 'keeping_up':
        this.#logger.debug(fields, `fallback source "${name}": ${what}`)
        break
      case 'consumer_too_slow':
        this.#logger.warn(fields, `fallback source "${name}" kept: ${what}`)
        break
      case 'slowdown_allowed':
        this.#logger.info(fields, `fallback source "${name}" kept within slowdownGraceMs: ${what}`)
        break
      case 'no_better_source':
        this.#logger.warn(fields, `fallback source "${name}" kept, every other source was slower: ${what}`)
        break
    }
  }

  #boundaryFailoverCause(
    active: Source,
    command: Extract<FallbackCommand, { action: 'failover' }>,
    slow: SlowWindow | undefined,
  ): SourceErrorInfo {
    if (command.verdict === 'stale') {
      return freshnessFailure('stream', 'stale', 'stopped making progress while a fresher source was ahead')
    }

    if (command.verdict === 'tooSlow' && slow) {
      return this.#paceFailure(active, slow, command.backTo)
    }

    return freshnessFailure(
      'stream',
      'lag',
      `fell behind the chain head by more than ${this.#detection.maxLagBlocks} blocks`,
    )
  }

  /** The pipe goes back to `backTo`, so its stay-away stops. */
  #paceFailure(active: Source, slow: SlowWindow, backTo: number | undefined): SourceErrorInfo {
    const run = this.#current!
    const now = this.#detection.clock()
    if (backTo !== undefined) {
      this.#sources[backTo].reclaim.release(now)
    }

    run.starvation = undefined
    const pace = slow.judgement.pace
    this.#reportPace(active, pace, 'failed_over')

    const keptAwayMs = active.reclaim.fail(slow.judgement.supplyRate, now)
    const detail = [
      `stayed more than ${this.#detection.maxLagBlocks} blocks behind the chain head, and over`,
      `${this.#detection.paceWindowMs}ms of waiting on it ${describePace(pace)}`,
    ]
    if (keptAwayMs > 0) {
      detail.push(`(not preferred again for ${keptAwayMs}ms)`)
    }

    return freshnessFailure('stream', pace.shortfall!, detail.join(' '))
  }

  /**
   * The highest head reported by the *other* eligible sources — an independent reference: a source
   * that stalls head and data together reads lag ≈ 0 against its own head. An `unhealthy` source
   * cannot define the tip.
   */
  async #chainHeadOthers(active: Source, since?: number): Promise<number | undefined> {
    const heads = await this.#standbyHeads(active, since)

    return heads.size ? Math.max(...heads.values()) : undefined
  }

  /** The known heads of the other eligible sources, by source. */
  async #standbyHeads(active: Source, since?: number): Promise<Map<Source, number>> {
    const polled = this.#sources.filter((s) => s !== active && s.health.state !== 'unhealthy')
    const heads = await Promise.all(polled.map((s) => this.#getCachedHead(s, 'standby', since)))

    const known = new Map<Source, number>()
    polled.forEach((source, i) => {
      const head = heads[i]
      if (head != null) {
        known.set(source, head)
      }
    })

    return known
  }

  /** A head poll, time-boxed by `headPollTimeoutMs` so a hung standby cannot stall the active source (FM-64). */
  #headWithTimeout<T>(p: Promise<T>): Promise<T> {
    const timeoutMs = this.#detection.headPollTimeoutMs

    return withTimeout(p, timeoutMs, () => new Error(`head poll timed out after ${timeoutMs}ms`))
  }

  /**
   * Poll a source's head, cached for `headTtlMs`, or since `since`. A standby's poll is its liveness
   * probe; the active source's stream is its own.
   */
  async #getCachedHead(source: Source, role: HeadRole, since?: number): Promise<number | undefined> {
    const run = this.#current!
    const now = this.#detection.clock()
    // Before its first block a restarted stream still holds the pipe's position: a sample with no
    // position would read an exhausted source as level with the pipe.
    const cursorAt = run.cursor?.number ?? run.resumedAfter

    const cached = source.head
    // For `since`, a standby's late answer counts from when it came: asking again would count one
    // more liveness failure. The active source is asked again: an old height can fail it over.
    const sampledAt = role === 'active' ? cached?.askedAt : cached?.at
    const reusable =
      since == null ? cached && now - cached.at < this.#detection.headTtlMs : sampledAt != null && sampledAt >= since
    if (cached && reusable) {
      return cached.value
    }

    // The request in flight answers for this poll too (`#recordLateHead`). It already counted as
    // a failure if it timed out, so this poll records nothing. A cached head older than `since`
    // is not an answer to this poll.
    if (source.headsInFlight > 0) {
      return since == null ? cached?.value : undefined
    }

    // Each source at its own commitment unless the stream forces one (WP-66).
    const headOptions = run.finalized != null ? { finalized: run.finalized } : undefined
    const request = this.#requestHead(source, headOptions)

    try {
      const value = await this.#headWithTimeout(request)
      // A background request can outlive its stream.
      if (this.#current !== run) {
        return value
      }

      source.head = { value, at: now, askedAt: now, cursorAt, finalized: run.finalized }
      if (value != null) {
        source.answeredHead = value
      }
      if (role === 'standby') {
        if (value != null) {
          source.health.onLivenessPass()
        }
        this.#maybeProbeCapability(source)
      }

      return value
    } catch (e) {
      if (this.#current !== run) {
        return undefined
      }

      const failed: HeadSample = { value: undefined, at: now, askedAt: now, cursorAt, finalized: run.finalized }
      source.head = failed
      this.#recordLateHead(source, request, failed)
      if (role === 'standby') {
        this.#failSource(source, classifyError('liveness', e))
      }

      return undefined
    }
  }

  /** The cheaper number-only poll when the client has it (WP-66). */
  #requestHead(source: Source, headOptions: { finalized: boolean } | undefined): Promise<number | undefined> {
    const client = source.client
    const request = (async () => {
      if (client.getHeight) {
        return client.getHeight(headOptions)
      }

      return (await client.getHead(headOptions))?.number
    })()

    return this.#trackHead(source, request)
  }

  #trackHead<T>(source: Source, request: Promise<T>): Promise<T> {
    source.headsInFlight++
    request.then(
      () => {
        source.headsInFlight--
      },
      () => {
        source.headsInFlight--
      },
    )

    return request
  }

  /**
   * An answer that arrives after its poll timed out replaces that poll's failure, unless a newer
   * sample replaced it first. A standby slower than `headPollTimeoutMs` would otherwise supply no
   * head at all. It proves no liveness: the poll already counted as a failure. It is cached from
   * when it came, and keeps the pipe position its request was sent at.
   */
  #recordLateHead(source: Source, request: Promise<number | undefined>, failed: HeadSample): void {
    request.then(
      (value) => {
        if (source.head !== failed) {
          return
        }

        source.head = { ...failed, value, at: this.#detection.clock() }
        if (value != null) {
          source.answeredHead = value
        }
      },
      () => {},
    )
  }

  /**
   * Fire a source's capability probe, so a probed standby can become `healthy` at all. It runs in
   * the background (a full query slice must not block the boundary), at most once per
   * `capabilityProbeIntervalMs`, and never twice at once for one source.
   */
  #maybeProbeCapability(source: Source): void {
    const run = this.#current!
    const sourceRun = source.run
    const probe = sourceRun.probe
    if (!probe || source.health.capabilityConfirmed || sourceRun.probing || run.stopped.aborted) {
      return
    }

    const now = this.#detection.clock()
    if (now < sourceRun.nextProbeAt) {
      return
    }

    sourceRun.nextProbeAt = now + this.#detection.capabilityProbeIntervalMs
    sourceRun.probing = true
    void this.#probeCapability(source, probe, run)
  }

  async #probeCapability(source: Source, probe: Probe, run: StreamRun): Promise<void> {
    // Read before the first await: a later stream replaces both.
    const sourceRun = source.run
    const cursor = run.cursor

    let cause: SourceErrorInfo | undefined
    let transient = false
    try {
      const result = await probe(cursor, run.stopped)
      if (!result.ok) {
        cause = result.cause ?? capabilityFailure('probe reported not-capable')
        transient = result.transient === true
      }
    } catch (e) {
      cause = classifyError('capability', e)
    } finally {
      sourceRun.probing = false
    }

    // A probe can outlive its stream; its verdict then describes a query nothing serves (INV-66).
    if (this.#current !== run || run.stopped.aborted) {
      return
    }

    if (!cause) {
      source.health.onServed()

      return
    }

    if (transient) {
      // A source that could not answer says nothing about what it can serve: ask it again later.
      const pauseMs = Math.max(this.#detection.cooldownMs, this.#detection.capabilityProbeIntervalMs)
      sourceRun.nextProbeAt = this.#detection.clock() + pauseMs
      this.#failSource(source, { ...cause, check: 'liveness' })

      return
    }

    this.#failSource(source, cause)
  }

  /** `iterator.next()` under the stall clock. A source error comes back as a value, never a throw. */
  async #nextWithStallTicks(iterator: AsyncIterator<StreamData<any>>, active: Source): Promise<Fetched> {
    if (this.#detection.maxStalenessMs == null) {
      return iterator.next().catch((error: unknown) => ({ error }))
    }

    const run = this.#current!

    // The clock runs only while the request is out, so the consumer's time between yields is
    // never counted against the source.
    run.requestSince = this.#detection.clock()
    // The rejection handler also keeps a later abandon from surfacing as unhandled.
    const settled = iterator.next().then(
      (v) => ({ type: 'next' as const, v }),
      (e) => ({ type: 'error' as const, e }),
    )

    try {
      while (true) {
        const tick = delay(this.#detection.freshnessTickMs)
        const r = await Promise.race([settled, tick.promise.then(() => ({ type: 'tick' as const }))])
        tick.cancel()

        if (r.type === 'next') {
          // An empty batch is an answer, not progress: the wait stays on the clock, so a source
          // that only ever answers empty is still seen as stalled.
          const delivered = !r.v.done && (r.v.value as StreamData<any>).blocks.length > 0
          run.unproductiveMs = delivered ? 0 : this.#staleness()

          return r.v
        }
        if (r.type === 'error') {
          return { error: r.e }
        }

        // Re-polling the other sources feeds the decision and keeps probing their liveness, so a
        // held source notices when the chain comes back.
        const stale = this.#isStale()
        if (stale) {
          await this.#chainHeadOthers(active)
        }

        const command = this.#decide({ type: 'stall', stale })
        if (command.action === 'failover') {
          return { failover: freshnessFailure('stream', 'stale', 'no batch progress while a fresher source was ahead') }
        }
      }
    } finally {
      run.requestSince = undefined
    }
  }

  /** Logs only when the failure flips the source unhealthy, so a log line marks a real transition. */
  #failSource(source: Source, cause: SourceErrorInfo): void {
    // Only the supervisor's own stall verdict demotes a source; a custom probe is free to report
    // `stale` about something else entirely.
    if (cause.check === 'stream' && cause.reason === 'stale') {
      source.leftUnproductive = true
    }

    const before = source.health.state
    switch (cause.check) {
      case 'stream':
        source.health.onStreamError(cause)
        break
      case 'liveness':
        source.health.onLivenessFail(cause)
        break
      case 'capability':
        source.health.onCapability(false, cause)
        break
    }

    if (before !== 'unhealthy' && source.health.state === 'unhealthy') {
      this.#logger.warn(
        { source: source.name, check: cause.check, reason: cause.reason, code: cause.code },
        `fallback source "${source.name}" marked unhealthy: ${cause.detail}`,
      )
    }
  }

  #setActive(source: Source): void {
    // Compare with the last source driven, not the active one, which an all-down gap clears: a
    // resume on another source after the gap is a switch, a resume on the same one is not.
    if (this.#lastActive !== undefined && this.#lastActive !== source) {
      this.#switchCount++
    }

    // A new stream on the same source continues its spell of good service (WP-72).
    if (this.#lastActive !== source) {
      source.reclaim.takenBack(this.#detection.clock())
    }

    this.#lastActive = source
    this.#active = source

    // A new read starts with a clean stall clock and no lag reference: it must not inherit the
    // measurements of whatever ran before it, an earlier read of itself included.
    const run = this.#current!
    run.unproductiveMs = 0
    run.reference = undefined
    run.starvation = undefined
    run.paceShown = false
    run.pace = undefined
    source.leftUnproductive = false
  }

  #lag(): number | undefined {
    const reference = this.#current?.reference
    if (reference?.head == null || reference.cursor == null) {
      return undefined
    }

    return Math.max(0, reference.head - reference.cursor)
  }

  metrics(): FallbackMetrics {
    const active = this.#active
    // The gauges describe the source being driven; with none, there is nothing to measure.
    const reference = active ? this.#current?.reference : undefined
    const known = [reference?.head, reference?.cursor].filter((n): n is number => n != null)
    const chainStalled =
      active !== undefined && this.#isStale() && !fresherSourceAhead(this.#snapshot(), this.#current!.cursor)

    return {
      activeIndex: active?.index,
      switchCount: this.#switchCount,
      lag: active ? this.#lag() : undefined,
      sourceLag: active ? this.#sourceLag(active) : undefined,
      staleness: this.#staleness(),
      chainHead: known.length ? Math.max(...known) : undefined,
      chainStalled,
      sources: this.#sources.map((s) => ({
        name: s.name,
        health: s.health.state,
        active: s === active,
        cause: s.health.cause,
        servedHeight: s.served,
        claimedHeight: s.head?.value,
      })),
      pace: active ? this.#current?.pace : undefined,
    }
  }

  /**
   * From the cached heads. At the tip nothing polls the active source, so its head is at least the
   * last block it delivered.
   */
  #sourceLag(active: Source): number | undefined {
    const own = [active.head?.value, active.served].filter(nonNullable)
    const others = this.#sources
      .filter((s) => s !== active && s.health.state !== 'unhealthy')
      .map((s) => s.head?.value)
      .filter(nonNullable)
    if (own.length === 0 || others.length === 0) {
      return undefined
    }

    return Math.max(0, Math.max(...others) - Math.max(...own))
  }
}
