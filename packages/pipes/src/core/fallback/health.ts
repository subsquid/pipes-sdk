/**
 * Failure/recovery detection for the {@link FallbackClient}: the detection knobs, and the
 * per-source trinary health state machine they configure. This mirrors the Squid SDK's fallback
 * health model (the two SDKs deliberately share no code — only test scenarios), ported onto the
 * Pipes cursor model.
 */
import { CapabilityProbeOptions } from './capability.js'
import { SourceErrorInfo } from './diagnostics.js'

/** Trinary health (§4): `unknown` lets the first batch ship before any probe completes. */
export type FallbackHealth = 'healthy' | 'unhealthy' | 'unknown'

/**
 * How the fallback engine *detects* failure and recovery — and nothing else. These knobs
 * configure the sensors (capability probes, head polls, liveness bookkeeping, cooldowns) and
 * define the freshness conditions (`stale`, `lagging`, too slow). What to *do* about a verdict is tuned by
 * `strategy` ({@link FallbackStrategyOptions}).
 */
export interface FallbackDetectionOptions {
  /**
   * Probe every source's actual capability (default `true`): a source counts as `healthy` only
   * once a one-block slice of the configured query succeeds at the indexing frontier — catching a
   * reachable-but-incapable source (trace/`debug_` disabled, pruned state, a Portal answering
   * HTTP 400 to a type-valid query) before a switch-up promotes it. Pass `false` to detect by
   * liveness alone, or `{timeoutMs}` to tune the probe.
   */
  capabilityProbe?: boolean | CapabilityProbeOptions
  /**
   * Pause between re-checks while every source is down, and between head lookups while no source
   * answers. Default 1000 ms.
   */
  allDownPollMs?: number
  /** Cooldown an `unhealthy` source waits before returning to `unknown`. */
  cooldownMs?: number
  /** `K` — consecutive failed liveness probes that flip a source `unhealthy`. */
  livenessFailThreshold?: number
  /** `M` — consecutive liveness passes (capability confirmed) required to become `healthy`. */
  livenessRecoverThreshold?: number
  /**
   * Minimum gap between capability probes of the same standby source. The probe is a full query
   * slice, so it is throttled to keep recovery from re-running it on every batch boundary. For a
   * source with `getHead`, a cheap head poll carries liveness and the probe only confirms capability;
   * for a source without it, the probe doubles as the liveness signal. Default 5s.
   */
  capabilityProbeIntervalMs?: number
  /**
   * Defines the *stalled* condition: a request outstanding longer than this makes the active
   * source count as stale (a stale source fails over when a fresher one is ahead). A slow source is
   * judged by `paceWindowMs`. Default 3min; `null` disables the condition.
   */
  maxStalenessMs?: number | null
  /**
   * Defines the *lagging* condition: the active source's head trails the other sources' best head
   * by more than this many blocks, and the pipe has read the active source to within this many
   * blocks of its head. A slow consumer or a backfill never makes a source lagging. Default 10;
   * `null` disables the condition and the pace check.
   */
  maxLagBlocks?: number | null
  /**
   * Defines the *too slow* condition. While the pipe stays more than `maxLagBlocks` behind, each
   * time the wait on the active source adds up to this value, the source must have supplied enough
   * blocks for the pipe to outpace the chain. A slow consumer alone never fails a source over.
   *
   * A source found too slow fails over with the reason `no_delivery`, `slower_than_chain` or
   * `too_slow_for_pipeline`. The result is in `metrics().pace`. Default 3min; `null` disables the
   * condition.
   */
  paceWindowMs?: number | null
  /**
   * How long a source can be too slow before it fails over, if it delivers blocks and was fast
   * enough earlier on the same read: heavy blocks can slow a sound source. Default 15min; `0`
   * disables the allowance.
   */
  slowdownGraceMs?: number
  /**
   * The expected consumer speed, as a multiple of the chain's block rate. With a slower consumer, a
   * source needs only this multiple, and a warning names the consumer as the bottleneck. Must be
   * more than 1. Default 2.
   */
  consumerHeadroom?: number
  /** How often, while a request is outstanding, to re-check staleness. Default 1s. */
  freshnessTickMs?: number
  /** Cache an independent head poll this long, to bound the head-query rate. Default 5s. */
  headTtlMs?: number
  /**
   * Time-box each internal freshness poll. A head poll is `await`ed on the batch-critical path, so an
   * unbounded one lets a sick standby — TCP up but not responding — stall an otherwise-healthy active
   * source. A poll exceeding this counts as a liveness failure and returns no head. The aggregate
   * {@link FallbackClient.getHead} waits for the first answer without a limit, then gives the other
   * sources this long. Default 500ms; `null` disables the guard and relies on the underlying client's
   * own request timeout.
   */
  headPollTimeoutMs?: number | null
  /**
   * Time-box of a request for the active source's own head, which the lag check needs. A failure of
   * it is not a liveness failure. Default 60s; `null` waits as long as the source takes.
   */
  activeHeadTimeoutMs?: number | null
  /**
   * On a finalized stream, how long the active source must stay `lagging` before it fails over.
   * Finality moves in steps, and one source can report a step before the others. Default 60s; `0`
   * fails over at the first boundary.
   */
  finalizedLagGraceMs?: number
  /**
   * How far past the pipe's position a capability probe reads, in blocks: the probe checks the
   * blocks the pipe reads next. Default 16.
   */
  capabilityLookahead?: number
  /**
   * How far below the probed source's head a capability probe stays, in blocks, so that the probe
   * never waits for a block that is not there yet. Default 16.
   */
  capabilityTipMargin?: number
  /** Injectable clock (ms) for deterministic tests. Defaults to `Date.now`. */
  clock?: () => number
}

export type ResolvedFallbackDetection = Required<FallbackDetectionOptions>

const DEFAULTS: ResolvedFallbackDetection = {
  capabilityProbe: true,
  allDownPollMs: 1000,
  cooldownMs: 30_000,
  livenessFailThreshold: 2,
  livenessRecoverThreshold: 3,
  capabilityProbeIntervalMs: 5000,
  maxStalenessMs: 180_000,
  maxLagBlocks: 10,
  paceWindowMs: 180_000,
  slowdownGraceMs: 900_000,
  consumerHeadroom: 2,
  freshnessTickMs: 1000,
  headTtlMs: 5000,
  headPollTimeoutMs: 500,
  activeHeadTimeoutMs: 60_000,
  finalizedLagGraceMs: 60_000,
  capabilityLookahead: 16,
  capabilityTipMargin: 16,
  clock: () => Date.now(),
}

function orDefault<T>(value: T | undefined, fallback: T): T {
  return value === undefined ? fallback : value
}

export function resolveFallbackDetection(p?: FallbackDetectionOptions): ResolvedFallbackDetection {
  const consumerHeadroom = p?.consumerHeadroom ?? DEFAULTS.consumerHeadroom
  // At 1 or less, a consumer as slow as the chain needs a source of infinite speed.
  if (!(consumerHeadroom > 1)) {
    throw new RangeError(`fallback detection: consumerHeadroom must be more than 1, got ${consumerHeadroom}`)
  }

  return {
    capabilityProbe: p?.capabilityProbe ?? DEFAULTS.capabilityProbe,
    allDownPollMs: p?.allDownPollMs ?? DEFAULTS.allDownPollMs,
    cooldownMs: p?.cooldownMs ?? DEFAULTS.cooldownMs,
    livenessFailThreshold: p?.livenessFailThreshold ?? DEFAULTS.livenessFailThreshold,
    livenessRecoverThreshold: p?.livenessRecoverThreshold ?? DEFAULTS.livenessRecoverThreshold,
    capabilityProbeIntervalMs: p?.capabilityProbeIntervalMs ?? DEFAULTS.capabilityProbeIntervalMs,
    maxStalenessMs: orDefault(p?.maxStalenessMs, DEFAULTS.maxStalenessMs),
    maxLagBlocks: orDefault(p?.maxLagBlocks, DEFAULTS.maxLagBlocks),
    paceWindowMs: orDefault(p?.paceWindowMs, DEFAULTS.paceWindowMs),
    slowdownGraceMs: p?.slowdownGraceMs ?? DEFAULTS.slowdownGraceMs,
    consumerHeadroom,
    freshnessTickMs: p?.freshnessTickMs ?? DEFAULTS.freshnessTickMs,
    headTtlMs: p?.headTtlMs ?? DEFAULTS.headTtlMs,
    headPollTimeoutMs: orDefault(p?.headPollTimeoutMs, DEFAULTS.headPollTimeoutMs),
    activeHeadTimeoutMs: orDefault(p?.activeHeadTimeoutMs, DEFAULTS.activeHeadTimeoutMs),
    finalizedLagGraceMs: p?.finalizedLagGraceMs ?? DEFAULTS.finalizedLagGraceMs,
    capabilityLookahead: p?.capabilityLookahead ?? DEFAULTS.capabilityLookahead,
    capabilityTipMargin: p?.capabilityTipMargin ?? DEFAULTS.capabilityTipMargin,
    clock: p?.clock ?? DEFAULTS.clock,
  }
}

export class AllSourcesDownError extends Error {
  override readonly name = 'AllSourcesDownError'

  /** `errors`: the last failure of each source, when the caller has them. */
  constructor(message = 'all fallback data sources are unavailable', errors?: unknown[]) {
    super(message, errors ? { cause: new AggregateError(errors) } : undefined)
  }
}

/**
 * Per-source trinary health state machine. Pure and timer-free: fed signals (`onStreamError`,
 * `onBatch`, liveness/capability probe results); cooldown expiry resolves lazily on `state` read.
 *
 * A source without a capability probe treats capability as always-confirmed, so liveness alone
 * promotes it. A source *with* a probe drops its confirmation whenever it goes unhealthy, so it can
 * never return to `healthy` until a fresh probe succeeds — liveness alone cannot resurrect a node
 * that keeps failing the real query (e.g. a Portal answering HTTP 400 to a query that passed
 * type-level validation), which would otherwise recover, get re-promoted, and fail again (churn).
 */
export class SourceHealth {
  #state: FallbackHealth = 'unknown'
  #livenessPass = 0
  #livenessFail = 0
  #hasCapabilityProbe: boolean
  #capabilityOk: boolean
  #cooldownUntil = 0
  #cause: SourceErrorInfo | undefined

  constructor(
    private detection: ResolvedFallbackDetection,
    hasCapabilityProbe: boolean,
  ) {
    this.#hasCapabilityProbe = hasCapabilityProbe
    this.#capabilityOk = !hasCapabilityProbe
  }

  get state(): FallbackHealth {
    if (this.#state === 'unhealthy' && this.detection.clock() >= this.#cooldownUntil) {
      this.#toUnknown()
    }

    return this.#state
  }

  /** True once capability has been confirmed — or always, for a source with no capability probe. */
  get capabilityConfirmed(): boolean {
    return this.#capabilityOk
  }

  /** Why the source is currently unhealthy (`undefined` unless `state === 'unhealthy'`). */
  get cause(): SourceErrorInfo | undefined {
    return this.state === 'unhealthy' ? this.#cause : undefined
  }

  onStreamError(cause?: SourceErrorInfo): void {
    this.#toUnhealthy(cause)
  }

  /** A served read, a batch or a passed probe, proves liveness and capability. */
  onServed(): void {
    this.onLivenessPass()
    this.onCapability(true)
  }

  onLivenessPass(): void {
    if (this.state === 'unhealthy') {
      return
    }

    this.#livenessFail = 0
    this.#livenessPass++
    this.#maybeHealthy()
  }

  onLivenessFail(cause?: SourceErrorInfo): void {
    if (this.state === 'unhealthy') {
      return
    }

    this.#livenessPass = 0
    this.#livenessFail++
    if (this.#livenessFail >= this.detection.livenessFailThreshold) {
      this.#toUnhealthy(cause)
    }
  }

  onCapability(ok: boolean, cause?: SourceErrorInfo): void {
    if (this.state === 'unhealthy') {
      return
    }

    if (ok) {
      this.#capabilityOk = true
      this.#maybeHealthy()
    } else {
      this.#toUnhealthy(cause)
    }
  }

  #maybeHealthy(): void {
    if (this.#capabilityOk && this.#livenessPass >= this.detection.livenessRecoverThreshold) {
      this.#state = 'healthy'
      this.#cause = undefined
    }
  }

  #toUnhealthy(cause?: SourceErrorInfo): void {
    this.#state = 'unhealthy'
    this.#cooldownUntil = this.detection.clock() + this.detection.cooldownMs
    this.#livenessPass = 0
    this.#livenessFail = 0
    this.#cause = cause
    // A probed source must re-prove it can serve the query before it can recover; otherwise a node
    // that stays reachable but keeps failing the real query would flap back to healthy on liveness
    // alone, get re-promoted, and fail again — the churn loop.
    this.#capabilityOk = !this.#hasCapabilityProbe
  }

  #toUnknown(): void {
    this.#state = 'unknown'
    this.#livenessPass = 0
    this.#livenessFail = 0
    this.#cause = undefined
  }
}
