/**
 * The deciding half of the fallback: a pure function from a detection event and a snapshot of the
 * sources to a command. The engine ({@link FallbackClient}) senses; this decides. Keeping it pure
 * keeps the decision table testable without the engine.
 */

import { BlockCursor } from '../types.js'
import { SourceErrorInfo } from './diagnostics.js'
import { FallbackHealth } from './health.js'

/** 30 min: the stay-away after a first failure for being too slow. */
export const DEFAULT_RECLAIM_BACKOFF_MS = 1_800_000
/** 8 h. */
export const DEFAULT_MAX_RECLAIM_BACKOFF_MS = 28_800_000
/** 3 min. */
export const DEFAULT_SWITCH_UP_PROBATION_MS = 180_000

/** Tuning for the fallback decisions. */
export interface FallbackStrategyOptions {
  /** `eager` (default) reclaims a recovered higher-preference source at a batch boundary. */
  preferPrimary?: 'eager' | 'onFailureOnly'
  /**
   * How long a recovered higher-preference source must stay `healthy` and able to continue the
   * stream before `eager` switches back to it. A new stream also stays on the source the last one
   * read until then. Default 3 min; `0` switches back at the first boundary that finds it able.
   */
  switchUpProbationMs?: number
  /**
   * How long, in ms, a read waits while every source is down, and `getHead()` waits while no source
   * answers, before it throws `AllSourcesDownError`. `null` (default) waits without limit.
   */
  allDownTimeoutMs?: number | null
  /**
   * How long switch-up and selection stay away from a source left for being too slow (see
   * `detection.paceWindowMs`). Such a source still claims the tip, so switch-up cannot see that it
   * is slow. The delay doubles on each repeat, up to `maxReclaimBackoffMs`. Default 30 min; `0`
   * takes the source back when its cooldown ends.
   */
  reclaimBackoffMs?: number
  /** The longest stay-away (see `reclaimBackoffMs`). Default 8 h. */
  maxReclaimBackoffMs?: number
}

export type FailoverVerdict = 'lagging' | 'stale' | 'tooSlow'

/** Why a decision is needed. */
export type FallbackEvent =
  /** No source is driven: at startup, or right after the active one failed. */
  | { type: 'select'; error?: SourceErrorInfo }
  /**
   * A batch was delivered: the only point where a voluntary switch is safe. `supplyRate` is in
   * blocks for each second of wait.
   */
  | { type: 'batch'; lagging: boolean; stale: boolean; tooSlow?: { supplyRate: number } }
  /** The active source has had a request outstanding past a stall tick. */
  | { type: 'stall'; stale: boolean }

export type FallbackCommand =
  /** Drive this source (on `select`), or switch to it at the boundary (on `batch`). */
  | { action: 'use'; index: number }
  /**
   * Mark the active source unhealthy and select again. `backTo` is a kept-away source that was
   * faster: its stay-away ends.
   */
  | { action: 'failover'; verdict: FailoverVerdict; backTo?: number }
  /** Keep the current source, or keep waiting. */
  | { action: 'hold' }
  /** Every source stayed down past `allDownTimeoutMs`. */
  | { action: 'abort' }

export interface SourceSnapshot {
  index: number
  health: FallbackHealth
  active: boolean
  /** The last polled head; `undefined` when unknown. */
  head?: number
  /** Taking this source over would only stall the pipe again (see `FallbackClient#isBehind`). */
  behind?: boolean
  /** Failed while driven since the last batch: tried again only after every other source. */
  exhausted?: boolean
  /** In its stay-away (`reclaimBackoffMs`). */
  keptAway?: boolean
  /** At the last stay-away, in blocks for each second of wait. */
  supplyRate?: number
  /** The source driven last, by this stream or the one before it. */
  lastDriven?: boolean
  /** Healthy and able to continue the stream for `switchUpProbationMs`. */
  probationServed?: boolean
}

export interface StrategyContext {
  event: FallbackEvent
  activeIndex?: number
  /** One snapshot per source, in preference order. */
  sources: SourceSnapshot[]
  /**
   * The last block delivered to the pipe. Before the first block of a stream that starts at
   * `fromBlock > 0`, the block before `fromBlock`, with no hash.
   */
  cursor?: BlockCursor
  /** ms since every source went unhealthy; set on `select` only. */
  allDownMs?: number
}

export type FallbackStrategy = (ctx: StrategyContext) => FallbackCommand

/** Is a source other than the active one known to be ahead of `cursor`? */
export function fresherSourceAhead(
  sources: readonly SourceSnapshot[],
  cursor: { number: number } | undefined,
): boolean {
  const cursorNumber = cursor?.number ?? -1

  // The frozen head of an unhealthy source is no reason to leave: it cannot be switched to.
  return sources.some((s) => !s.active && s.health !== 'unhealthy' && s.head != null && s.head > cursorNumber)
}

/**
 * When every other source is kept away, a failover only goes back and forth: go back to the
 * fastest one if it is faster, else hold. A source that is behind cannot take over: selection
 * passes over it. An exhausted one can only when every other one is exhausted too: the failover
 * then ends the round, as on `select`.
 */
function afterTooSlow(sources: readonly SourceSnapshot[], supplyRate: number): FallbackCommand {
  const others = sources.filter((s) => !s.active && s.health !== 'unhealthy' && !s.behind)
  const candidates = preferUntried(others)

  let better: { index: number; rate: number } | undefined
  for (const s of candidates) {
    if (!s.keptAway) {
      return { action: 'failover', verdict: 'tooSlow' }
    }

    const rate = s.supplyRate
    if (rate == null || rate <= supplyRate) {
      continue
    }

    if (better == null || rate > better.rate) {
      better = { index: s.index, rate }
    }
  }

  if (better == null) {
    return { action: 'hold' }
  }

  return { action: 'failover', verdict: 'tooSlow', backTo: better.index }
}

function preferUntried(sources: readonly SourceSnapshot[]): readonly SourceSnapshot[] {
  const untried = sources.filter((s) => !s.exhausted)

  return untried.length > 0 ? untried : sources
}

function preferNotAvoided(
  sources: readonly SourceSnapshot[],
  avoided: (s: SourceSnapshot) => boolean,
): SourceSnapshot | undefined {
  return sources.find((s) => !avoided(s)) ?? sources[0]
}

/**
 * While the source driven last can still be read, a more-preferred source that has not served its
 * probation is avoided: a new stream after a fork would otherwise go back to a source that just
 * came out of its cooldown.
 */
function onProbation(sources: readonly SourceSnapshot[]): (s: SourceSnapshot) => boolean {
  const last = sources.find((s) => s.lastDriven)
  const lastReadable = last != null && last.health !== 'unhealthy' && !last.exhausted
  if (!lastReadable) {
    return () => false
  }

  return (s) => s.index < last.index && !s.probationServed
}

/**
 * - `select`: drive the lowest-index `healthy` or `unknown` source that is not behind, else the
 *   lowest-index one that is; with none, hold until `allDownTimeoutMs` elapses, then abort. Among
 *   those candidates, a source exhausted since the last batch is driven only when every one is,
 *   and a kept-away source, or one on probation (`onProbation`), only when every other one is.
 * - `batch`: fail over when `lagging`, or when `stale` while another source is ahead. When
 *   `tooSlow`, see `afterTooSlow`. Otherwise, under `eager`, reclaim the lowest-index `healthy`
 *   source that is not behind, not kept away, and has served its probation.
 * - `stall`: fail over when `stale` and another source is ahead. If nothing is ahead, it is a chain
 *   stall, and a switch would not help.
 */
export function fallbackStrategy(options?: FallbackStrategyOptions): FallbackStrategy {
  const preferPrimary = options?.preferPrimary ?? 'eager'
  const allDownTimeoutMs = options?.allDownTimeoutMs ?? null
  const switchUpProbationMs = options?.switchUpProbationMs ?? DEFAULT_SWITCH_UP_PROBATION_MS
  const holdsProbation = preferPrimary === 'eager' && switchUpProbationMs > 0

  return (ctx) => {
    switch (ctx.event.type) {
      case 'select': {
        const eligible = ctx.sources.filter((s) => s.health === 'healthy' || s.health === 'unknown')
        // A source behind the pipe is a last resort: driven first, it would only stall into failover.
        const level = eligible.filter((s) => !s.behind)
        const candidates = level.length > 0 ? level : eligible

        const probation = holdsProbation ? onProbation(ctx.sources) : () => false
        const pick = preferNotAvoided(preferUntried(candidates), (s) => s.keptAway === true || probation(s))
        if (pick) {
          return { action: 'use', index: pick.index }
        }

        const timedOut = allDownTimeoutMs != null && (ctx.allDownMs ?? 0) >= allDownTimeoutMs

        return timedOut ? { action: 'abort' } : { action: 'hold' }
      }

      case 'batch': {
        if (ctx.event.lagging) {
          return { action: 'failover', verdict: 'lagging' }
        }
        if (ctx.event.stale && fresherSourceAhead(ctx.sources, ctx.cursor)) {
          return { action: 'failover', verdict: 'stale' }
        }
        if (ctx.event.tooSlow) {
          return afterTooSlow(ctx.sources, ctx.event.tooSlow.supplyRate)
        }

        if (preferPrimary === 'eager' && ctx.activeIndex !== undefined) {
          // An exhausted finalized-only source stays reachable and healthy-looking; only `behind`
          // keeps the pipe from switching back into it. A source that failed in this round waits
          // for its end, as on `select`: an empty batch does not end it.
          const reclaim = ctx.sources.find(
            (s) =>
              s.index < ctx.activeIndex! &&
              s.health === 'healthy' &&
              !s.behind &&
              !s.exhausted &&
              !s.keptAway &&
              (!holdsProbation || s.probationServed === true),
          )
          if (reclaim) {
            return { action: 'use', index: reclaim.index }
          }
        }

        return { action: 'hold' }
      }

      case 'stall': {
        if (ctx.event.stale && fresherSourceAhead(ctx.sources, ctx.cursor)) {
          return { action: 'failover', verdict: 'stale' }
        }

        return { action: 'hold' }
      }
    }
  }
}
