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
/** 8 h: 16 times the default stay-away. */
export const DEFAULT_MAX_RECLAIM_BACKOFF_MS = 28_800_000

/** Tuning for the fallback decisions. */
export interface FallbackStrategyOptions {
  /** `eager` (default) reclaims a recovered higher-preference source at a batch boundary. */
  preferPrimary?: 'eager' | 'onFailureOnly'
  /** All sources down: `null` (default) keeps re-selecting forever; a finite value aborts after waiting this long. */
  allDownTimeoutMs?: number | null
  /**
   * How long the pipe stays away from a source that it left for being too slow (see
   * `detection.paceWindowMs`). Such a source still claims the tip, and a claim is all that eager
   * switch-up can check: without this delay, the pipe takes it back when its cooldown ends, and
   * spends most of its time on it. In that time, selection also passes over the source while
   * another source is eligible. The delay doubles each time the source fails in the same way
   * again, up to `maxReclaimBackoffMs`. It starts again from this value when the source, taken
   * back, serves for longer than it was kept away without a window that finds it too slow. When
   * every other source is kept away like this, the pipe stays on the source that supplied blocks
   * fastest. Default 30 min; `0` takes the source back when its cooldown ends.
   */
  reclaimBackoffMs?: number
  /** The longest stay-away from a source left for being too slow (see `reclaimBackoffMs`). Default 8 h. */
  maxReclaimBackoffMs?: number
}

/** The verdict that made the strategy leave the active source. */
export type FailoverVerdict = 'lagging' | 'stale' | 'tooSlow'

/** Why a decision is needed. */
export type FallbackEvent =
  /** No source is driven: at startup, or right after the active one failed. */
  | { type: 'select'; error?: SourceErrorInfo }
  /**
   * A batch was delivered: the only point where a voluntary switch is safe. `tooSlow` is set when
   * a starvation window found the active source too slow, with its supply rate (blocks for each
   * millisecond of wait).
   */
  | { type: 'batch'; lagging: boolean; stale: boolean; tooSlow?: { supplyRate: number } }
  /** The active source has had a request outstanding past a stall tick. */
  | { type: 'stall'; stale: boolean }

export type FallbackCommand =
  /** Drive this source (on `select`), or switch to it at the boundary (on `batch`). */
  | { action: 'use'; index: number }
  /**
   * Mark the active source unhealthy and select again. `verdict` names what fired. `backTo` is a
   * kept-away source that supplied blocks faster: its stay-away ends first.
   */
  | { action: 'failover'; verdict?: FailoverVerdict; backTo?: number }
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
  /** Left for being too slow, and still in its stay-away (`reclaimBackoffMs`). */
  keptAway?: boolean
  /** Its supply rate when it was last left for being too slow, in blocks for each millisecond of wait. */
  supplyRate?: number
}

export interface StrategyContext {
  event: FallbackEvent
  activeIndex?: number
  /** One snapshot per source, in preference order. */
  sources: SourceSnapshot[]
  /** The last block delivered to the pipe. */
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
 * The decision for an active source found too slow. If another eligible source is not kept away,
 * it is worth a try. If they all are, every source was found too slow recently (a stretch of heavy
 * blocks, for example), and a failover would only go back and forth: go back to the one that
 * supplied blocks fastest, if it was faster than the active one, and hold otherwise. A source
 * whose stay-away ends gets a try at the next judgement.
 */
function afterTooSlow(sources: readonly SourceSnapshot[], supplyRate: number): FallbackCommand {
  let better: { index: number; rate: number } | undefined

  for (const s of sources) {
    if (s.active || s.health === 'unhealthy') {
      continue
    }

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

/** The first source that is not kept away, else the first one. */
function preferNotKeptAway(sources: readonly SourceSnapshot[]): SourceSnapshot | undefined {
  return sources.find((s) => !s.keptAway) ?? sources[0]
}

/**
 * - `select`: drive the lowest-index `healthy` or `unknown` source that is not behind, else the
 *   lowest-index one that is; with none, hold until `allDownTimeoutMs` elapses, then abort. Among
 *   those candidates, a source exhausted since the last batch is driven only when every one is,
 *   and a kept-away source only when every other one is.
 * - `batch`: fail over when `lagging`, or when `stale` while another source is ahead. When
 *   `tooSlow`, see `afterTooSlow`. Otherwise, under `eager`, reclaim the lowest-index `healthy`
 *   source that is not behind and not kept away.
 * - `stall`: fail over when `stale` and another source is ahead. If nothing is ahead, it is a chain
 *   stall, and a switch would not help.
 */
export function fallbackStrategy(options?: FallbackStrategyOptions): FallbackStrategy {
  const preferPrimary = options?.preferPrimary ?? 'eager'
  const allDownTimeoutMs = options?.allDownTimeoutMs ?? null

  return (ctx) => {
    switch (ctx.event.type) {
      case 'select': {
        const eligible = ctx.sources.filter((s) => s.health === 'healthy' || s.health === 'unknown')
        // A source behind the pipe is a last resort: driven first, it would only stall into failover.
        const level = eligible.filter((s) => !s.behind)
        const candidates = level.length > 0 ? level : eligible

        const untried = candidates.filter((s) => !s.exhausted)
        const pick = preferNotKeptAway(untried) ?? preferNotKeptAway(candidates)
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
          // With every other source kept away, switch-up has no target either.
          return afterTooSlow(ctx.sources, ctx.event.tooSlow.supplyRate)
        }

        if (preferPrimary === 'eager' && ctx.activeIndex !== undefined) {
          // An exhausted finalized-only source stays reachable and healthy-looking; only `behind`
          // keeps the pipe from switching back into it.
          const reclaim = ctx.sources.find(
            (s) => s.index < ctx.activeIndex! && s.health === 'healthy' && !s.behind && !s.keptAway,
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
