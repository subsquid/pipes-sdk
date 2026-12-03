/**
 * Whether the active source is fast enough, judged over a span of the stream (a starvation window,
 * see `starvation.ts`). Pure: the client measures, this decides (WP-71).
 *
 * The pipe runs the source and the consumer one after the other: a batch costs the wait on the
 * source plus the time the consumer holds it. With the source at S blocks for each unit of wait,
 * the consumer at C for each unit of its own time and the chain at X, the pipe keeps up when
 * 1/S + 1/C < 1/X. So the rate that a source needs depends on the consumer:
 *
 *     needed = 1 / (1/X - 1/C)      (X with an instant consumer, 2X with a consumer at 2X)
 *
 * A consumer slower than `headroom` times the chain is not compensated for: the source then needs
 * only that multiple of the chain's rate, and the consumer is reported as the bottleneck. Without
 * that floor, a consumer near the chain's rate would need a source of any speed, and a consumer
 * slower than the chain would fail every source over.
 */

/**
 * Why a source is too slow. Bounded, so it is also the failure `reason` label:
 * - `no_delivery`: it delivered nothing;
 * - `slower_than_chain`: it supplies fewer blocks than the chain makes, whatever the consumer;
 * - `too_slow_for_pipeline`: faster than the chain, but not fast enough for the consumer (or, with
 *   a consumer slower than the headroom, for the headroom times the chain's rate).
 */
export type PaceShortfall = 'no_delivery' | 'slower_than_chain' | 'too_slow_for_pipeline'

/**
 * The result of a judged window, for logs and metrics:
 * - `keeping_up`: the source is fast enough, and so is the consumer;
 * - `consumer_too_slow`: the source is fast enough, and the consumer is slower than the headroom;
 * - `slowdown_allowed`: the source is too slow, within `slowdownGraceMs`;
 * - `no_better_source`: the source is too slow, and every other source was slower;
 * - `failed_over`: the source is too slow, and the pipe left it.
 */
export type PaceVerdict = 'keeping_up' | 'consumer_too_slow' | 'slowdown_allowed' | 'no_better_source' | 'failed_over'

/** A span of the stream, in integer blocks and milliseconds. */
export interface PaceSpan {
  /** Blocks the frontier moved. */
  advance: number
  /** Blocks the reference (the best claim of the other sources) moved. */
  growth: number
  /** The wait on the source for batches. */
  waitMs: number
  /** The time the consumer held the batches. */
  consumerMs: number
  /** The wall time of the span. */
  wallMs: number
  /** `consumerHeadroom`: a multiple of the chain's rate, more than 1. */
  headroom: number
}

/** Rates in blocks per second. `consumer` is absent when the consumer took no measurable time. */
export interface PaceRates {
  /** Blocks the source supplied for each second of wait on it. */
  source: number
  /** Blocks the chain made each second. */
  chain: number
  /** Blocks the consumer handled for each second of its own time. */
  consumer?: number
  /** The rate the source must supply for the pipe to keep up, as the headroom limits it. */
  needed: number
}

export interface PaceAssessment {
  /** Set when the source is too slow. */
  shortfall?: PaceShortfall
  /** The consumer is slower than the headroom times the chain. */
  consumerTooSlow: boolean
  /** The headroom of the judgement. */
  headroom: number
  rates: PaceRates
}

/** A judged window, as `metrics().pace` reports it. */
export interface PaceReport {
  verdict: PaceVerdict
  /** Why the source was too slow; absent for `keeping_up` and `consumer_too_slow`. */
  shortfall?: PaceShortfall
  rates: PaceRates
}

/**
 * Judge a span. The decision uses integers (cross-multiplied rates), so a source exactly as fast as
 * needed is too slow, and so is a source that delivers nothing while the chain does not move.
 */
export function assessPace(span: PaceSpan): PaceAssessment {
  const { advance, waitMs, consumerMs, wallMs, headroom } = span
  // A reference that went down is a chain that did not grow.
  const growth = Math.max(0, span.growth)

  // The consumer's rate (advance / consumerMs) is below headroom × growth / wallMs.
  const consumerTooSlow = growth > 0 && advance * wallMs < headroom * growth * consumerMs

  // With a slow consumer: above headroom × the chain's rate. Otherwise: the pipe as a whole (the
  // source and the consumer) is faster than the chain.
  const enough = consumerTooSlow
    ? advance * wallMs > headroom * growth * waitMs
    : advance * wallMs > growth * (waitMs + consumerMs)

  let shortfall: PaceShortfall | undefined
  if (!enough) {
    if (advance === 0) {
      shortfall = 'no_delivery'
    } else if (advance * wallMs <= growth * waitMs) {
      shortfall = 'slower_than_chain'
    } else {
      shortfall = 'too_slow_for_pipeline'
    }
  }

  const source = (1000 * advance) / waitMs
  const chain = (1000 * growth) / wallMs
  const consumer = consumerMs > 0 ? (1000 * advance) / consumerMs : undefined

  let needed: number
  if (consumerTooSlow) {
    needed = headroom * chain
  } else if (consumer == null || chain === 0) {
    needed = chain
  } else {
    // Here consumer >= headroom × chain > chain.
    needed = (chain * consumer) / (consumer - chain)
  }

  return { shortfall, consumerTooSlow, headroom, rates: { source, chain, consumer, needed } }
}

function blocksPerSecond(rate: number): string {
  const rounded = rate < 10 ? Number(rate.toPrecision(2)) : Math.round(rate)

  return `${rounded} blocks/s`
}

/** One line for the logs and for the failure detail. */
export function describePace(pace: PaceAssessment): string {
  const r = pace.rates
  const consumer = r.consumer == null ? 'took no measurable time' : `handles ${blocksPerSecond(r.consumer)}`
  const rates = `source ${blocksPerSecond(r.source)} while waited on, chain ${blocksPerSecond(r.chain)}, consumer ${consumer}`

  switch (pace.shortfall) {
    case 'no_delivery':
      return `the source delivered no blocks while the chain made ${blocksPerSecond(r.chain)}`
    case 'slower_than_chain':
      return `the source is slower than the chain (${rates})`
    case 'too_slow_for_pipeline':
      if (pace.consumerTooSlow) {
        return `the source is slower than the ${blocksPerSecond(r.needed)} it needs with a slow consumer, ${pace.headroom}x the chain (${rates})`
      }

      return `the source is faster than the chain but too slow for the consumer: needs ${blocksPerSecond(r.needed)} (${rates})`
    default:
      if (pace.consumerTooSlow) {
        return `the consumer is the bottleneck: slower than ${pace.headroom}x the chain (consumerHeadroom); the source keeps up (${rates})`
      }

      return `the source keeps up (${rates})`
  }
}
