/**
 * The pace check (WP-71). The source and the consumer run one after the other, so with the source
 * at S, the consumer at C and the chain at X, the pipe keeps up when 1/S + 1/C < 1/X.
 *
 * A consumer slower than `headroom` times the chain is not compensated for: the source then needs
 * only that multiple of X. Otherwise a consumer near X would need a source of any speed.
 */

/** Also the failure `reason` label, so the set stays bounded. */
export type PaceShortfall = 'no_delivery' | 'slower_than_chain' | 'too_slow_for_pipeline'

/** `no_better_source`: too slow, but every other source is kept away or slower. */
export type PaceVerdict = 'keeping_up' | 'consumer_too_slow' | 'slowdown_allowed' | 'no_better_source' | 'failed_over'

/** Integer blocks and milliseconds. */
export interface PaceSpan {
  /** Blocks the frontier moved. */
  advance: number
  /** Blocks the others' best claim moved. */
  growth: number
  waitMs: number
  consumerMs: number
  wallMs: number
  headroom: number
}

/** Blocks per second. */
export interface PaceRates {
  /** For each second of wait on the source. */
  source: number
  chain: number
  /** For each second of consumer time; absent when it took no measurable time. */
  consumer?: number
  needed: number
}

export interface PaceAssessment {
  shortfall?: PaceShortfall
  consumerTooSlow: boolean
  headroom: number
  rates: PaceRates
}

export interface PaceReport {
  /** The source judged. After `failed_over`, it is not the active source. */
  source: string
  verdict: PaceVerdict
  shortfall?: PaceShortfall
  rates: PaceRates
}

/**
 * Cross-multiplied integers, so a source exactly as fast as needed is too slow, and so is a source
 * that delivers nothing while the chain does not move.
 */
export function assessPace(span: PaceSpan): PaceAssessment {
  const { advance, waitMs, consumerMs, wallMs, headroom } = span
  const growth = Math.max(0, span.growth)

  const consumerTooSlow = growth > 0 && advance * wallMs < headroom * growth * consumerMs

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
