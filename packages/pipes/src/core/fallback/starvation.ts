import { PaceAssessment, assessPace } from './pace.js'

export interface WindowJudgement {
  pace: PaceAssessment
  /** `slowdown`: too slow, but within `slowdownGraceMs`. */
  outcome: 'passed' | 'slowdown' | 'too_slow'
  /** The wait of the consecutive windows found too slow, this one included. */
  slowMs: number
  /** Blocks for each millisecond of wait on the source. */
  supplyRate: number
}

export interface WindowRules {
  headroom: number
  slowdownGraceMs: number
  /** An earlier window on this read found the source fast enough. */
  paceShown: boolean
}

/**
 * The wait on the source and the consumer time while the pipe stays more than `maxLagBlocks`
 * behind (WP-71). The client judges it after each `paceWindowMs` of wait.
 */
export class StarvationWindow {
  waitMs = 0
  consumerMs = 0

  constructor(
    readonly since: number,
    readonly startFrontier: number,
    readonly startReference: number,
    /** The wait of the windows just before this one that found the source too slow. */
    readonly slowMs = 0,
  ) {}

  add(waitMs: number, consumerMs: number): void {
    this.waitMs += waitMs
    this.consumerMs += consumerMs
  }

  due(maxWaitMs: number): boolean {
    return this.waitMs > maxWaitMs
  }

  /** `reference` must be requested now: a cached head distorts the chain's growth. */
  judge(now: number, frontier: number, reference: number, rules: WindowRules): WindowJudgement {
    const advance = frontier - this.startFrontier
    const pace = assessPace({
      advance,
      growth: reference - this.startReference,
      waitMs: this.waitMs,
      consumerMs: this.consumerMs,
      wallMs: now - this.since,
      headroom: rules.headroom,
    })
    const supplyRate = advance / this.waitMs

    if (pace.shortfall == null) {
      return { pace, outcome: 'passed', slowMs: 0, supplyRate }
    }

    const slowMs = this.slowMs + this.waitMs
    const slowdown = advance > 0 && rules.paceShown && slowMs <= rules.slowdownGraceMs

    return { pace, outcome: slowdown ? 'slowdown' : 'too_slow', slowMs, supplyRate }
  }
}
