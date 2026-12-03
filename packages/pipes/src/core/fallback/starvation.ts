import { PaceAssessment, assessPace } from './pace.js'

/** The result of {@link StarvationWindow.judge}. */
export interface WindowJudgement {
  pace: PaceAssessment
  /**
   * - `passed`: the source is fast enough;
   * - `slowdown`: too slow, within `slowdownGraceMs`;
   * - `too_slow`: too slow; the pipe leaves it unless there is no better source.
   */
  outcome: 'passed' | 'slowdown' | 'too_slow'
  /** The wait of the windows in a row found too slow, this one included, for the next window. */
  slowMs: number
  /** Blocks for each millisecond of wait on the source. */
  supplyRate: number
}

/** The rules that {@link StarvationWindow.judge} applies. */
export interface WindowRules {
  headroom: number
  slowdownGraceMs: number
  /** An earlier window on this read found the source fast enough. */
  paceShown: boolean
}

/**
 * A span of the active source's read while the pipe stays more than `maxLagBlocks` behind the best
 * claim of the other sources (WP-71). It adds up the wait on the source and the time the consumer
 * holds the batches. When the wait is more than `paceWindowMs`, {@link assessPace} judges it, and
 * the next window starts. The time of the client's own head requests between batches counts for
 * neither side. Pure and timer-free: the client feeds it.
 */
export class StarvationWindow {
  waitMs = 0
  consumerMs = 0

  constructor(
    /** When the window opened. */
    readonly since: number,
    /** The frontier then. */
    readonly startFrontier: number,
    /** The best claim of the other sources then, requested at that time. */
    readonly startReference: number,
    /** The wait of the windows just before this one that found the source too slow. */
    readonly slowMs = 0,
  ) {}

  /** One batch: the pipe waited `waitMs` on the source for it, and the consumer held it `consumerMs`. */
  add(waitMs: number, consumerMs: number): void {
    this.waitMs += waitMs
    this.consumerMs += consumerMs
  }

  /** The wait is more than `maxWaitMs`: the window is ready for a judgement. */
  due(maxWaitMs: number): boolean {
    return this.waitMs > maxWaitMs
  }

  /**
   * Judge the window at `now`, with the pipe at `frontier` and the reference, requested now, at
   * `reference`. A source found too slow gets a slowdown allowance when it delivered blocks, an
   * earlier window passed, and the windows found too slow in a row add up to no more than
   * `slowdownGraceMs`.
   */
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
