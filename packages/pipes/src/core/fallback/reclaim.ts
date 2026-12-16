/**
 * The stay-away from a source that the pipe left for being too slow (WP-72). Such a source still
 * claims the tip, so switch-up cannot see that it is slow.
 *
 * A failure is not a repeat after a spell of good service longer than the last delay. A spell
 * belongs to the source, not to a stream: a pipe opens a new stream after each fork. It counts
 * only the time that the source is read.
 */
export class ReclaimBackoff {
  #delayMs = 0
  #notBefore = 0
  /** The current spell, without the read in progress. */
  #spellMs = 0
  #drivenSince: number | undefined
  /** The longest spell of good service since the last failure. */
  #clearMs = 0
  #supplyRate: number | undefined

  constructor(
    private readonly baseMs: number,
    private readonly maxMs: number,
  ) {}

  keptAway(now: number): boolean {
    return now < this.#notBefore
  }

  /** Blocks for each second of wait, at the last failure. */
  get supplyRate(): number | undefined {
    return this.#supplyRate
  }

  /** A read of this source starts. */
  driven(now: number): void {
    this.#drivenSince = now
  }

  /** A read of this source ends. The next read of it continues the spell. */
  paused(now: number): void {
    if (this.#drivenSince != null) {
      this.#spellMs += now - this.#drivenSince
    }

    this.#drivenSince = undefined
  }

  foundSlow(since: number, now: number): void {
    const spellMs = this.#spellMs + since - (this.#drivenSince ?? since)
    this.#clearMs = Math.max(this.#clearMs, spellMs)
    this.#spellMs = 0
    this.#drivenSince = now
  }

  /** Returns the stay-away in ms. */
  fail(supplyRate: number, now: number): number {
    // A zero delay is a first failure, or a zero base or cap, which doubles to zero anyway.
    const repeat = this.#delayMs > 0 && this.#clearMs <= this.#delayMs

    // Not `baseMs * 2 ** n`: it overflows after many failures, and is NaN with a zero base.
    const delayMs = repeat ? this.#delayMs * 2 : this.baseMs
    this.#delayMs = Math.min(delayMs, this.maxMs)
    this.#notBefore = now + this.#delayMs
    this.#clearMs = 0
    this.#supplyRate = supplyRate

    return this.#delayMs
  }

  release(now: number): void {
    this.#notBefore = now
  }
}
