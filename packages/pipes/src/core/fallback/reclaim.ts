/**
 * How long the pipe stays away from a source that it left for being too slow (`reclaimBackoffMs`,
 * WP-72). Pure and timer-free, like `SourceHealth`: fed signals with their time, read for state.
 *
 * Such a source still claims the tip, and a claim is all that switch-up can check. So switch-up,
 * and selection while another source is eligible, stay away from it for a delay that doubles with
 * each repeat failure.
 *
 * A failure is a repeat unless the source, after it was taken back, served for longer than it was
 * kept away without a window that found it too slow: one unbroken spell of good service. A spell
 * belongs to the source, not to a stream, because a pipe opens a new stream after each fork.
 */
export class ReclaimBackoff {
  /** Failures in a row, without a long enough spell of good service between them. */
  #failures = 0
  /** The delay after the last failure. */
  #delayMs = 0
  #notBefore = 0
  /** The start of the current spell of good service. */
  #clearSince = 0
  /** The longest such spell since the last failure. */
  #clearMs = 0
  #supplyRate: number | undefined

  /** `baseMs` is the delay after a first failure; it doubles with each repeat, up to `maxMs`. */
  constructor(
    private readonly baseMs: number,
    private readonly maxMs: number,
  ) {}

  /** Switch-up and selection stay away from the source at `now`. */
  keptAway(now: number): boolean {
    return now < this.#notBefore
  }

  /** The supply rate (blocks for each millisecond of wait) at the last failure, if one occurred. */
  get supplyRate(): number | undefined {
    return this.#supplyRate
  }

  /** The pipe starts to read the source at `now`: a spell of good service starts. */
  takenBack(now: number): void {
    this.#clearSince = now
  }

  /** A window that started at `since` found the source too slow at `now`. */
  foundSlow(since: number, now: number): void {
    this.#clearMs = Math.max(this.#clearMs, since - this.#clearSince)
    this.#clearSince = now
  }

  /** The pipe left the source for being too slow at `now`. Returns how long it stays away. */
  fail(supplyRate: number, now: number): number {
    // It kept up for long enough: not a repeat.
    if (this.#clearMs > this.#delayMs) {
      this.#failures = 0
    }

    // Double the last delay, not a power of 2: a power overflows when a source fails often, and
    // with a zero base it is not a number.
    const delayMs = this.#failures === 0 ? this.baseMs : this.#delayMs * 2
    this.#delayMs = Math.min(delayMs, this.maxMs)
    this.#failures += 1
    this.#notBefore = now + this.#delayMs
    this.#clearMs = 0
    this.#supplyRate = supplyRate

    return this.#delayMs
  }

  /** Stop the stay-away at `now`. */
  release(now: number): void {
    this.#notBefore = now
  }
}
