import { describe, expect, it } from 'vitest'

import { ReclaimBackoff } from './reclaim.js'

const MIN = 60_000

/** The delays of failures in a row, each one just after the source was taken back. */
function delaysInARow(backoff: ReclaimBackoff, count: number): number[] {
  return Array.from({ length: count }, (_, k) => {
    backoff.driven(k * 1000)

    return backoff.fail(0, k * 1000 + 1)
  })
}

describe('ReclaimBackoff', () => {
  it('keeps the source away for the base delay after a first failure', () => {
    const b = new ReclaimBackoff(MIN, 16 * MIN)

    expect(b.keptAway(0)).toBe(false)
    expect(b.fail(0.001, 1000)).toBe(MIN)
    expect(b.keptAway(1000 + MIN - 1)).toBe(true)
    expect(b.keptAway(1000 + MIN)).toBe(false)
    expect(b.supplyRate).toBe(0.001)
  })

  it('doubles the delay on repeats, up to the cap', () => {
    const delays = delaysInARow(new ReclaimBackoff(MIN, 16 * MIN), 7)

    expect(delays).toEqual([1, 2, 4, 8, 16, 16, 16].map((f) => f * MIN))
  })

  it.each([
    [0, 0],
    [0, MIN],
    [MIN, 16 * MIN],
  ])('stays a number however often the source fails (base %d, cap %d)', (base, max) => {
    const b = new ReclaimBackoff(base, max)
    const delays = delaysInARow(b, 1100)
    const last = Math.min(max, base * 16)

    expect(delays.every(Number.isFinite)).toBe(true)
    expect(delays[delays.length - 1]).toBe(last)
    expect(b.keptAway(1_100_000 + last + 1)).toBe(false)
  })

  it.each([
    ['a cap between two doublings', 5 * MIN, [1, 2, 4, 5, 5]],
    ['a cap at the base delay', MIN, [1, 1, 1, 1, 1]],
    ['a cap below the base delay', MIN / 2, [0.5, 0.5, 0.5, 0.5, 0.5]],
  ])('never keeps the source away longer than the cap: %s', (_name, maxMs, factors) => {
    const delays = delaysInARow(new ReclaimBackoff(MIN, maxMs), factors.length)

    expect(delays).toEqual(factors.map((f) => f * MIN))
  })

  it.for([
    // name, earlier windows found too slow [since, judged at], the failing window's start, the
    // delay of the second failure. Taken back at 0; the failing window is judged 20 s after it opened.
    ['a spell longer than the delay forgives', [], 61_000, MIN],
    ['a spell as long as the delay does not', [], 60_000, 2 * MIN],
    ['a window found too slow breaks the spell where it began', [[30_000, 50_000]], 80_000, 2 * MIN],
    ['the longest spell counts, not the last', [[70_000, 80_000]], 100_000, MIN],
    ['a new spell starts when that window was judged', [[10_000, 20_000]], 70_000, 2 * MIN],
    ['and is long enough after it', [[10_000, 20_000]], 85_000, MIN],
  ] as [string, [number, number][], number, number][])('%s', ([, slow, failingSince, delay]) => {
    const b = new ReclaimBackoff(MIN, 16 * MIN)
    // The first failure, kept away for MIN.
    b.fail(0, -1)
    b.driven(0)
    for (const [since, at] of slow) {
      b.foundSlow(since, at)
    }

    const judgedAt = failingSince + 20_000
    b.foundSlow(failingSince, judgedAt)

    expect(b.fail(0, judgedAt)).toBe(delay)
  })

  it('does not carry a spell over a failure', () => {
    const b = new ReclaimBackoff(MIN, 16 * MIN)
    b.driven(0)
    // A 100 s spell, then a first failure.
    b.foundSlow(100_000, 110_000)
    expect(b.fail(0, 110_000)).toBe(MIN)

    // Taken back, and slow again at once: a repeat.
    b.driven(170_000)
    b.foundSlow(171_000, 181_000)
    expect(b.fail(0, 181_000)).toBe(2 * MIN)
  })

  it('starts the spell again when taken back', () => {
    const b = new ReclaimBackoff(MIN, 16 * MIN)
    b.fail(0, 0)
    // Taken back late: the spell counts only from here.
    b.driven(100_000)
    b.foundSlow(150_000, 160_000)

    expect(b.fail(0, 200_000)).toBe(2 * MIN)
  })

  it.for([
    // name, the reads before the failing window [from, to], the delay of the second failure.
    // The failing window opens 1 s into a last read, which starts at 300 s.
    [
      'a spell goes on across reads of the source',
      [
        [60_000, 100_000],
        [100_000, 140_000],
      ],
      MIN,
    ],
    [
      'the time between reads is no service',
      [
        [60_000, 80_000],
        [180_000, 200_000],
      ],
      2 * MIN,
    ],
  ] as [string, [number, number][], number][])('%s', ([, reads, delay]) => {
    const b = new ReclaimBackoff(MIN, 16 * MIN)
    b.fail(0, 0)
    for (const [from, to] of reads) {
      b.driven(from)
      b.paused(to)
    }

    b.driven(300_000)
    b.foundSlow(301_000, 311_000)

    expect(b.fail(0, 311_000)).toBe(delay)
  })

  it('stays away no longer once released', () => {
    const b = new ReclaimBackoff(MIN, 16 * MIN)
    b.fail(0, 0)
    b.release(10)

    expect(b.keptAway(10)).toBe(false)
  })

  it('takes the source back at once with a base delay of 0', () => {
    const b = new ReclaimBackoff(0, 0)

    expect(b.fail(0, 0)).toBe(0)
    expect(b.keptAway(0)).toBe(false)
  })
})
