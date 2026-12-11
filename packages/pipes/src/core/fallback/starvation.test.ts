import { describe, expect, it } from 'vitest'

import { StarvationWindow } from './starvation.js'

// Windows that open at t=0 with the frontier at 1000 and the reference at 2000, on a chain at
// 10 blocks/s. Each judgement comes after 200 s of wait on the source, with an instant consumer.
const rules = { headroom: 2, slowdownGraceMs: 900_000, paceShown: true }

function window(slowMs = 0): StarvationWindow {
  const w = new StarvationWindow({ at: 0, frontier: 1000, reference: 2000 }, slowMs)
  w.add(200_000, 0)

  return w
}

describe('StarvationWindow', () => {
  it('adds up the wait and the consumer time, and is due past the limit', () => {
    const w = new StarvationWindow({ at: 0, frontier: 0, reference: 0 })
    w.add(100_000, 5000)
    w.add(80_000, 5000)

    expect([w.waitMs, w.consumerMs]).toEqual([180_000, 10_000])
    expect(w.due(180_000)).toBe(false)

    w.add(1, 0)
    expect(w.due(180_000)).toBe(true)
  })

  it.for([
    // name, frontier advance, slowMs so far, rules, outcome, slowMs for the next window
    ['a source faster than the chain passes', 3000, 100_000, rules, 'passed', 0],
    ['a slower one is allowed a slowdown', 1000, 0, rules, 'slowdown', 200_000],
    ['the slowdown adds up across windows', 1000, 600_000, rules, 'slowdown', 800_000],
    ['up to slowdownGraceMs exactly', 1000, 700_000, rules, 'slowdown', 900_000],
    ['until it is longer than slowdownGraceMs', 1000, 800_000, rules, 'too_slow', 1_000_000],
    ['no slowdown without blocks', 0, 0, rules, 'too_slow', 200_000],
    ['no slowdown without the pace shown on the read', 1000, 0, { ...rules, paceShown: false }, 'too_slow', 200_000],
    ['no slowdown with slowdownGraceMs: 0', 1000, 0, { ...rules, slowdownGraceMs: 0 }, 'too_slow', 200_000],
  ] as const)('%s', ([, advance, slowMs, r, outcome, nextSlowMs]) => {
    const judgement = window(slowMs).judge({ at: 200_000, frontier: 1000 + advance, reference: 4000 }, r)

    expect(judgement.outcome).toBe(outcome)
    expect(judgement.slowMs).toBe(nextSlowMs)
    expect(judgement.supplyRate).toBe(advance / 200_000)
  })

  it('judges with the consumer time and the headroom', () => {
    // 3000 blocks in 200 s of wait (15/s, 1.5x the chain), the consumer at 2x: too slow.
    const w = new StarvationWindow({ at: 0, frontier: 1000, reference: 2000 })
    w.add(200_000, 150_000)
    const judgement = w.judge({ at: 350_000, frontier: 4000, reference: 5500 }, { ...rules, paceShown: false })

    expect(judgement.outcome).toBe('too_slow')
    expect(judgement.pace.shortfall).toBe('too_slow_for_pipeline')
    expect(judgement.pace.consumerTooSlow).toBe(false)
    expect(judgement.pace.headroom).toBe(2)
  })
})
