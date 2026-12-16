import { describe, expect, it } from 'vitest'

import { SourceSnapshot, StrategyContext, fallbackStrategy } from './strategy.js'

function snap(index: number, health: SourceSnapshot['health'], extra: Partial<SourceSnapshot> = {}): SourceSnapshot {
  return { index, health, active: false, ...extra }
}

function ctx(partial: Partial<StrategyContext> & Pick<StrategyContext, 'event'>): StrategyContext {
  return { sources: [], ...partial }
}

describe('fallbackStrategy', () => {
  it('select: drives the lowest-index healthy or unknown source', () => {
    const strategy = fallbackStrategy()
    const command = strategy(
      ctx({ event: { type: 'select' }, sources: [snap(0, 'unhealthy'), snap(1, 'unknown'), snap(2, 'healthy')] }),
    )

    expect(command).toEqual({ action: 'use', index: 1 })
  })

  it('select: passes over a source behind the pipe while another is eligible', () => {
    const strategy = fallbackStrategy()
    const sources = [snap(0, 'healthy', { behind: true }), snap(1, 'unknown')]

    const command = strategy(ctx({ event: { type: 'select' }, sources }))

    expect(command).toEqual({ action: 'use', index: 1 })
  })

  it('select: passes over a source exhausted in this round while another is eligible', () => {
    const strategy = fallbackStrategy()
    const sources = [snap(0, 'unknown', { exhausted: true }), snap(1, 'unhealthy'), snap(2, 'unknown')]

    const command = strategy(ctx({ event: { type: 'select' }, sources }))

    expect(command).toEqual({ action: 'use', index: 2 })
  })

  it('select: prefers a source that failed in this round to one behind the pipe', () => {
    const strategy = fallbackStrategy()
    const sources = [snap(0, 'unknown', { behind: true }), snap(1, 'unknown', { exhausted: true })]

    const command = strategy(ctx({ event: { type: 'select' }, sources }))

    expect(command).toEqual({ action: 'use', index: 1 })
  })

  it('select: rotates among sources behind the pipe when no other is eligible', () => {
    const strategy = fallbackStrategy()
    const sources = [snap(0, 'unknown', { behind: true, exhausted: true }), snap(1, 'unknown', { behind: true })]

    const command = strategy(ctx({ event: { type: 'select' }, sources }))

    expect(command).toEqual({ action: 'use', index: 1 })
  })

  it('select: drives the lowest-index source again when every eligible one is exhausted', () => {
    const strategy = fallbackStrategy()
    const sources = [snap(0, 'unknown', { exhausted: true }), snap(1, 'unknown', { exhausted: true })]

    const command = strategy(ctx({ event: { type: 'select' }, sources }))

    expect(command).toEqual({ action: 'use', index: 0 })
  })

  it('select: drives a source behind the pipe when it is the only eligible one', () => {
    const strategy = fallbackStrategy()
    const sources = [snap(0, 'healthy', { behind: true }), snap(1, 'unhealthy')]

    const command = strategy(ctx({ event: { type: 'select' }, sources }))

    expect(command).toEqual({ action: 'use', index: 0 })
  })

  it('select: passes over a kept-away source while another is eligible', () => {
    const strategy = fallbackStrategy()
    const sources = [snap(0, 'healthy', { keptAway: true }), snap(1, 'unknown')]

    const command = strategy(ctx({ event: { type: 'select' }, sources }))

    expect(command).toEqual({ action: 'use', index: 1 })
  })

  it('select: drives a kept-away source when no other is eligible', () => {
    const strategy = fallbackStrategy()
    const sources = [snap(0, 'healthy', { keptAway: true }), snap(1, 'unhealthy')]

    const command = strategy(ctx({ event: { type: 'select' }, sources }))

    expect(command).toEqual({ action: 'use', index: 0 })
  })

  it('select: prefers a kept-away source that has not failed in this round to one that has', () => {
    const strategy = fallbackStrategy()
    const sources = [snap(0, 'unknown', { exhausted: true }), snap(1, 'unknown', { keptAway: true })]

    const command = strategy(ctx({ event: { type: 'select' }, sources }))

    expect(command).toEqual({ action: 'use', index: 1 })
  })

  it('select: drives a source that is not kept away when every one has failed in this round', () => {
    const strategy = fallbackStrategy()
    const sources = [snap(0, 'unknown', { exhausted: true, keptAway: true }), snap(1, 'unknown', { exhausted: true })]

    const command = strategy(ctx({ event: { type: 'select' }, sources }))

    expect(command).toEqual({ action: 'use', index: 1 })
  })

  it('select: holds while all sources are down and the timeout has not elapsed', () => {
    const strategy = fallbackStrategy({ allDownTimeoutMs: 1000 })
    const command = strategy(ctx({ event: { type: 'select' }, sources: [snap(0, 'unhealthy')], allDownMs: 500 }))

    expect(command).toEqual({ action: 'hold' })
  })

  it('select: aborts once the all-down timeout elapses', () => {
    const strategy = fallbackStrategy({ allDownTimeoutMs: 1000 })
    const command = strategy(ctx({ event: { type: 'select' }, sources: [snap(0, 'unhealthy')], allDownMs: 1000 }))

    expect(command).toEqual({ action: 'abort' })
  })

  it('batch: fails over on the lagging verdict', () => {
    const strategy = fallbackStrategy()
    const base = { activeIndex: 0, sources: [snap(0, 'healthy', { active: true })] }

    expect(strategy(ctx({ ...base, event: { type: 'batch', lagging: false, stale: false } }))).toEqual({
      action: 'hold',
    })
    expect(strategy(ctx({ ...base, event: { type: 'batch', lagging: true, stale: false } }))).toEqual({
      action: 'failover',
      verdict: 'lagging',
    })
  })

  it('batch: eagerly reclaims a recovered higher-preference source; onFailureOnly does not', () => {
    const sources = [snap(0, 'healthy', { probationServed: true }), snap(1, 'healthy', { active: true })]
    const batch = { event: { type: 'batch', lagging: false, stale: false } as const, activeIndex: 1, sources }

    expect(fallbackStrategy()(ctx(batch))).toEqual({ action: 'use', index: 0 })
    expect(fallbackStrategy({ preferPrimary: 'onFailureOnly' })(ctx(batch))).toEqual({ action: 'hold' })
  })

  it.each([
    { switchUpProbationMs: undefined, probationServed: false, command: { action: 'hold' } },
    { switchUpProbationMs: undefined, probationServed: true, command: { action: 'use', index: 0 } },
    { switchUpProbationMs: 0, probationServed: false, command: { action: 'use', index: 0 } },
  ])(
    'batch: reclaims with switchUpProbationMs $switchUpProbationMs and probation served $probationServed',
    ({ switchUpProbationMs, probationServed, command }) => {
      const sources = [snap(0, 'healthy', { probationServed }), snap(1, 'healthy', { active: true })]
      const batch = { event: { type: 'batch', lagging: false, stale: false } as const, activeIndex: 1, sources }

      expect(fallbackStrategy({ switchUpProbationMs })(ctx(batch))).toEqual(command)
    },
  )

  it.each([
    { case: 'the source driven last is readable', last: snap(1, 'unknown', { lastDriven: true }), index: 1 },
    { case: 'the source driven last failed', last: snap(1, 'unhealthy', { lastDriven: true }), index: 0 },
    {
      case: 'the source driven last failed in this round',
      last: snap(1, 'unknown', { lastDriven: true, exhausted: true }),
      index: 0,
    },
  ])('select: avoids a more-preferred source on probation when $case', ({ last, index }) => {
    const sources = [snap(0, 'unknown'), last, snap(2, 'unknown')]

    expect(fallbackStrategy()(ctx({ event: { type: 'select' }, sources }))).toEqual({ action: 'use', index })
  })

  it.each([
    { options: { switchUpProbationMs: 0 }, served: false },
    { options: { preferPrimary: 'onFailureOnly' as const }, served: false },
    { options: {}, served: true },
  ])('select: takes the most-preferred source with $options and probation served $served', ({ options, served }) => {
    const sources = [snap(0, 'unknown', { probationServed: served }), snap(1, 'unknown', { lastDriven: true })]

    expect(fallbackStrategy(options)(ctx({ event: { type: 'select' }, sources }))).toEqual({ action: 'use', index: 0 })
  })

  it('batch: does not reclaim a source that failed in this round', () => {
    const sources = [snap(0, 'healthy', { exhausted: true }), snap(1, 'healthy', { active: true })]
    const batch = { event: { type: 'batch', lagging: false, stale: false } as const, activeIndex: 1, sources }

    expect(fallbackStrategy()(ctx(batch))).toEqual({ action: 'hold' })
  })

  it('batch: a source that answers without progressing is stale too — hand off if anything is ahead', () => {
    // A finalized-only source parked at its frontier keeps answering (empty batches), so the stall
    // ticker never fires; the boundary verdict is what catches it.
    const strategy = fallbackStrategy()
    const stalled = {
      event: { type: 'batch', lagging: false, stale: true } as const,
      activeIndex: 0,
      cursor: { number: 50, hash: '0x50' },
    }

    expect(
      strategy(ctx({ ...stalled, sources: [snap(0, 'healthy', { active: true }), snap(1, 'healthy', { head: 60 })] })),
    ).toEqual({ action: 'failover', verdict: 'stale' })
    // Nothing ahead ⇒ everyone is equally stuck; churning would not help.
    expect(
      strategy(ctx({ ...stalled, sources: [snap(0, 'healthy', { active: true }), snap(1, 'healthy', { head: 50 })] })),
    ).toEqual({ action: 'hold' })
  })

  it('batch: does not reclaim a kept-away source', () => {
    const sources = [snap(0, 'healthy', { keptAway: true }), snap(1, 'healthy', { active: true })]
    const batch = { event: { type: 'batch', lagging: false, stale: false } as const, activeIndex: 1, sources }

    expect(fallbackStrategy()(ctx(batch))).toEqual({ action: 'hold' })
  })

  it.each([
    // name, the other sources, the command for an active source at a supply rate of 2
    ['another source is not kept away', [snap(1, 'unknown')], { action: 'failover', verdict: 'tooSlow' }],
    [
      'one of several is not kept away',
      [snap(1, 'healthy', { keptAway: true, supplyRate: 5 }), snap(2, 'unknown')],
      { action: 'failover', verdict: 'tooSlow' },
    ],
    [
      'all kept away, one was faster',
      [snap(1, 'healthy', { keptAway: true, supplyRate: 1 }), snap(2, 'healthy', { keptAway: true, supplyRate: 3 })],
      { action: 'failover', verdict: 'tooSlow', backTo: 2 },
    ],
    [
      'all kept away, the fastest, not the first faster',
      [snap(1, 'healthy', { keptAway: true, supplyRate: 3 }), snap(2, 'healthy', { keptAway: true, supplyRate: 4 })],
      { action: 'failover', verdict: 'tooSlow', backTo: 2 },
    ],
    [
      'all kept away, the fastest first',
      [snap(1, 'healthy', { keptAway: true, supplyRate: 4 }), snap(2, 'healthy', { keptAway: true, supplyRate: 3 })],
      { action: 'failover', verdict: 'tooSlow', backTo: 1 },
    ],
    [
      'all kept away, none faster',
      [snap(1, 'healthy', { keptAway: true, supplyRate: 1 }), snap(2, 'healthy', { keptAway: true, supplyRate: 2 })],
      { action: 'hold' },
    ],
    ['all kept away, one with no rate', [snap(1, 'healthy', { keptAway: true })], { action: 'hold' }],
    ['an unhealthy source does not count', [snap(1, 'unhealthy')], { action: 'hold' }],
    ['a behind source does not count', [snap(1, 'healthy', { behind: true })], { action: 'hold' }],
    [
      'every other source exhausted',
      [snap(1, 'healthy', { exhausted: true })],
      { action: 'failover', verdict: 'tooSlow' },
    ],
    [
      'every other source exhausted, kept away and slower',
      [snap(1, 'healthy', { exhausted: true, keptAway: true, supplyRate: 1 })],
      { action: 'hold' },
    ],
    [
      'an exhausted source waits for an untried one',
      [snap(1, 'healthy', { exhausted: true }), snap(2, 'healthy', { keptAway: true, supplyRate: 1 })],
      { action: 'hold' },
    ],
    [
      'all kept away, the faster one behind',
      [
        snap(1, 'healthy', { keptAway: true, supplyRate: 1 }),
        snap(2, 'healthy', { keptAway: true, supplyRate: 5, behind: true }),
      ],
      { action: 'hold' },
    ],
    [
      'all kept away, the faster one exhausted',
      [
        snap(1, 'healthy', { keptAway: true, supplyRate: 3 }),
        snap(2, 'healthy', { keptAway: true, supplyRate: 5, exhausted: true }),
      ],
      { action: 'failover', verdict: 'tooSlow', backTo: 1 },
    ],
    ['no other source', [], { action: 'hold' }],
  ] as [string, SourceSnapshot[], unknown][])('batch: a source found too slow, %s', (_name, others, expected) => {
    const sources = [snap(0, 'healthy', { active: true }), ...others]
    const event = { type: 'batch', lagging: false, stale: false, tooSlow: { supplyRate: 2 } } as const

    expect(fallbackStrategy()(ctx({ event, activeIndex: 0, sources }))).toEqual(expected)
  })

  it('batch: the lagging and stale verdicts come before a source found too slow', () => {
    const sources = [snap(0, 'healthy', { active: true }), snap(1, 'healthy', { keptAway: true, head: 60 })]
    const tooSlow = { supplyRate: 2 }
    const cursor = { number: 50, hash: '0x50' }
    const decide = (lagging: boolean, stale: boolean) =>
      fallbackStrategy()(ctx({ event: { type: 'batch', lagging, stale, tooSlow }, activeIndex: 0, sources, cursor }))

    expect(decide(true, true)).toEqual({ action: 'failover', verdict: 'lagging' })
    expect(decide(false, true)).toEqual({ action: 'failover', verdict: 'stale' })
    expect(decide(false, false)).toEqual({ action: 'hold' })
  })

  it('batch: never reclaims a source detection has ruled behind', () => {
    // Whether a source is too far behind to take over is a detection verdict (it owns the
    // thresholds and the reason the source was abandoned); the strategy only acts on it.
    const strategy = fallbackStrategy()
    const batch = {
      event: { type: 'batch', lagging: false, stale: false } as const,
      activeIndex: 1,
      cursor: { number: 105, hash: '0x105' },
    }

    expect(
      strategy(
        ctx({
          ...batch,
          sources: [snap(0, 'healthy', { behind: true }), snap(1, 'healthy', { active: true })],
        }),
      ),
    ).toEqual({ action: 'hold' })
    // Not behind ⇒ reclaimed as usual, even while trailing the cursor by ordinary jitter.
    expect(
      strategy(
        ctx({
          ...batch,
          sources: [
            snap(0, 'healthy', { head: 104, probationServed: true }),
            snap(1, 'healthy', { active: true, head: 130 }),
          ],
        }),
      ),
    ).toEqual({ action: 'use', index: 0 })
  })

  it('stall: fails over on the stale verdict only when a fresher source is ahead', () => {
    const strategy = fallbackStrategy()
    const stalled = {
      event: { type: 'stall', stale: true } as const,
      activeIndex: 0,
      cursor: { number: 50, hash: '0x50' },
    }

    // Everyone stuck at our own height — chain stall, churning would not help.
    expect(
      strategy(ctx({ ...stalled, sources: [snap(0, 'healthy', { active: true }), snap(1, 'healthy', { head: 50 })] })),
    ).toEqual({ action: 'hold' })
    // A standby is ahead — the active source is the stale one.
    expect(
      strategy(ctx({ ...stalled, sources: [snap(0, 'healthy', { active: true }), snap(1, 'healthy', { head: 60 })] })),
    ).toEqual({ action: 'failover', verdict: 'stale' })
  })
})
