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
    })
  })

  it('batch: eagerly reclaims a recovered higher-preference source; onFailureOnly does not', () => {
    const sources = [snap(0, 'healthy'), snap(1, 'healthy', { active: true })]
    const batch = { event: { type: 'batch', lagging: false, stale: false } as const, activeIndex: 1, sources }

    expect(fallbackStrategy()(ctx(batch))).toEqual({ action: 'use', index: 0 })
    expect(fallbackStrategy({ preferPrimary: 'onFailureOnly' })(ctx(batch))).toEqual({ action: 'hold' })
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
    ).toEqual({ action: 'failover' })
    // Nothing ahead ⇒ everyone is equally stuck; churning would not help.
    expect(
      strategy(ctx({ ...stalled, sources: [snap(0, 'healthy', { active: true }), snap(1, 'healthy', { head: 50 })] })),
    ).toEqual({ action: 'hold' })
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
          sources: [snap(0, 'healthy', { head: 104 }), snap(1, 'healthy', { active: true, head: 130 })],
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
    ).toEqual({ action: 'failover' })
  })
})
