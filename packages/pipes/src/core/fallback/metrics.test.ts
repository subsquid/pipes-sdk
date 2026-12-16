import { describe, expect, it } from 'vitest'

import { MockGauge } from '~/testing/index.js'

import { FallbackMetrics } from './client.js'
import { registerFallbackMetrics } from './metrics.js'

/** A metrics surface that mimics a real server: gauges are cached by name on re-registration. */
function mockMetrics() {
  const captured = new Map<string, { collect: (this: MockGauge) => void; gauge: MockGauge }>()
  const metrics: any = {
    gauge(config: any) {
      const existing = captured.get(config.name)
      // The node metrics server returns the cached gauge and DROPS the new collect callback.
      if (existing) {
        return existing.gauge
      }

      const gauge = new MockGauge()
      captured.set(config.name, { collect: config.collect, gauge })
      return gauge
    },
  }

  return {
    metrics,
    /** Run every gauge's scrape-time collect callback. */
    scrape() {
      for (const { collect, gauge } of captured.values()) {
        collect.call(gauge)
      }
    },
    calls: (name: string) => captured.get(name)!.gauge.calls,
  }
}

function snapshot(overrides: Partial<FallbackMetrics> = {}): FallbackMetrics {
  return {
    activeIndex: 1,
    switchCount: 2,
    lag: 7,
    sourceLag: 3,
    staleness: 1500,
    chainHead: 100,
    chainStalled: true,
    sources: [
      {
        name: 'portal',
        health: 'unhealthy',
        active: false,
        cause: { check: 'capability', reason: 'http', code: 400, detail: 'capability check failed: http 400, …' },
        refusals: 4,
      },
      { name: 'rpc', health: 'unknown', active: true, servedHeight: 93, claimedHeight: 96, refusals: 0 },
    ],
    pace: undefined,
    ...overrides,
  }
}

describe('registerFallbackMetrics', () => {
  it('exports active source, per-source health, and switch count via collect', () => {
    const m = mockMetrics()
    registerFallbackMetrics(m.metrics, { metrics: () => snapshot() }, 'my-pipe')
    m.scrape()

    expect(m.calls('sqd_fallback_active')).toEqual([
      { labels: { id: 'my-pipe', source: 'portal' }, value: 0 },
      { labels: { id: 'my-pipe', source: 'rpc' }, value: 1 },
    ])

    const health = m.calls('sqd_fallback_source_health')
    // The unhealthy row carries the cause as bounded labels; the request detail is never a label.
    expect(health).toContainEqual({
      labels: { id: 'my-pipe', source: 'portal', state: 'unhealthy', check: 'capability', reason: 'http', code: '400' },
      value: 1,
    })
    expect(health).toContainEqual({
      labels: { id: 'my-pipe', source: 'portal', state: 'healthy', check: '', reason: '', code: '' },
      value: 0,
    })
    expect(health).toContainEqual({
      labels: { id: 'my-pipe', source: 'rpc', state: 'unknown', check: '', reason: '', code: '' },
      value: 1,
    })
    expect(health.every((c) => !JSON.stringify(c).includes('capability check failed'))).toBe(true)

    expect(m.calls('sqd_fallback_switches')).toEqual([{ labels: { id: 'my-pipe' }, value: 2 }])
    expect(m.calls('sqd_fallback_lag_blocks')).toEqual([{ labels: { id: 'my-pipe' }, value: 7 }])
    expect(m.calls('sqd_fallback_staleness_ms')).toEqual([{ labels: { id: 'my-pipe' }, value: 1500 }])
    expect(m.calls('sqd_fallback_chain_stalled')).toEqual([{ labels: { id: 'my-pipe' }, value: 1 }])
  })

  it('exports source lag and the heights each source served and claimed, with no series for an unknown one', () => {
    const m = mockMetrics()
    registerFallbackMetrics(m.metrics, { metrics: () => snapshot() }, 'my-pipe')
    m.scrape()

    expect(m.calls('sqd_fallback_source_lag_blocks')).toEqual([{ labels: { id: 'my-pipe' }, value: 3 }])
    expect(m.calls('sqd_fallback_source_served_height')).toEqual([
      { labels: { id: 'my-pipe', source: 'rpc' }, value: 93 },
    ])
    expect(m.calls('sqd_fallback_source_claimed_height')).toEqual([
      { labels: { id: 'my-pipe', source: 'rpc' }, value: 96 },
    ])
  })

  it('exports the refusals of each source in a row', () => {
    const m = mockMetrics()
    registerFallbackMetrics(m.metrics, { metrics: () => snapshot() }, 'my-pipe')
    m.scrape()

    expect(m.calls('sqd_fallback_source_refusals')).toEqual([
      { labels: { id: 'my-pipe', source: 'portal' }, value: 4 },
      { labels: { id: 'my-pipe', source: 'rpc' }, value: 0 },
    ])
  })

  it('exports the last pace judgement, and no pace series near the tip', () => {
    const m = mockMetrics()
    const pace = {
      source: 'rpc',
      verdict: 'failed_over' as const,
      shortfall: 'slower_than_chain' as const,
      rates: { source: 0.5, chain: 2, consumer: 40, needed: 2.1 },
    }
    let current: FallbackMetrics = snapshot({ pace })
    registerFallbackMetrics(m.metrics, { metrics: () => current }, 'my-pipe')
    m.scrape()

    expect(m.calls('sqd_fallback_pace_verdict')).toEqual([
      { labels: { id: 'my-pipe', source: 'rpc', verdict: 'failed_over', shortfall: 'slower_than_chain' }, value: 1 },
    ])
    expect(m.calls('sqd_fallback_pace_blocks_per_second')).toEqual([
      { labels: { id: 'my-pipe', rate: 'source' }, value: 0.5 },
      { labels: { id: 'my-pipe', rate: 'chain' }, value: 2 },
      { labels: { id: 'my-pipe', rate: 'needed' }, value: 2.1 },
      { labels: { id: 'my-pipe', rate: 'consumer' }, value: 40 },
    ])

    current = snapshot({ pace: undefined, sourceLag: undefined })
    m.scrape()

    // A scrape resets the gauge, so a series that is not set again is gone.
    expect(m.calls('sqd_fallback_pace_verdict')).toEqual([])
    expect(m.calls('sqd_fallback_pace_blocks_per_second')).toEqual([])
    expect(m.calls('sqd_fallback_source_lag_blocks')).toEqual([])
  })

  it('exports every pipe sharing one metrics surface, not just the first', () => {
    // A metrics server caches gauges by name and drops the collect callback of a re-registration,
    // so a second pipe registered the naive way would be invisible — its state silently replaced by
    // the first pipe's on every scrape.
    const m = mockMetrics()
    registerFallbackMetrics(m.metrics, { metrics: () => snapshot({ switchCount: 2 }) }, 'pipe-a')
    registerFallbackMetrics(m.metrics, { metrics: () => snapshot({ switchCount: 9, lag: 42 }) }, 'pipe-b')
    m.scrape()

    expect(m.calls('sqd_fallback_switches')).toEqual([
      { labels: { id: 'pipe-a' }, value: 2 },
      { labels: { id: 'pipe-b' }, value: 9 },
    ])
    expect(m.calls('sqd_fallback_lag_blocks')).toEqual([
      { labels: { id: 'pipe-a' }, value: 7 },
      { labels: { id: 'pipe-b' }, value: 42 },
    ])
    // Per-source series stay separable by pipe too.
    expect(m.calls('sqd_fallback_active')).toEqual([
      { labels: { id: 'pipe-a', source: 'portal' }, value: 0 },
      { labels: { id: 'pipe-a', source: 'rpc' }, value: 1 },
      { labels: { id: 'pipe-b', source: 'portal' }, value: 0 },
      { labels: { id: 'pipe-b', source: 'rpc' }, value: 1 },
    ])
  })

  it('keeps registries of different metrics surfaces independent', () => {
    const a = mockMetrics()
    const b = mockMetrics()
    registerFallbackMetrics(a.metrics, { metrics: () => snapshot({ switchCount: 1 }) }, 'pipe-a')
    registerFallbackMetrics(b.metrics, { metrics: () => snapshot({ switchCount: 5 }) }, 'pipe-b')
    a.scrape()
    b.scrape()

    expect(a.calls('sqd_fallback_switches')).toEqual([{ labels: { id: 'pipe-a' }, value: 1 }])
    expect(b.calls('sqd_fallback_switches')).toEqual([{ labels: { id: 'pipe-b' }, value: 5 }])
  })
})
