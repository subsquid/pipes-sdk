import { describe, expect, it, vi } from 'vitest'

import { BlockRef, ForkException, StreamData } from '~/portal-client/index.js'
import { StubPortalClient } from '~/testing/stub-portal.js'

import { defaultLogger } from '../logger.js'
import { BlockCursor } from '../types.js'
import { ProbeResult } from './capability.js'
import { FallbackClient, FallbackClientOptions, FallbackClientSource, FallbackMetrics } from './client.js'
import { capabilityFailure } from './diagnostics.js'

/**
 * Unit tests for the fallback meta-client, using mock `BlockStreamClient`s (async generators
 * yielding raw `StreamData` batches). No HTTP is mocked here; the Portal/RPC clients are exercised
 * separately.
 */

/** Keep the default cause-logging (warn) out of the test output. */
const silent = defaultLogger({ level: 'silent' })

function cursor(n: number, hash = `0x${n}`): BlockRef {
  return { number: n, hash }
}

type WireBlock = { header: { number: number; hash: string } }

function emptyBatch(): StreamData<WireBlock> {
  return {
    blocks: [],
    head: {},
    meta: { bytes: 0, requestedFromBlock: 0, lastBlockReceivedAt: new Date(), requests: {} },
  }
}

function batch(n: number, opts: { hash?: string; finalized?: number } = {}): StreamData<WireBlock> {
  return {
    blocks: [{ header: { number: n, hash: opts.hash ?? `0x${n}` } }],
    head: opts.finalized != null ? { finalized: { number: opts.finalized, hash: `0x${opts.finalized}` } } : {},
    meta: { bytes: 0, requestedFromBlock: n, lastBlockReceivedAt: new Date(), requests: {} },
  }
}

type StreamFn = (query: any) => AsyncGenerator<StreamData<WireBlock>>
type HeadFn = () => Promise<BlockRef | undefined>

type MockSource = FallbackClientSource & { reads: any[] }

/** A source over a stub client; `reads` records every `getStream` query it received. */
function source(name: string, stream: StreamFn, getHead?: HeadFn): MockSource {
  const client = new StubPortalClient(stream, { url: `http://${name}.invalid` })
  vi.spyOn(client, 'getHead').mockImplementation(getHead ?? (async () => undefined))

  return { name, client, reads: client.reads }
}

const QUERY: any = { type: 'evm', fromBlock: 0 }

function fallback(
  sources: FallbackClientSource[],
  detection?: FallbackClientOptions['detection'],
  extra?: Partial<FallbackClientOptions>,
): FallbackClient {
  // Probes default off in these tests — the generic probe issues real `getStream` slices, which
  // would pollute the mocks' read records. Probe behavior is exercised via per-source overrides.
  // Probation is off too: the reclaim tests do not wait for it. The probation tests set it.
  return new FallbackClient({
    sources,
    detection: { capabilityProbe: false, ...detection },
    logger: silent,
    ...extra,
    strategy: { switchUpProbationMs: 0, ...extra?.strategy },
  })
}

/** The active source when each batch arrived, by client: the client reports none once the stream ends. */
const activeAtBatch = new WeakMap<FallbackClient, number | undefined>()

async function collect(
  fb: FallbackClient,
  query: any = QUERY,
  options?: { abort?: AbortSignal; finalized?: boolean },
): Promise<number[]> {
  const out: number[] = []
  const abort = options?.abort
  const streamOptions = options ? { finalized: options.finalized, request: abort ? { abort } : undefined } : undefined
  for await (const b of fb.getStream(query, streamOptions)) {
    out.push(...b.blocks.map((x: any) => x.header.number))
    activeAtBatch.set(fb, fb.metrics().activeIndex)
  }
  return out
}

/** The source that served the last batch. */
function servedLast(fb: FallbackClient): number | undefined {
  return activeAtBatch.get(fb)
}

/** A probe verdict of a source that could not answer. */
const RATE_LIMITED: ProbeResult = {
  ok: false,
  cause: { check: 'liveness', reason: 'http', code: 429, detail: 'liveness check failed: http 429' },
}

/** Never resolves — models a source whose request hangs forever. */
const hang = (): Promise<never> => new Promise<never>(() => {})
/** Resolves after `ms` — models a slow request / a bounded delay before an error. */
const wait = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms))

describe('FallbackClient — supervisor', () => {
  it('drives the lowest-index source; standbys are untouched', async () => {
    const s0 = source('s0', async function* () {
      yield batch(1)
      yield batch(2)
    })
    const s1 = source('s1', async function* () {
      yield batch(99)
    })
    const fb = fallback([s0, s1])

    expect(await collect(fb)).toEqual([1, 2])
    expect(s1.reads).toHaveLength(0)
  })

  it('resumes the next source just past the last delivered block on a non-fork error', async () => {
    const s0 = source('s0', async function* () {
      yield batch(1)
      yield batch(2)
      throw new Error('boom')
    })
    const s1 = source('s1', async function* () {
      yield batch(3)
    })
    const fb = fallback([s0, s1])

    expect(await collect(fb)).toEqual([1, 2, 3])
    expect(s1.reads).toHaveLength(1)
    expect(s1.reads[0]).toMatchObject({ fromBlock: 3, parentBlockHash: '0x2' })
  })

  it('cascades through multiple failing sources', async () => {
    const s0 = source('s0', async function* () {
      yield batch(1)
      throw new Error('e0')
    })
    const s1 = source('s1', async function* () {
      throw new Error('e1')
    })
    const s2 = source('s2', async function* () {
      yield batch(2)
    })
    const fb = fallback([s0, s1, s2])

    expect(await collect(fb)).toEqual([1, 2])
    expect(s1.reads[0]).toMatchObject({ fromBlock: 2, parentBlockHash: '0x1' })
    expect(s2.reads[0]).toMatchObject({ fromBlock: 2, parentBlockHash: '0x1' })
  })

  it('propagates ForkException instead of switching', async () => {
    const s0 = source('s0', async function* () {
      yield batch(1)
      throw new ForkException([cursor(1)], { fromBlock: 2, parentBlockHash: '0x1' })
    })
    const s1 = source('s1', async function* () {
      yield batch(99)
    })
    const fb = fallback([s0, s1])

    const seen: number[] = []
    await expect(
      (async () => {
        for await (const b of fb.getStream(QUERY)) {
          seen.push(...b.blocks.map((x: any) => x.header.number))
        }
      })(),
    ).rejects.toBeInstanceOf(ForkException)
    expect(seen).toEqual([1])
    expect(s1.reads).toHaveLength(0)
  })

  it('passes batch heads through untouched — the finalized watermark is the PortalStream’s job', async () => {
    // Unlike the pre-facade supervisor, the client does NOT own the monotonic finalized watermark:
    // the consuming PortalStream clamps every batch (source switches included). This guards that the
    // client stays a pure pass-through, so the clamp happens exactly once, in one place.
    const s0 = source('s0', async function* () {
      yield batch(1, { finalized: 2 })
      throw new Error('s0 down')
    })
    const s1 = source('s1', async function* () {
      yield batch(3, { finalized: 1 }) // shallower head right after the switch — passed through as-is
    })
    const fb = fallback([s0, s1])

    const finalizedSeen: (number | undefined)[] = []
    for await (const b of fb.getStream(QUERY)) {
      finalizedSeen.push(b.head.finalized?.number)
    }

    expect(finalizedSeen).toEqual([2, 1])
  })

  it('propagates a ForkException thrown by a source reached AFTER a switch (fork straddles the switch)', async () => {
    const s0 = source('s0', async function* () {
      yield batch(1)
      throw new Error('s0 down') // non-fork error → fail over to s1
    })
    // s1 resumes at the last delivered block and detects a reorg right there. A fork thrown by the
    // switched-in source must propagate untouched (the target/consumer rewinds), never trigger
    // another source switch.
    const s1 = source('s1', async function* () {
      throw new ForkException([cursor(1)], { fromBlock: 2, parentBlockHash: '0x1' })
    })
    const fb = fallback([s0, s1])

    const seen: number[] = []
    await expect(
      (async () => {
        for await (const b of fb.getStream(QUERY)) {
          seen.push(...b.blocks.map((x: any) => x.header.number))
        }
      })(),
    ).rejects.toBeInstanceOf(ForkException)
    expect(seen).toEqual([1]) // s0's block delivered; then s1's fork propagated
  })

  it('reclaims a recovered higher-preference source once its capability probe confirms it', async () => {
    let now = 0
    let s0reads = 0
    let probes = 0
    const s0 = {
      ...source(
        's0',
        async function* () {
          s0reads++
          if (s0reads === 1) {
            throw new Error('s0 down') // initial failure → fail over to s1
          }
          yield batch(50) // reclaimed after the probe confirms capability
        },
        async () => cursor(100),
      ),
      probeCapability: async () => {
        probes++
        return { ok: true }
      },
    }
    const s1 = source('s1', async function* () {
      for (let n = 1; n <= 6; n++) {
        yield batch(n)
        now += 100 // advance the (injected) clock so s0's cooldown elapses between batches
      }
    })

    const fb = fallback([s0, s1], {
      clock: () => now,
      cooldownMs: 50,
      capabilityProbeIntervalMs: 0,
      headTtlMs: 0,
      livenessRecoverThreshold: 1, // one successful probe is enough to confirm + recover
    })

    const out = await collect(fb)

    expect(probes).toBeGreaterThan(0) // the standby s0 was probed
    expect(out).toContain(50) // and reclaimed once healthy
    expect(fb.metrics().switchCount).toBe(2) // s0 → s1 (failover) → s0 (switch-up)
  })

  it('eager: reclaims a recovered probe-less higher-preference source via head-poll liveness alone', async () => {
    let now = 0
    let s0reads = 0
    // s0 has NO capability probe — its recovery must come from head-poll liveness only (the head
    // fetch doubles as the liveness signal that promotes a probe-less source back to healthy).
    const s0 = source(
      's0',
      async function* () {
        s0reads++
        if (s0reads === 1) {
          throw new Error('s0 down') // initial failure → fail over to s1
        }
        yield batch(50) // reclaimed once head-poll liveness promotes it
      },
      async () => cursor(50),
    )
    const s1 = source('s1', async function* () {
      for (let n = 1; n <= 6; n++) {
        yield batch(n)
        now += 100 // advance clock so s0's cooldown elapses and it gets head-polled between batches
      }
    })

    const fb = fallback([s0, s1], {
      clock: () => now,
      cooldownMs: 50,
      headTtlMs: 0,
      livenessRecoverThreshold: 1, // one head-poll liveness pass is enough for a probe-less source
      maxLagBlocks: null,
      maxStalenessMs: null,
    })

    const out = await collect(fb)

    expect(out).toContain(50) // s0 reclaimed without ever running a capability probe
    expect(fb.metrics().switchCount).toBe(2) // s0 → s1 (failover) → s0 (switch-up)
  })

  it('onFailureOnly: does not switch up to a recovered higher-preference source', async () => {
    let now = 0
    let s0reads = 0
    const s0 = {
      ...source('s0', async function* () {
        s0reads++
        if (s0reads === 1) {
          throw new Error('s0 down')
        }
        yield batch(50) // would be reclaimed under 'eager' — must NOT be under 'onFailureOnly'
      }),
      probeCapability: async () => ({ ok: true }),
    }
    const s1 = source('s1', async function* () {
      for (let n = 1; n <= 4; n++) {
        yield batch(n)
        now += 100
      }
    })

    const fb = fallback(
      [s0, s1],
      { clock: () => now, cooldownMs: 50, capabilityProbeIntervalMs: 0, headTtlMs: 0, livenessRecoverThreshold: 1 },
      { strategy: { preferPrimary: 'onFailureOnly' } }, // sticky: only switch on failure, never reclaim
    )

    const out = await collect(fb)

    expect(out).toEqual([1, 2, 3, 4]) // stayed on s1 the whole time
    expect(out).not.toContain(50) // s0 never reclaimed
    expect(fb.metrics().switchCount).toBe(1) // only the initial failover — no switch-up
  })

  it('does not switch up to a standby whose capability probe keeps failing', async () => {
    let now = 0
    let probes = 0
    const s0 = {
      ...source(
        's0',
        async function* () {
          throw new Error('s0 down') // always fails the real query
        },
        async () => cursor(100),
      ),
      probeCapability: async () => {
        probes++
        // reachable-but-incapable: never confirms, and reports a classified cause
        return { ok: false, cause: { check: 'capability' as const, reason: 'http' as const, code: 400, detail: 'x' } }
      },
    }
    const s1 = source('s1', async function* () {
      for (let n = 1; n <= 4; n++) {
        yield batch(n)
        now += 100
      }
    })

    const fb = fallback([s0, s1], {
      clock: () => now,
      cooldownMs: 50,
      capabilityProbeIntervalMs: 0,
      headTtlMs: 0,
      livenessRecoverThreshold: 1,
    })

    const out = await collect(fb)

    expect(probes).toBeGreaterThan(0) // s0 was probed but never confirmed
    expect(out).toEqual([1, 2, 3, 4]) // stayed on s1 the whole time
    expect(fb.metrics().switchCount).toBe(1) // only the initial failover — no churn back to s0
  })

  it('survives a capability probe that throws synchronously (fails as capability, flag not stranded)', async () => {
    let now = 0
    let probes = 0
    const s0 = {
      ...source(
        's0',
        async function* () {
          throw new Error('s0 down') // always fails the real query
        },
        async () => cursor(100),
      ),
      // A misbehaving custom probe that throws *synchronously*, before returning a Promise.
      probeCapability: (() => {
        probes++
        throw new Error('sync boom')
      }) as any,
    }
    const s1 = source('s1', async function* () {
      for (let n = 1; n <= 4; n++) {
        yield batch(n)
        now += 100
      }
    })

    const fb = fallback([s0, s1], {
      clock: () => now,
      cooldownMs: 50,
      capabilityProbeIntervalMs: 0,
      headTtlMs: 0,
      livenessRecoverThreshold: 1,
    })

    const out = await collect(fb)

    // A synchronous throw escaping #maybeProbeCapability would stall the read loop (and strand
    // #capabilityProbing at true). Normalizing it into a rejection keeps the supervisor streaming
    // s1 to completion, and the probe having run proves the fire-and-forget path executed.
    expect(probes).toBeGreaterThan(0)
    expect(out).toEqual([1, 2, 3, 4])
    expect(fb.metrics().switchCount).toBe(1) // never churned back to the incapable s0
  })

  it('throws AllSourcesDown after a finite timeout', async () => {
    const down: StreamFn = async function* () {
      throw new Error('down')
    }
    const fb = fallback(
      [source('s0', down), source('s1', down)],
      { allDownPollMs: 1 },
      { strategy: { allDownTimeoutMs: 0 } },
    )

    await expect(collect(fb)).rejects.toThrowError(/all fallback data sources/)
  })

  it('times out an outage longer than the cooldown, though each source comes back and fails again', async () => {
    const down: StreamFn = async function* () {
      throw new Error('down')
    }
    const fb = fallback(
      [source('s0', down), source('s1', down)],
      { allDownPollMs: 1, cooldownMs: 20 },
      { strategy: { allDownTimeoutMs: 50 } },
    )
    const stop = new AbortController()
    const backstop = setTimeout(() => stop.abort(), 1000)

    const read = collect(fb, QUERY, { abort: stop.signal })

    await expect(read).rejects.toThrowError(/all fallback data sources/)
    clearTimeout(backstop)
  }, 5000)

  it('ends the stream on abort during an all-down gap, without waiting for the cooldown', async () => {
    const down = source('down', async function* () {
      throw new Error('down')
    })
    const fb = fallback([down], { cooldownMs: 60_000 })
    const stop = new AbortController()

    const started = Date.now()
    const ended = collect(fb, QUERY, { abort: stop.signal })
    await wait(50)
    stop.abort()

    expect(await ended).toEqual([])
    expect(Date.now() - started).toBeLessThan(1000)
  }, 5000)

  it('clears the active source and freshness gauges during an all-down gap', async () => {
    // One source that global-stalls (no other source ⇒ nothing fresher) then errors. On the error
    // there is no eligible source left, so the all-down path — not a switch — is the only thing that
    // can clear the freshness gauges it left set.
    const s0 = source('s0', async function* () {
      yield batch(50)
      await wait(60)
      throw new Error('s0 down')
    })
    const fb = fallback(
      [s0],
      { maxStalenessMs: 30, freshnessTickMs: 5, allDownPollMs: 1, cooldownMs: 60_000 },
      { strategy: { allDownTimeoutMs: 0 } },
    )

    const it = fb.getStream(QUERY)[Symbol.asyncIterator]()
    expect((await it.next()).value.blocks[0].header.number).toBe(50)

    // Pull the next batch so the staleness clock runs: s0 stalls past maxStalenessMs with no fresher
    // alternative → global stall flagged on the active.
    const pending = it.next()
    await wait(45)
    expect(fb.metrics().chainStalled).toBe(true)
    expect(fb.metrics().activeIndex).toBe(0)

    // s0 then errors; nothing eligible remains → all-down. The gauges must not keep reporting s0.
    await expect(pending).rejects.toThrowError(/all fallback data sources/)
    expect(fb.metrics().activeIndex).toBeUndefined()
    expect(fb.metrics().sources.every((s) => !s.active)).toBe(true)
    expect(fb.metrics().chainStalled).toBe(false)
    expect(fb.metrics().staleness).toBe(0)
    expect(fb.metrics().lag).toBeUndefined() // nothing is being driven ⇒ nothing to measure
    expect(fb.metrics().chainHead).toBeUndefined()
  }, 5000)
})

describe('FallbackClient — failover round', () => {
  /** Fails 31 s after each read, past the 30 s cooldown; ends its stream from the third read on. */
  function slowFailure(name: string, clock: { now: number }, order: string[]) {
    let reads = 0

    return source(name, async function* () {
      order.push(name)
      reads++
      if (reads > 2) {
        return
      }

      clock.now += 31_000
      throw new Error(`${name} timed out`)
    })
  }

  it('reaches a third source past two whose failures take longer than the cooldown', async () => {
    const clock = { now: 0 }
    const order: string[] = []
    const a = slowFailure('a', clock, order)
    const b = slowFailure('b', clock, order)
    const c = source('c', async function* () {
      order.push('c')
      yield batch(1)
    })
    const fb = fallback([a, b, c], { clock: () => clock.now, maxStalenessMs: null })

    expect(await collect(fb)).toEqual([1])
    expect(order).toEqual(['a', 'b', 'c'])
  })

  it('keeps the round when a source answers slowly with a malformed batch', async () => {
    const clock = { now: 0 }
    const order: string[] = []
    const malformed = (name: string) =>
      source(name, async function* () {
        order.push(name)
        if (order.length > 4) {
          return
        }

        clock.now += 31_000
        yield { ...emptyBatch(), blocks: [{} as WireBlock] }
      })
    const c = source('c', async function* () {
      order.push('c')
      yield batch(1)
    })
    const fb = fallback([malformed('a'), malformed('b'), c], { clock: () => clock.now, maxStalenessMs: null })

    expect(await collect(fb)).toEqual([1])
    expect(order).toEqual(['a', 'b', 'c'])
  })

  it('keeps the round when sources send empty batches before they stall', async () => {
    const order: string[] = []
    const reads = new Map<string, number>()
    const stalls = (name: string) =>
      source(
        name,
        async function* () {
          order.push(name)
          reads.set(name, (reads.get(name) ?? 0) + 1)
          if (reads.get(name)! > 2) {
            return
          }

          yield emptyBatch()
          await hang()
        },
        async () => cursor(10),
      )
    const c = source(
      'c',
      async function* () {
        order.push('c')
        yield batch(5)
      },
      async () => cursor(10),
    )
    const fb = fallback([stalls('a'), stalls('b'), c], {
      maxStalenessMs: 30,
      freshnessTickMs: 5,
      cooldownMs: 20,
      headTtlMs: 0,
    })

    expect(await collect(fb, { type: 'evm', fromBlock: 5 })).toEqual([5])
    expect(order).toEqual(['a', 'b', 'c'])
  })

  it('goes on in order when every source keeps failing slower than the cooldown', async () => {
    const clock = { now: 0 }
    const order: string[] = []
    const sources = ['a', 'b', 'c'].map((name) => slowFailure(name, clock, order))
    const fb = fallback(sources, { clock: () => clock.now, maxStalenessMs: null })

    await collect(fb)

    expect(order).toEqual(['a', 'b', 'c', 'a', 'b', 'c', 'a'])
  })

  it('starts a new round with the most-preferred source after a batch', async () => {
    let now = 0
    const order: string[] = []
    let aReads = 0
    const a = source('a', async function* () {
      order.push('a')
      aReads++
      now += 31_000
      if (aReads === 1) {
        throw new Error('a timed out')
      }

      yield batch(3)
    })
    let bReads = 0
    const b = source('b', async function* () {
      order.push('b')
      bReads++
      if (bReads === 1) {
        yield batch(1)
        now += 31_000
        throw new Error('b dropped')
      }

      yield batch(2)
    })
    const c = source('c', async function* () {
      order.push('c')
      yield batch(9)
    })
    const fb = fallback(
      [a, b, c],
      { clock: () => now, maxStalenessMs: null, maxLagBlocks: null },
      {
        strategy: { preferPrimary: 'onFailureOnly' },
      },
    )

    expect(await collect(fb)).toEqual([1, 3])
    expect(order).toEqual(['a', 'b', 'a'])
  })
})

describe('FallbackClient — metrics', () => {
  it('reports no active source and no freshness gauges once the stream ends (OB-60, OB-63)', async () => {
    const s0 = source('s0', async function* () {
      yield batch(1)
    })
    const s1 = source(
      's1',
      async function* () {},
      async () => cursor(5),
    )
    const fb = fallback([s0, s1], { headTtlMs: 0 })

    expect(await collect(fb)).toEqual([1])
    expect(servedLast(fb)).toBe(0)

    const m = fb.metrics()
    expect(m.activeIndex).toBeUndefined()
    expect(m.sources.map((s) => s.active)).toEqual([false, false])
    expect(m.lag).toBeUndefined()
    expect(m.chainHead).toBeUndefined()
    expect(fb.getUrl()).toBe(s0.client.getUrl()) // the last source driven
  })

  it('reports the active source, switch count, and per-source health', async () => {
    const s0 = source('s0', async function* () {
      yield batch(1)
      throw new Error('boom')
    })
    const s1 = source('s1', async function* () {
      yield batch(2)
    })
    const fb = fallback([s0, s1])

    let m: FallbackMetrics | undefined
    for await (const b of fb.getStream(QUERY)) {
      if (b.blocks[0]?.header.number === 2) {
        m = fb.metrics()
      }
    }

    if (!m) {
      throw new Error('block 2 never arrived')
    }

    expect(m.activeIndex).toBe(1)
    expect(m.switchCount).toBe(1)
    expect(m.sources).toMatchObject([
      { name: 's0', health: 'unhealthy', active: false },
      { name: 's1', health: 'unknown', active: true },
    ])
    // The unhealthy source carries its classified cause; the healthy/unknown one does not.
    expect(m.sources[0].cause).toMatchObject({ check: 'stream', reason: 'unknown' })
    expect(m.sources[0].cause?.detail).toContain('boom')
    expect(m.sources[1].cause).toBeUndefined()
  })
})

describe('FallbackClient — freshness', () => {
  it('(a) lag: fails over a source whose own head trails the others, once the pipe has read it', async () => {
    const s1heads = [95, 110] // within the threshold at 90, then 19 blocks ahead at 91
    const s0 = source(
      's0',
      async function* () {
        yield batch(90)
        yield batch(91)
        yield batch(92) // not reached
      },
      async () => cursor(91), // parked at its own head
    )
    const s1 = source(
      's1',
      async function* () {
        yield batch(92)
        yield batch(93)
      },
      async () => cursor(s1heads.shift() ?? 110),
    )
    const fb = fallback([s0, s1], { maxLagBlocks: 10, maxStalenessMs: null, headTtlMs: 0 })

    expect(await collect(fb)).toEqual([90, 91, 92, 93])
    expect(servedLast(fb)).toBe(1)
    expect(s1.reads[0]).toMatchObject({ fromBlock: 92, parentBlockHash: '0x91' }) // resumed after last delivered
  })

  it('fails over a lagging source whose own head answers slower than the standby poll limit', async () => {
    // A busy source answers its head behind its own data requests: the standby limit would make
    // its head unknown, and an unknown head never fails a source over.
    const s0 = source(
      's0',
      async function* () {
        yield batch(90)
        yield batch(91) // not reached
      },
      async () => {
        await wait(30)

        return cursor(91)
      },
    )
    const s1 = source(
      's1',
      async function* () {
        yield batch(91)
      },
      async () => cursor(110),
    )
    const fb = fallback([s0, s1], { maxStalenessMs: null, headTtlMs: 0, headPollTimeoutMs: 10 })

    expect(await collect(fb)).toEqual([90, 91])
    expect(servedLast(fb)).toBe(1)
    expect(fb.metrics().sources[0].cause).toMatchObject({ check: 'stream', reason: 'lag' })
  })

  it('keeps a finalized source through a finality step that another source reports first', async () => {
    const t: TestClock = { now: 0 }
    const s0heads = [91, 91, 115]
    const s0 = source(
      's0',
      async function* () {
        for (const n of [90, 91, 92, 93]) {
          t.now += 10_000
          yield batch(n)
        }
      },
      async () => cursor(s0heads.shift() ?? 115),
    )
    const s1 = source(
      's1',
      async function* () {},
      async () => cursor(110),
    )
    const fb = fallback([s0, s1], { maxStalenessMs: null, paceWindowMs: null, headTtlMs: 0, clock: () => t.now })

    expect(await collect(fb, QUERY, { finalized: true })).toEqual([90, 91, 92, 93])
    expect(fb.metrics().switchCount).toBe(0)
  })

  it.each([
    { finalized: true, leftAt: 60_000 },
    { finalized: undefined, leftAt: 0 },
  ])(
    'fails a lagging source over once the lag outlasts the grace of a finalized stream ($finalized)',
    async ({ finalized, leftAt }) => {
      const t: TestClock = { now: 0 }
      const s0 = source(
        's0',
        async function* () {
          yield batch(90)
          while (true) {
            t.now += 20_000
            yield emptyBatch()
          }
        },
        async () => cursor(91),
      )
      let left: number | undefined
      const s1 = source(
        's1',
        async function* () {
          left = t.now
          yield batch(91)
        },
        async () => cursor(110),
      )
      const fb = fallback([s0, s1], { maxStalenessMs: null, paceWindowMs: null, headTtlMs: 0, clock: () => t.now })

      expect(await collect(fb, QUERY, { finalized })).toEqual([90, 91])
      expect(left).toBe(leftAt)
    },
  )

  it('keeps the finalized lag grace running through a boundary that does not know the active head', async () => {
    const t: TestClock = { now: 0 }
    const s0 = source(
      's0',
      async function* () {
        yield batch(90)
        while (true) {
          t.now += 20_000
          yield emptyBatch()
        }
      },
      async () => {
        if (t.now === 40_000) {
          throw new Error('head unavailable')
        }

        return cursor(91)
      },
    )
    let left: number | undefined
    const s1 = source(
      's1',
      async function* () {
        left = t.now
        yield batch(91)
      },
      async () => cursor(110),
    )
    const fb = fallback([s0, s1], { maxStalenessMs: null, paceWindowMs: null, headTtlMs: 0, clock: () => t.now })

    expect(await collect(fb, QUERY, { finalized: true })).toEqual([90, 91])
    expect(left).toBe(60_000)
  })

  it('(b) historical sync: a huge lag during backfill never fails over (the source has a backlog)', async () => {
    const s0 = source(
      's0',
      async function* () {
        yield batch(1)
        yield batch(2)
        yield batch(3)
      },
      async () => cursor(1_000_000),
    )
    const s1 = source(
      's1',
      async function* () {},
      async () => cursor(1_000_000),
    )
    const fb = fallback([s0, s1], { maxLagBlocks: 10, maxStalenessMs: null, headTtlMs: 0 })

    expect(await collect(fb)).toEqual([1, 2, 3])
    expect(servedLast(fb)).toBe(0)
  })

  it('(c) staleness: fails over a stalled source when a fresher source is ahead', async () => {
    const s0 = source('s0', async function* () {
      yield batch(1)
      await hang()
    })
    const s1 = source(
      's1',
      async function* () {
        yield batch(2)
      },
      async () => cursor(100),
    )
    const fb = fallback([s0, s1], { maxStalenessMs: 30, freshnessTickMs: 5, headTtlMs: 0, maxLagBlocks: null })

    expect(await collect(fb)).toEqual([1, 2])
    expect(servedLast(fb)).toBe(1)
  }, 5000)

  it('(e) slow-handler immunity: a slow downstream consumer between yields does not mark the source stale', async () => {
    const s0 = source('s0', async function* () {
      yield batch(1)
      yield batch(2)
      yield batch(3)
    })
    // A fresher standby exists, so staleness *could* fire — but the staleness clock spans a single
    // source `next()`, not wall-clock across yields, so time spent in a slow consumer must not count.
    const s1 = source(
      's1',
      async function* () {},
      async () => cursor(100),
    )
    const fb = fallback([s0, s1], { maxStalenessMs: 30, freshnessTickMs: 5, headTtlMs: 0, maxLagBlocks: null })

    const got: number[] = []
    for await (const b of fb.getStream(QUERY)) {
      got.push(...b.blocks.map((x: any) => x.header.number))
      activeAtBatch.set(fb, fb.metrics().activeIndex)
      await wait(50) // slow handler (> maxStalenessMs), but parked at yield — clock not running on s0
    }
    expect(got).toEqual([1, 2, 3]) // all served by s0
    expect(servedLast(fb)).toBe(0) // never failed over
  }, 5000)

  it('(d) global stall: no fresher source → holds + flags chainStalled, no churn', async () => {
    const s0 = source('s0', async function* () {
      yield batch(50)
      await wait(120)
      throw new Error('client timeout') // eventually errors, like a real client
    })
    const s1 = source(
      's1',
      async function* () {
        yield batch(51)
      },
      async () => cursor(50), // same head → global stall
    )
    const fb = fallback([s0, s1], { maxStalenessMs: 30, freshnessTickMs: 5, headTtlMs: 0, maxLagBlocks: null })

    const it = fb.getStream(QUERY)[Symbol.asyncIterator]()
    expect((await it.next()).value.blocks[0].header.number).toBe(50)

    const pending = it.next() // hangs; staleness climbs but no fresher source exists
    await wait(80)
    expect(fb.metrics().chainStalled).toBe(true)
    expect(fb.metrics().activeIndex).toBe(0) // held — did NOT churn

    // s0 finally errors → ordinary failover to s1
    expect((await pending).value.blocks[0].header.number).toBe(51)
    expect(fb.metrics().activeIndex).toBe(1)
    expect(fb.metrics().chainStalled).toBe(false) // cleared once progress resumed on the new source
  }, 5000)

  it('holds a resumed stream that waits for its first block while no source is ahead of it', async () => {
    const s0 = source('s0', async function* () {
      await hang()
    })
    const s1 = source(
      's1',
      async function* () {},
      async () => cursor(50),
    )
    const fb = fallback([s0, s1], { maxStalenessMs: 30, freshnessTickMs: 5, headTtlMs: 0, maxLagBlocks: null })

    const it = fb.getStream({ ...QUERY, fromBlock: 51 })[Symbol.asyncIterator]()
    const pending = it.next()
    await wait(80)

    expect(fb.metrics().chainStalled).toBe(true)
    expect(fb.metrics().switchCount).toBe(0)

    await it.return?.()
    await pending
  }, 5000)

  it('(d2) global stall: keeps probing the held source, and recovers when one becomes fresher', async () => {
    // The active hangs forever; recovery must come from continued probing of the other source.
    const s0 = source('s0', async function* () {
      yield batch(50)
      await hang()
    })

    // Global stall (same head) for a while... Head polls run once per tick past the staleness
    // threshold (~35ms in), so this script keeps the stall going past the 60ms checkpoint below.
    const s1heads = [50, 50, 50, 50, 50, 50, 50, 50]
    let probedCapability = 0
    const s1 = {
      ...source(
        's1',
        async function* () {
          yield batch(51)
        },
        async () => cursor(s1heads.shift() ?? 51), // ...then it advances to 51
      ),
      probeCapability: async () => (probedCapability++, { ok: true }),
    }
    const fb = fallback([s0, s1], { maxStalenessMs: 30, freshnessTickMs: 5, headTtlMs: 0, maxLagBlocks: null })

    const it = fb.getStream(QUERY)[Symbol.asyncIterator]()
    expect((await it.next()).value.blocks[0].header.number).toBe(50)

    // While held, the supervisor keeps polling the other source — liveness *and* capability —
    // so it is positioned to notice recovery.
    const next = it.next()
    await wait(60)
    expect(fb.metrics().chainStalled).toBe(true)
    // s1's head was (re)polled repeatedly during the hold (liveness). The polls here all come from
    // stall ticks: the boundary after batch(50) no longer polls (lag off, not yet stale, stock
    // strategy, most-preferred source active).
    expect(s1heads.length).toBeLessThan(4)
    expect(probedCapability).toBeGreaterThan(0) // capability probe fired during the hold

    // s1's head advances past us → fail over to it, recovering without the active ever resolving.
    expect((await next).value.blocks[0].header.number).toBe(51)
    expect(fb.metrics().activeIndex).toBe(1)
    expect(fb.metrics().chainStalled).toBe(false)
  }, 5000)

  it('(f) thresholds disabled: neither lag nor staleness fires', async () => {
    const s0 = source('s0', async function* () {
      yield batch(1)
      yield batch(2)
    })
    const s1 = source(
      's1',
      async function* () {},
      async () => cursor(1_000_000),
    )
    const fb = fallback([s0, s1], { maxLagBlocks: null, maxStalenessMs: null, headTtlMs: 0 })

    expect(await collect(fb)).toEqual([1, 2])
    expect(servedLast(fb)).toBe(0)
  })

  it('(g) resets freshness gauges on a switch (no stale lag from the old source)', async () => {
    const s1heads = [95, 110] // within the threshold, then 19 blocks ahead
    const s0 = source(
      's0',
      async function* () {
        yield batch(90)
        yield batch(91)
      },
      async () => cursor(91),
    )
    // A batch arrives before its boundary is observed, so the lag seen with s1's first batch is
    // whatever the switch itself left.
    const s1 = source(
      's1',
      async function* () {
        yield batch(92)
      },
      async () => cursor(s1heads.shift() ?? 110),
    )
    const fb = fallback([s0, s1], { maxLagBlocks: 10, maxStalenessMs: null, headTtlMs: 0 })

    let lagOnSwitch: number | undefined = -1
    for await (const b of fb.getStream(QUERY)) {
      if (b.blocks[0]?.header.number === 92) {
        lagOnSwitch = fb.metrics().lag
      }
    }

    expect(lagOnSwitch).toBeUndefined() // not the stale 19 the lag trigger recorded against s0
  })

  it('(h) a reused instance judges a later backfill by its own heads, not by the earlier stream', async () => {
    let phase = 1
    const s0 = source(
      's0',
      async function* () {
        if (phase === 1) {
          yield batch(100)
        } else {
          yield batch(1)
          yield batch(2)
        }
      },
      async () => cursor(phase === 1 ? 100 : 1_000_000),
    )
    // Phase 1: the pipe is at the tip. Phase 2: the tip is far ahead (backfill).
    const s1 = source(
      's1',
      async function* () {},
      async () => cursor(phase === 1 ? 100 : 1_000_000),
    )
    const fb = fallback([s0, s1], { maxLagBlocks: 10, maxStalenessMs: null, headTtlMs: 0 })

    expect(await collect(fb, { ...QUERY, fromBlock: 100 })).toEqual([100])

    // Stream 2 backfills: a head that stream 1 cached must not stop the active source at 100.
    phase = 2
    expect(await collect(fb)).toEqual([1, 2])
    expect(servedLast(fb)).toBe(0) // stayed on s0 — no spurious failover
  })

  it('(j) reports no lag/head before the first block, even at a boundary after an empty batch', async () => {
    // A source may yield an empty batch (the portal answers HTTP 204 that way), so a boundary can
    // be reached with nothing delivered yet. Measuring from a `-1` sentinel would publish a
    // chain-height-sized lag on the gauges.
    const seen: { lag: number | undefined; chainHead: number | undefined }[] = []
    const s0 = source('s0', async function* () {
      yield {
        blocks: [],
        head: {},
        meta: { bytes: 0, requestedFromBlock: 0, lastBlockReceivedAt: new Date(), requests: {} },
      }
      yield batch(1_000)
      yield batch(1_001)
    })
    const s1 = source(
      's1',
      async function* () {},
      async () => cursor(1_000),
    )
    const fb = fallback([s0, s1], { maxLagBlocks: 10, maxStalenessMs: null, headTtlMs: 0 })

    const active: (number | undefined)[] = []
    for await (const b of fb.getStream(QUERY)) {
      void b
      seen.push({ lag: fb.metrics().lag, chainHead: fb.metrics().chainHead })
      active.push(fb.metrics().activeIndex)
    }

    // A batch is yielded *before* its boundary is observed, so each entry shows the state left by
    // the PREVIOUS boundary: nothing has been observed yet at [0], and [1] is the boundary that
    // followed the empty batch — the one with no cursor to measure from. Measuring from `-1` there
    // would have reported a 1,001-block lag against s1's head; reporting `0` would claim we are
    // level with the chain, which is equally untrue. Not computable ⇒ absent.
    expect(seen[0]).toEqual({ lag: undefined, chainHead: undefined })
    expect(seen[1]).toEqual({ lag: undefined, chainHead: 1_000 })
    // The boundary with a real cursor at s1's head: caught up, and now measurable.
    expect(seen[2]).toEqual({ lag: 0, chainHead: 1_000 })
    expect(active).toEqual([0, 0, 0]) // never failed over
  })

  it('(i) keeps a source with a backlog when a standby behind the pipe jumps far ahead', async () => {
    // The standby jumps to the tip while the active source still has blocks to give: the pipe keeps it.
    const s1heads = [40, 1_000] // behind us at 50 (lag -10), then far ahead
    const s0 = source(
      's0',
      async function* () {
        yield batch(50)
        yield batch(51)
        yield batch(52)
      },
      async () => cursor(1_000),
    )
    const s1 = source(
      's1',
      async function* () {},
      async () => cursor(s1heads.shift() ?? 1_000),
    )
    const fb = fallback([s0, s1], { maxLagBlocks: 10, maxStalenessMs: null, headTtlMs: 0 })

    expect(await collect(fb, { ...QUERY, fromBlock: 50 })).toEqual([50, 51, 52])
    expect(servedLast(fb)).toBe(0)
  })
})

type TestClock = { now: number }

/** One block for each `msPerBlock` of wait. */
function paced(t: TestClock, msPerBlock: number): StreamFn {
  return async function* (query: any) {
    for (let n = query.fromBlock; ; n++) {
      t.now += msPerBlock
      yield batch(n)
    }
  }
}

/** Like {@link paced}, but never past a chain at 1 block/s from block 1000 at t=0. */
function following(t: TestClock, msPerBlock: () => number): StreamFn {
  return async function* (query: any) {
    for (let n = query.fromBlock; ; n++) {
      t.now = Math.max(t.now + msPerBlock(), (n - 1_000) * 1000)
      yield batch(n)
    }
  }
}

const tipAt = (t: TestClock) => () => 1_000 + Math.floor(t.now / 1000)

/** Call `observe()` after each batch. */
function failureLog(fb: FallbackClient, index: number) {
  const details: string[] = []
  let last: string | undefined

  return {
    details,
    observe(): void {
      const detail = fb.metrics().sources[index].cause?.detail
      if (detail && detail !== last) {
        details.push(detail)
      }
      last = detail
    },
  }
}

describe('FallbackClient — served and claimed heights', () => {
  it('keeps a source that claims the tip while a slow consumer falls behind', async () => {
    let tip = 100
    const s0 = source(
      's0',
      async function* () {
        for (let n = 100; n <= 103; n++) {
          yield batch(n)
        }
      },
      async () => cursor(tip),
    )
    const s1 = source(
      's1',
      async function* () {
        yield batch(999)
      },
      async () => cursor(tip),
    )
    const fb = fallback([s0, s1], { maxLagBlocks: 10, maxStalenessMs: null, headTtlMs: 0 })

    const got: number[] = []
    for await (const b of fb.getStream({ ...QUERY, fromBlock: 100 })) {
      got.push(...b.blocks.map((x: any) => x.header.number))
      // The chain moves on while the consumer holds a batch.
      if (got.length > 1) {
        tip += 20
      }
    }

    expect(got).toEqual([100, 101, 102, 103])
    expect(s1.reads).toHaveLength(0)
  })

  it('reads the backlog of a backfill without a wait for the active head', async () => {
    let asked = 0
    const s0 = source(
      's0',
      async function* () {
        for (let n = 1; n <= 5; n++) {
          yield batch(n)
        }
      },
      async () => {
        asked++

        return cursor(1_000)
      },
    )
    const s1 = source(
      's1',
      async function* () {},
      async () => cursor(1_000),
    )
    const fb = fallback([s0, s1], { maxStalenessMs: null, paceWindowMs: null, headTtlMs: 0 })

    expect(await collect(fb, { ...QUERY, fromBlock: 1 })).toEqual([1, 2, 3, 4, 5])
    expect(asked).toBe(1)
  })

  it('asks the active source for its head again in the background after an empty batch', async () => {
    let asked = 0
    const s0 = source(
      's0',
      async function* () {
        yield batch(1)
        yield emptyBatch()
        yield emptyBatch()
      },
      async () => {
        asked++

        return cursor(1_000)
      },
    )
    const s1 = source(
      's1',
      async function* () {},
      async () => cursor(1_000),
    )
    const fb = fallback([s0, s1], { maxStalenessMs: null, paceWindowMs: null, headTtlMs: 0 })

    expect(await collect(fb, { ...QUERY, fromBlock: 1 })).toEqual([1])
    expect(asked).toBe(3)
  })

  it('does not wait for the head of an active source whose last head request failed', async () => {
    // The first request fails; the next one never settles, and nothing times it out.
    let asked = 0
    const s0 = source(
      's0',
      async function* () {
        for (let n = 1; n <= 4; n++) {
          yield batch(n)
        }
      },
      async () => {
        asked++
        if (asked === 1) {
          throw new Error('head unavailable')
        }

        return hang()
      },
    )
    const s1 = source(
      's1',
      async function* () {},
      async () => cursor(1_000),
    )
    const detection = { maxStalenessMs: null, paceWindowMs: null, headTtlMs: 0, headPollTimeoutMs: null }
    const fb = fallback([s0, s1], detection)

    expect(await collect(fb, { ...QUERY, fromBlock: 1 })).toEqual([1, 2, 3, 4])
    expect(asked).toBe(2)
  }, 2000)

  it('does not let a background head request of an ended stream answer for the next one', async () => {
    let streams = 0
    const s0 = source(
      's0',
      async function* () {
        streams++
        yield batch(1)
        if (streams === 1) {
          // The boundary after this batch asks for s0's head in the background.
          yield emptyBatch()

          return
        }

        await wait(60)
        yield batch(2)
      },
      async () => {
        await wait(30)

        return cursor(1_000)
      },
    )
    const s1 = source(
      's1',
      async function* () {},
      async () => cursor(1_000),
    )
    const fb = fallback([s0, s1], { maxStalenessMs: null, paceWindowMs: null, headTtlMs: 0 })

    await collect(fb, { ...QUERY, fromBlock: 1 })

    // The next stream forces finalized heads: a hot head of the earlier stream means nothing here.
    const claimed: (number | undefined)[] = []
    for await (const _ of fb.getStream({ ...QUERY, fromBlock: 1 }, { finalized: true })) {
      claimed.push(fb.metrics().sources[0].claimedHeight)
    }

    expect(claimed).toEqual([undefined, undefined])
  })

  it('does not count a failed head request of the active source against its health', async () => {
    const s0 = source(
      's0',
      async function* () {
        for (let n = 1; n <= 3; n++) {
          yield batch(n)
        }
      },
      async () => {
        throw new Error('head unavailable')
      },
    )
    const s1 = source(
      's1',
      async function* () {},
      async () => cursor(1_000),
    )
    const detection = { maxStalenessMs: null, paceWindowMs: null, headTtlMs: 0, livenessFailThreshold: 1 }
    const fb = fallback([s0, s1], detection)

    const health: string[] = []
    for await (const _ of fb.getStream({ ...QUERY, fromBlock: 1 })) {
      health.push(fb.metrics().sources[0].health)
    }

    expect(health).not.toContain('unhealthy')
  })

  it('bounds the active head by the blocks the source delivered, for the source lag', async () => {
    // The active source claims 100 once, while the pipe is far behind. Then the pipe follows the
    // standby's head, so nothing asks the active source again while it delivers up to 130.
    let delivered = 0
    const s0 = source(
      's0',
      async function* () {
        for (let n = 80; n <= 130; n++) {
          delivered = n
          yield batch(n)
        }
      },
      async () => cursor(100),
    )
    const s1 = source(
      's1',
      async function* () {},
      async () => cursor(delivered === 80 ? 200 : delivered + 1),
    )
    const fb = fallback([s0, s1], { maxStalenessMs: null, paceWindowMs: null, headTtlMs: 0 })

    let last: FallbackMetrics | undefined
    for await (const _ of fb.getStream({ ...QUERY, fromBlock: 80 })) {
      last = fb.metrics()
    }

    expect(last?.sources[0]).toMatchObject({ servedHeight: 130, claimedHeight: 100 })
    expect(last?.sourceLag).toBe(0)
  })

  it('reads a cached active head again before it fails the source over on it', async () => {
    const t: TestClock = { now: 0 }
    const s0heads = [60, 80]
    const s0 = source(
      's0',
      async function* () {
        yield batch(45)
        t.now = 6000
        yield batch(60)
        yield batch(61)
      },
      async () => cursor(s0heads.shift() ?? 80),
    )
    // The active head is cached 1 s after the reference.
    let s1polls = 0
    const s1 = source(
      's1',
      async function* () {
        yield batch(999)
      },
      async () => {
        s1polls++
        if (s1polls === 1) {
          t.now = 1000

          return cursor(60)
        }

        return cursor(80)
      },
    )
    const detection = { maxStalenessMs: null, paceWindowMs: null, headTtlMs: 6000, clock: () => t.now }
    const fb = fallback([s0, s1], detection)

    // At 60 the standby claims 80 and the cached active head is 60: the deficit is only its age.
    expect(await collect(fb, { ...QUERY, fromBlock: 45 })).toEqual([45, 60, 61])
    expect(servedLast(fb)).toBe(0)
  })

  it('does not fail the active source over on the head of a standby that failed during the boundary', async () => {
    // The probe of s1 fails after the boundary read the standby heads, while it waits for s0's head.
    const activePoll = Promise.withResolvers<void>()
    const s0 = source(
      's0',
      async function* () {
        yield batch(100)
        yield batch(101)
      },
      async () => {
        activePoll.resolve()
        await wait(10)

        return cursor(101)
      },
    )
    const s1: FallbackClientSource = {
      ...source(
        's1',
        async function* () {
          yield batch(999)
        },
        async () => cursor(130),
      ),
      probeCapability: async () => {
        await activePoll.promise

        return { ok: false, cause: capabilityFailure('no data') }
      },
    }
    // A failover of s0 would leave no healthy source: the read then ends at once.
    const strategy = { allDownTimeoutMs: 0 }
    const fb = fallback([s0, s1], { maxStalenessMs: null, paceWindowMs: null }, { strategy })

    const delivery: Pick<FallbackMetrics, 'lag' | 'chainHead'>[] = []
    for await (const _ of fb.getStream({ ...QUERY, fromBlock: 100 })) {
      const { lag, chainHead } = fb.metrics()
      delivery.push({ lag, chainHead })
    }

    expect(delivery).toEqual([
      { lag: undefined, chainHead: undefined },
      { lag: undefined, chainHead: 100 },
    ])
    expect(fb.metrics().sources.map((s) => s.health)).toEqual(['unknown', 'unhealthy'])
  })

  it('shows no delivery lag after the pace poll fails the only standby', async () => {
    // The window is due at 901; its fresh poll of s1 fails, and one failure makes s1 unhealthy.
    const t: TestClock = { now: 0 }
    const s0 = source(
      's0',
      async function* () {
        yield batch(900)
        t.now += 1100
        yield batch(901)
        yield batch(902)
      },
      async () => cursor(1000),
    )
    let s1polls = 0
    const s1 = source(
      's1',
      async function* () {
        yield batch(999)
      },
      async () => {
        s1polls++
        if (s1polls > 1) {
          throw new Error('s1 connection reset')
        }

        return cursor(1000)
      },
    )
    const detection = {
      maxStalenessMs: null,
      paceWindowMs: 1000,
      headTtlMs: 5000,
      livenessFailThreshold: 1,
      clock: () => t.now,
    }
    const fb = fallback([s0, s1], detection)

    const delivery: Pick<FallbackMetrics, 'lag' | 'chainHead'>[] = []
    for await (const _ of fb.getStream({ ...QUERY, fromBlock: 900 })) {
      const { lag, chainHead } = fb.metrics()
      delivery.push({ lag, chainHead })
    }

    expect(delivery[2]).toEqual({ lag: undefined, chainHead: 901 })
    expect(fb.metrics().sources[1].health).toBe('unhealthy')
  })

  it('reads the active head again before a lag failover when two boundaries share a clock value', async () => {
    const s0heads = [1000, 1100]
    let s0polls = 0
    const s0 = source(
      's0',
      async function* () {
        yield batch(900)
        yield batch(1000)
      },
      async () => {
        s0polls++

        return cursor(s0heads.shift() ?? 1100)
      },
    )
    const s1 = source(
      's1',
      async function* () {
        yield batch(999)
      },
      async () => cursor(1100),
    )
    const fb = fallback([s0, s1], { maxStalenessMs: null, paceWindowMs: null, clock: () => 0 })

    // At 1000 the active head cached at the first boundary reads 100 blocks behind the standby.
    expect(await collect(fb, { ...QUERY, fromBlock: 900 })).toEqual([900, 1000])
    expect(servedLast(fb)).toBe(0)
    expect(s0polls).toBe(2)
  })
  it('does not fail a source over on a cached head while a newer head request is out', async () => {
    // The second head request is still out when the pipe reaches the cached head of 100.
    const t: TestClock = { now: 0 }
    let answer: ((head: BlockRef) => void) | undefined
    const pending = new Promise<BlockRef>((resolve) => {
      answer = resolve
    })
    const s0heads = [cursor(100)]
    const s0 = source(
      's0',
      async function* () {
        for (const b of [batch(70), emptyBatch(), batch(100), batch(101)]) {
          t.now += 1000
          yield b
        }
      },
      async () => s0heads.shift() ?? pending,
    )
    const s1 = source(
      's1',
      async function* () {},
      async () => cursor(125),
    )
    const detection = {
      maxStalenessMs: null,
      paceWindowMs: null,
      headTtlMs: 0,
      headPollTimeoutMs: null,
      clock: () => t.now,
    }
    const fb = fallback([s0, s1], detection)

    // The empty batch after 70 leaves a backlog: the head is read again in the background.
    expect(await collect(fb, { ...QUERY, fromBlock: 70 })).toEqual([70, 100, 101])
    expect(s1.reads).toHaveLength(0)

    answer!(cursor(125))
  })

  it('asks the active head again when its last answer came late', async () => {
    // The first active request times out and answers 100 while the next boundary polls s1.
    const t: TestClock = { now: 0 }
    let s0polls = 0
    const s0 = source(
      's0',
      async function* () {
        for (const n of [70, 100, 101]) {
          t.now += 1000
          yield batch(n)
        }
      },
      async () => {
        s0polls++
        if (s0polls === 1) {
          await wait(300)

          return cursor(100)
        }

        return cursor(125)
      },
    )
    let s1polls = 0
    const s1 = source(
      's1',
      async function* () {},
      async () => {
        s1polls++
        if (s1polls === 2) {
          await wait(150)
        }

        return cursor(125)
      },
    )
    const detection = {
      maxStalenessMs: null,
      paceWindowMs: null,
      headTtlMs: 500,
      headPollTimeoutMs: 200,
      clock: () => t.now,
    }
    const fb = fallback([s0, s1], detection)

    expect(await collect(fb, { ...QUERY, fromBlock: 70 })).toEqual([70, 100, 101])
    expect(s0polls).toBe(2)
  })

  it('measures the source lag from the served blocks when nothing asked the active head', async () => {
    const s0 = source(
      's0',
      async function* () {
        yield batch(100)
        yield batch(101)
      },
      async () => cursor(101),
    )
    const s1 = source(
      's1',
      async function* () {},
      async () => cursor(102),
    )
    const fb = fallback([s0, s1], { maxStalenessMs: null, paceWindowMs: null, headTtlMs: 0 })

    const sourceLags: (number | undefined)[] = []
    for await (const _ of fb.getStream({ ...QUERY, fromBlock: 100 })) {
      sourceLags.push(fb.metrics().sourceLag)
    }

    // No standby head is cached at the first batch.
    expect(fb.metrics().sources[0].claimedHeight).toBeUndefined()
    expect(sourceLags).toEqual([undefined, 1])
  })
})

describe('FallbackClient — pace of the active source', () => {
  it('measures the growth of the chain from the standby that opened the window', async () => {
    // s1 trails the chain by 5000 blocks. s2 answers at the tip only from 30 s on.
    const t: TestClock = { now: 0 }
    const tip = () => 10_000 + Math.floor(t.now / 1000)
    const s0 = source('s0', paced(t, 500), async () => cursor(tip()))
    const s1 = source(
      's1',
      async function* () {},
      async () => cursor(tip() - 5000),
    )
    const s2 = source(
      's2',
      async function* () {},
      async () => (t.now < 30_000 ? undefined : cursor(tip())),
    )
    const detection = { maxStalenessMs: null, paceWindowMs: 60_000, headTtlMs: 0, clock: () => t.now }
    const fb = fallback([s0, s1, s2], detection)

    const verdicts = new Set<string | undefined>()
    for await (const _ of fb.getStream({ ...QUERY, fromBlock: 100 })) {
      verdicts.add(fb.metrics().pace?.verdict)
      if (t.now > 150_000) {
        break
      }
    }

    // 2 blocks/s against the 1 block/s that s1 shows, not the 85 blocks/s of the jump to s2.
    expect(verdicts).toContain('keeping_up')
    expect(s1.reads).toHaveLength(0)
    expect(s2.reads).toHaveLength(0)
  })

  it('measures no growth from a standby that froze during the window', async () => {
    // s1 has the best head when the first window opens, then stays at it.
    const t: TestClock = { now: 0 }
    const tip = tipAt(t)
    const s0 = source('s0', paced(t, 10_000), async () => cursor(tip()))
    const s1 = source(
      's1',
      async function* () {},
      async () => cursor(1_015),
    )
    const s2 = source(
      's2',
      async function* () {},
      async () => cursor(tip()),
    )
    const detection = { maxStalenessMs: null, paceWindowMs: 60_000, headTtlMs: 0, clock: () => t.now }
    const fb = fallback([s0, s1, s2], detection)

    const verdicts = new Set<string | undefined>()
    for await (const _ of fb.getStream({ ...QUERY, fromBlock: 900 })) {
      verdicts.add(fb.metrics().pace?.verdict)
      if (t.now > 300_000) {
        break
      }
    }

    // 0.1 blocks/s on a chain at 1 block/s: no window passes, so no slowdown is allowed.
    expect(verdicts).not.toContain('keeping_up')
    expect(verdicts).not.toContain('slowdown_allowed')
    expect(fb.metrics().sources[0].cause).toMatchObject({ check: 'stream', reason: 'slower_than_chain' })
  })

  it('keeps the pace window when the only standby misses a head where the window is due', async () => {
    const t: TestClock = { now: 0 }
    const tip = tipAt(t)
    const s0 = source(
      's0',
      async function* () {
        while (t.now < 1_000_000) {
          t.now += 10_000
          yield emptyBatch()
        }
      },
      async () => cursor(tip()),
    )
    // One poll at each boundary. The window opens at the first and is due at the eighth.
    let polls = 0
    const s1 = source(
      's1',
      async function* () {
        yield batch(900)
      },
      async () => {
        polls++

        return polls % 8 === 0 ? undefined : cursor(tip())
      },
    )
    const detection = { maxStalenessMs: null, paceWindowMs: 60_000, headTtlMs: 0, clock: () => t.now }
    const fb = fallback([s0, s1], detection)

    expect(await collect(fb, { ...QUERY, fromBlock: 900 })).toEqual([900])
    expect(t.now).toBeLessThan(100_000)
    expect(fb.metrics().sources[0].cause).toMatchObject({ check: 'stream', reason: 'no_delivery' })
  })

  it('keeps the pace window when only a standby level with the pipe answers where the window is due', async () => {
    const t: TestClock = { now: 0 }
    const tip = tipAt(t)
    const s0 = source(
      's0',
      async function* () {
        while (t.now < 1_000_000) {
          t.now += 10_000
          yield emptyBatch()
        }
      },
      async () => cursor(tip()),
    )
    // s1 misses the poll at each due boundary, the eighth; s2 stays at the pipe's position.
    let polls = 0
    const s1 = source(
      's1',
      async function* () {
        yield batch(900)
      },
      async () => {
        polls++

        return polls % 8 === 0 ? undefined : cursor(tip())
      },
    )
    const s2 = source(
      's2',
      async function* () {},
      async () => cursor(899),
    )
    const detection = { maxStalenessMs: null, paceWindowMs: 60_000, headTtlMs: 0, clock: () => t.now }
    const fb = fallback([s0, s1, s2], detection)

    expect(await collect(fb, { ...QUERY, fromBlock: 900 })).toEqual([900])
    expect(t.now).toBeLessThan(100_000)
    expect(fb.metrics().sources[0].cause).toMatchObject({ check: 'stream', reason: 'no_delivery' })
  })

  it('polls the standbys on the head TTL while the standby that opened the window has no head', async () => {
    const t: TestClock = { now: 0 }
    const tip = () => 1_500 + Math.floor(t.now / 1000)
    const outage = (now: number) => now > 5_000 && now < 45_000
    const s0 = source(
      's0',
      async function* () {
        while (t.now < 1_000_000) {
          t.now += 100
          yield emptyBatch()
        }
      },
      async () => cursor(tip()),
    )
    const s1 = source(
      's1',
      async function* () {
        yield batch(900)
      },
      async () => (outage(t.now) ? undefined : cursor(tip())),
    )
    let s2outagePolls = 0
    const s2 = source(
      's2',
      async function* () {},
      async () => {
        if (outage(t.now)) {
          s2outagePolls++
        }

        return cursor(899)
      },
    )
    const detection = { maxStalenessMs: null, paceWindowMs: 60_000, headTtlMs: 5_000, clock: () => t.now }
    const fb = fallback([s0, s1, s2], detection)

    expect(await collect(fb, { ...QUERY, fromBlock: 900 })).toEqual([900])
    // 40 s of outage: one poll for each 5 s of `headTtlMs`, not one for each 100 ms batch.
    expect(s2outagePolls).toBeLessThanOrEqual(9)
    expect(t.now).toBeLessThan(70_000)
    expect(fb.metrics().sources[0].cause).toMatchObject({ check: 'stream', reason: 'no_delivery' })
  })

  it.each([
    ['level with the pipe', () => 899],
    ['that shows the pipe behind', (tip: number) => tip],
  ])(
    'polls the standbys on the head TTL while the standby that opened the window answers late, %s',
    async (_name, lateHead) => {
      const t: TestClock = { now: 0 }
      const tip = () => 1_500 + Math.floor(t.now / 1000)
      const lateFrom = 58_000
      const lateUntil = 66_000
      const s0 = source(
        's0',
        async function* () {
          while (t.now < 1_000_000) {
            t.now += 250
            // Real time for the late answer to come in.
            if (t.now > lateFrom && t.now < lateUntil) {
              await wait(2)
            }
            yield emptyBatch()
          }
        },
        async () => cursor(tip()),
      )
      // One poll after `lateFrom` answers after its timeout. The window is due at about 60 s.
      let lateSent = false
      const s1 = source(
        's1',
        async function* () {
          yield batch(900)
        },
        async () => {
          if (lateSent || t.now < lateFrom) {
            return cursor(tip())
          }

          lateSent = true
          await wait(15)

          return cursor(lateHead(tip()))
        },
      )
      let s2latePolls = 0
      const s2 = source(
        's2',
        async function* () {},
        async () => {
          if (t.now > lateFrom && t.now < lateUntil) {
            s2latePolls++
          }

          return cursor(899)
        },
      )
      const detection = {
        maxStalenessMs: null,
        paceWindowMs: 60_000,
        headTtlMs: 5_000,
        headPollTimeoutMs: 5,
        clock: () => t.now,
      }
      const fb = fallback([s0, s1, s2], detection)

      expect(await collect(fb, { ...QUERY, fromBlock: 900 })).toEqual([900])
      // 8 s with one poll for each 5 s of `headTtlMs`, not one for each 250 ms batch.
      expect(s2latePolls).toBeLessThanOrEqual(3)
      expect(t.now).toBeLessThan(lateUntil + 5_000)
      expect(fb.metrics().sources[0].cause).toMatchObject({ check: 'stream', reason: 'no_delivery' })
    },
  )

  it('opens no pace window on a late first head, and polls the other standby on the head TTL', async () => {
    const t: TestClock = { now: 0 }
    const tip = () => 1_500 + Math.floor(t.now / 1000)
    const s0 = source(
      's0',
      async function* () {
        while (t.now < 1_000_000) {
          t.now += 100
          // Real time for the late answer to come in.
          if (t.now < 5_000) {
            await wait(2)
          }
          yield emptyBatch()
        }
      },
      async () => cursor(tip()),
    )
    let s1polls = 0
    const s1 = source(
      's1',
      async function* () {
        yield batch(900)
      },
      async () => {
        s1polls++
        if (s1polls === 1) {
          await wait(15)
        }

        return cursor(tip())
      },
    )
    let s2pollsInTtl = 0
    const s2 = source(
      's2',
      async function* () {},
      async () => {
        if (t.now < 5_000) {
          s2pollsInTtl++
        }

        return cursor(899)
      },
    )
    const detection = {
      maxStalenessMs: null,
      paceWindowMs: 60_000,
      headTtlMs: 5_000,
      headPollTimeoutMs: 5,
      clock: () => t.now,
    }
    const fb = fallback([s0, s1, s2], detection)

    expect(await collect(fb, { ...QUERY, fromBlock: 900 })).toEqual([900])
    expect(s2pollsInTtl).toBe(1)
    // The window opens at the poll of s1 after its TTL and is due one pace window later.
    expect(t.now).toBeGreaterThan(65_000)
    expect(t.now).toBeLessThan(75_000)
    expect(fb.metrics().sources[0].cause).toMatchObject({ check: 'stream', reason: 'no_delivery' })
  })

  it('measures the chain over the times its heads were requested, not the boundary times', async () => {
    // The chain makes 10 blocks/s and the source 12.5 blocks/s. The first active head takes 400 ms.
    const t: TestClock = { now: 0 }
    const tip = () => 1_000 + Math.floor(t.now / 100)
    let s0polls = 0
    const s0 = source(
      's0',
      async function* () {
        yield batch(900)
        for (let n = 901; n <= 920; n++) {
          t.now += 80
          yield batch(n)
        }
      },
      async () => {
        s0polls++
        if (s0polls === 1) {
          t.now += 400
        }

        return cursor(tip())
      },
    )
    const s1 = source(
      's1',
      async function* () {
        yield batch(999)
      },
      async () => cursor(tip()),
    )
    const detection = { maxStalenessMs: null, paceWindowMs: 1000, headTtlMs: 0, clock: () => t.now }
    const fb = fallback([s0, s1], detection)

    const verdicts = new Set<string | undefined>()
    for await (const _ of fb.getStream({ ...QUERY, fromBlock: 900 })) {
      verdicts.add(fb.metrics().pace?.verdict)
    }

    expect(verdicts).toContain('keeping_up')
    expect(s1.reads).toHaveLength(0)
  })

  it('judges no pace window over two standby heads from one clock tick', async () => {
    // The window opens at t=0, and a batch in the same tick takes the pipe to 990. Only the active
    // head after it takes time (150 ms), so the window is due with both standby heads from t=0.
    const t: TestClock = { now: 0 }
    const tip = () => 1_001 + Math.floor(t.now / 100)
    let s0polls = 0
    const s0 = source(
      's0',
      async function* () {
        yield batch(900)
        yield batch(990)
        for (let n = 991; n <= 995; n++) {
          t.now += 50
          yield batch(n)
        }
      },
      async () => {
        s0polls++
        if (s0polls === 2) {
          t.now += 150
        }

        return cursor(1000)
      },
    )
    const s1 = source(
      's1',
      async function* () {
        yield batch(999)
      },
      async () => cursor(tip()),
    )
    const detection = { maxStalenessMs: null, paceWindowMs: 100, headTtlMs: 0, clock: () => t.now }
    const fb = fallback([s0, s1], detection)

    const reports: FallbackMetrics['pace'][] = []
    for await (const _ of fb.getStream({ ...QUERY, fromBlock: 900 })) {
      reports.push(fb.metrics().pace)
    }

    const judged = reports.filter((r) => r != null)
    const { source: sourceRate, chain, needed } = judged[0]!.rates
    expect(judged[0]).toMatchObject({ source: 's0', verdict: 'keeping_up' })
    expect([sourceRate, chain, needed].every(Number.isFinite)).toBe(true)
    expect(s1.reads).toHaveLength(0)
  })

  it('takes no late standby answer as the head that opens a pace window', async () => {
    // s2 times out at the first boundary and answers 200 blocks ahead while the active head is read.
    // From then on it answers with no head.
    const t: TestClock = { now: 0 }
    const tip = tipAt(t)
    const s0 = source(
      's0',
      async function* () {
        while (t.now < 1_000_000) {
          t.now += 10_000
          yield emptyBatch()
        }
      },
      async () => {
        await wait(20)

        return cursor(tip())
      },
    )
    const s1 = source(
      's1',
      async function* () {
        yield batch(900)
      },
      async () => cursor(tip()),
    )
    let s2polls = 0
    let s2pollsAtFirstBoundary = 0
    const s2 = source(
      's2',
      async function* () {},
      async () => {
        s2polls++
        if (t.now === 10_000) {
          s2pollsAtFirstBoundary++
        }
        if (s2polls > 1) {
          return undefined
        }

        await wait(10)

        return cursor(tip() + 200)
      },
    )
    const detection = {
      maxStalenessMs: null,
      paceWindowMs: 60_000,
      headTtlMs: 0,
      headPollTimeoutMs: 5,
      clock: () => t.now,
    }
    const fb = fallback([s0, s1, s2], detection)

    // s1 opens the window and is there when it is due: s0 is left after one window.
    expect(await collect(fb, { ...QUERY, fromBlock: 900 })).toEqual([900])
    expect(s2pollsAtFirstBoundary).toBe(1)
    expect(t.now).toBeLessThan(100_000)
    expect(fb.metrics().sources[0].cause).toMatchObject({ check: 'stream', reason: 'no_delivery' })
  })

  it('leaves a source that claims the tip but delivers no blocks, after one pace window of wait', async () => {
    const t: TestClock = { now: 0 }
    const tip = tipAt(t)
    const s0 = source(
      's0',
      async function* () {
        // Ends long after the pace window, so a pipe that never leaves it still finishes.
        while (t.now < 1_000_000) {
          t.now += 10_000
          yield emptyBatch()
        }
      },
      async () => cursor(tip()),
    )
    const s1 = source(
      's1',
      async function* () {
        yield batch(900)
      },
      async () => cursor(tip()),
    )
    const detection = { maxStalenessMs: null, paceWindowMs: 60_000, headTtlMs: 0, clock: () => t.now }
    const fb = fallback([s0, s1], detection)

    const got: number[] = []
    const paceOnSwitch: FallbackMetrics['pace'][] = []
    for await (const b of fb.getStream({ ...QUERY, fromBlock: 900 })) {
      got.push(...b.blocks.map((x: any) => x.header.number))
      if (fb.metrics().activeIndex === 1) {
        paceOnSwitch.push(fb.metrics().pace)
      }
    }

    expect(got).toEqual([900])
    expect(t.now).toBeGreaterThan(60_000)
    // The pipe is still behind on the first batch of s1: the report of s0 stays.
    expect(paceOnSwitch).toMatchObject([{ source: 's0', verdict: 'failed_over', shortfall: 'no_delivery' }])
    expect(fb.metrics().sources[0].cause).toMatchObject({ check: 'stream', reason: 'no_delivery' })
    expect(fb.metrics().sources[0].cause?.detail).toContain('(not preferred again for 1800000ms)')
  })

  it('reports the pace window that failed in the boundary where the stall verdict switches', async () => {
    // At the eighth batch the window holds 70 s of wait and the stall clock 80 s.
    const t: TestClock = { now: 0 }
    const tip = tipAt(t)
    const s0 = source(
      's0',
      async function* () {
        while (t.now < 1_000_000) {
          t.now += 10_000
          yield emptyBatch()
        }
      },
      async () => cursor(tip()),
    )
    const s1 = source(
      's1',
      async function* () {
        yield batch(900)
      },
      async () => cursor(tip()),
    )
    const detection = { maxStalenessMs: 75_000, paceWindowMs: 60_000, headTtlMs: 0, clock: () => t.now }
    const logger = defaultLogger({ level: 'silent' })
    const warn = vi.spyOn(logger, 'warn')
    const fb = fallback([s0, s1], detection, { logger })

    const paceOnSwitch: FallbackMetrics['pace'][] = []
    for await (const _ of fb.getStream({ ...QUERY, fromBlock: 900 })) {
      if (fb.metrics().activeIndex === 1) {
        paceOnSwitch.push(fb.metrics().pace)
      }
    }

    const cause = fb.metrics().sources[0].cause
    const judged = { source: 's0', verdict: 'failed_over', rates: paceOnSwitch[0]?.rates }
    expect(paceOnSwitch).toMatchObject([{ source: 's0', verdict: 'failed_over', shortfall: 'no_delivery' }])
    expect(warn).toHaveBeenCalledWith(expect.objectContaining(judged), expect.any(String))
    expect(cause).toMatchObject({ check: 'stream', reason: 'stale' })
    expect(cause?.detail).toContain('delivered no blocks')
    expect(cause?.detail).not.toContain('not preferred again')
  })

  it('goes back to a source that failed in the round when the only other one delivers no blocks', async () => {
    const t: TestClock = { now: 0 }
    const tip = tipAt(t)
    let s0reads = 0
    const s0 = source(
      's0',
      async function* () {
        s0reads++
        if (s0reads === 1) {
          throw new Error('s0 connection reset')
        }

        yield batch(900)
      },
      async () => cursor(tip()),
    )
    const s1 = source(
      's1',
      async function* () {
        while (t.now < 1_000_000) {
          t.now += 10_000
          yield emptyBatch()
        }
      },
      async () => cursor(tip()),
    )
    const detection = {
      maxStalenessMs: null,
      paceWindowMs: 60_000,
      headTtlMs: 0,
      cooldownMs: 0,
      clock: () => t.now,
    }
    const fb = fallback([s0, s1], detection)

    expect(await collect(fb, { ...QUERY, fromBlock: 900 })).toEqual([900])
    expect(t.now).toBeLessThan(100_000)
    expect(s0.reads).toHaveLength(2)
  })

  it('keeps the standby poll interval after a failover while the standby has no head', async () => {
    const t: TestClock = { now: 0 }
    const tip = tipAt(t)
    let switched = false
    let pollsAfterSwitch = 0
    const s0 = source(
      's0',
      async function* () {
        while (t.now < 1_000_000) {
          t.now += 10_000
          yield emptyBatch()
        }
      },
      async () => {
        if (!switched) {
          return cursor(tip())
        }

        // Answers, but with no head.
        pollsAfterSwitch++

        return undefined
      },
    )
    const s1 = source(
      's1',
      async function* (query: any) {
        switched = true
        for (let n = query.fromBlock; n < query.fromBlock + 20; n++) {
          t.now += 100
          yield batch(n)
        }
      },
      async () => cursor(tip()),
    )
    const detection = {
      maxStalenessMs: null,
      paceWindowMs: 60_000,
      headTtlMs: 5000,
      cooldownMs: 0,
      clock: () => t.now,
    }
    const fb = fallback([s0, s1], detection)

    const verdicts: (string | undefined)[] = []
    for await (const _ of fb.getStream({ ...QUERY, fromBlock: 900 })) {
      if (fb.metrics().activeIndex === 1) {
        verdicts.push(fb.metrics().pace?.verdict)
      }
    }

    // 20 batches in 2 s: one poll for each 5 s of `headTtlMs`, not one for each batch.
    expect(verdicts).toEqual(Array(20).fill('failed_over'))
    expect(pollsAfterSwitch).toBeLessThanOrEqual(1)
  })

  it('leaves a source slower than the chain, and stays away from it after it recovers', async () => {
    const t: TestClock = { now: 0 }
    const tip = tipAt(t)
    const s0 = source('s0', paced(t, 5000), async () => cursor(tip()))
    // The standby follows the chain at the tip.
    const s1 = source(
      's1',
      async function* (query: any) {
        for (let n = query.fromBlock; ; n++) {
          t.now = Math.max(t.now + 100, (n - 1_000) * 1000)
          yield batch(n)
        }
      },
      async () => cursor(tip()),
    )
    const detection = { maxStalenessMs: null, paceWindowMs: 60_000, headTtlMs: 0, clock: () => t.now }

    const run = async (reclaimBackoffMs: number) => {
      t.now = 0
      s0.reads.length = 0
      const fb = fallback([s0, s1], detection, { strategy: { reclaimBackoffMs } })

      let cause: FallbackMetrics['sources'][number]['cause']
      for await (const _ of fb.getStream({ ...QUERY, fromBlock: 900 })) {
        cause ??= fb.metrics().activeIndex === 1 ? fb.metrics().sources[0].cause : undefined
        if (t.now > 400_000) {
          break
        }
      }

      // A new stream starts on a source that is not kept away.
      const restarted = fb.getStream({ ...QUERY, fromBlock: 2_000 })[Symbol.asyncIterator]()
      await restarted.next()
      const restartedOn = fb.metrics().activeIndex
      await restarted.return?.()

      return { cause, s0reads: s0.reads.length, restartedOn }
    }

    // The default stay-away is longer than the run: the recovered source is not taken back.
    const away = await run(1_800_000)
    expect(away.cause).toMatchObject({ check: 'stream', reason: 'slower_than_chain' })
    expect(away.s0reads).toBe(1)
    expect(away.restartedOn).toBe(1)

    // Without a stay-away, switch-up takes it back after its cooldown.
    const back = await run(0)
    expect(back.s0reads).toBeGreaterThan(1)
  })

  it('counts the wait for the active head as wait on the source', async () => {
    const t: TestClock = { now: 0 }
    const tip = tipAt(t)
    // The pipe stays 12 to 18 blocks behind the tip, within 10 blocks of what s0 claims, so each
    // boundary waits 5 s for s0's head. The batches take 0.1 s: only that wait makes s0 too slow.
    const s0 = source(
      's0',
      async function* (query: any) {
        let n = query.fromBlock
        for (let i = 0; t.now < 1_000_000; i++) {
          t.now += 100
          const last = tip() - 12 - Math.floor(i / 2)
          const blocks: WireBlock[] = []
          for (; n <= last; n++) {
            blocks.push({ header: { number: n, hash: `0x${n}` } })
          }
          yield { ...emptyBatch(), blocks }
        }
      },
      async () => {
        t.now += 5000

        return cursor(tip() - 8)
      },
    )
    const s1 = source(
      's1',
      async function* (query: any) {
        yield batch(query.fromBlock)
      },
      async () => cursor(tip()),
    )
    const detection = { maxStalenessMs: null, paceWindowMs: 60_000, headTtlMs: 0, clock: () => t.now }
    const fb = fallback([s0, s1], detection)

    await collect(fb, { ...QUERY, fromBlock: 988 })

    expect(servedLast(fb)).toBe(1)
    expect(fb.metrics().sources[0].cause).toMatchObject({ reason: 'slower_than_chain' })
  })

  it('allows a slowdown to a source that showed its pace earlier on the read', async () => {
    const t: TestClock = { now: 0 }
    const tip = () => 100_000 + Math.floor(t.now / 1000)
    // A backfill: fast up to block 1000, then a stretch of heavy blocks.
    const s0 = source(
      's0',
      async function* (query: any) {
        for (let n = query.fromBlock; ; n++) {
          t.now += n < 1_000 ? 100 : 5000
          yield batch(n)
        }
      },
      async () => cursor(tip()),
    )
    const s1 = source(
      's1',
      async function* () {
        yield batch(999_999)
      },
      async () => cursor(tip()),
    )
    const detection = { maxStalenessMs: null, paceWindowMs: 60_000, headTtlMs: 0, clock: () => t.now }
    const fb = fallback([s0, s1], detection)

    const verdicts = new Set<string | undefined>()
    for await (const _ of fb.getStream({ ...QUERY, fromBlock: 1 })) {
      verdicts.add(fb.metrics().pace?.verdict)
      if (t.now > 300_000) {
        break
      }
    }

    expect(verdicts).toContain('keeping_up')
    expect(verdicts).toContain('slowdown_allowed')
    expect(s1.reads).toHaveLength(0)
  })

  it('clears the pace report once the pipe is back at the tip', async () => {
    const t: TestClock = { now: 0 }
    const s0 = source(
      's0',
      following(t, () => 100),
      async () => cursor(tipAt(t)()),
    )
    const s1 = source(
      's1',
      async function* () {
        yield batch(999_999)
      },
      async () => cursor(tipAt(t)()),
    )
    const detection = { maxStalenessMs: null, paceWindowMs: 6000, headTtlMs: 0, clock: () => t.now }
    const fb = fallback([s0, s1], detection)

    const verdicts: (string | undefined)[] = []
    for await (const _ of fb.getStream({ ...QUERY, fromBlock: 900 })) {
      verdicts.push(fb.metrics().pace?.verdict)
      // A slow consumer at first; then an instant one, and the pipe catches up.
      if (t.now < 200_000) {
        t.now += 2000
      }
      if (t.now > 400_000) {
        break
      }
    }

    expect(verdicts).toContain('consumer_too_slow')
    expect(verdicts[verdicts.length - 1]).toBeUndefined()
  })

  it('keeps the pace window when a late answer to an older poll reads as a catch-up', async () => {
    const t: TestClock = { now: 0 }
    const tip = () => 100_000 + Math.floor(t.now / 1000)
    let served = 0
    const s0 = source(
      's0',
      async function* (query: any) {
        for (let n = query.fromBlock; ; n++) {
          t.now += 100
          served = n
          yield batch(n)
        }
      },
      async () => cursor(tip()),
    )
    // Once armed, the next poll of s1 times out, and then answers 5 blocks ahead of the pipe.
    let armed = false
    const s1 = source(
      's1',
      async function* () {},
      async () => {
        if (!armed) {
          return cursor(tip())
        }

        armed = false
        const height = served + 5
        await wait(150)

        return cursor(height)
      },
    )
    // At the boundary after that, s2 answers nothing, late enough for the answer of s1 to come.
    let s2Polls = 0
    const s2 = source(
      's2',
      async function* () {},
      async () => {
        s2Polls++
        if (s2Polls !== 2) {
          return cursor(tip())
        }

        await wait(80)

        return undefined
      },
    )
    const detection = {
      maxStalenessMs: null,
      paceWindowMs: 6000,
      headTtlMs: 0,
      headPollTimeoutMs: 100,
      clock: () => t.now,
    }
    const fb = fallback([s0, s1, s2], detection)

    const verdicts: (string | undefined)[] = []
    for await (const _ of fb.getStream({ ...QUERY, fromBlock: 900 })) {
      const verdict = fb.metrics().pace?.verdict
      if (verdict != null && verdicts.length === 0) {
        armed = true
        s2Polls = 0
      }
      if (verdict != null || verdicts.length > 0) {
        verdicts.push(verdict)
      }
      if (verdicts.length === 5) {
        break
      }
    }

    expect(s2Polls).toBeGreaterThan(2)
    expect(verdicts).toEqual(Array(5).fill('keeping_up'))
  })

  it('keeps a fast source when the consumer is the bottleneck', async () => {
    const t: TestClock = { now: 0 }
    const tip = tipAt(t)
    const s0 = source('s0', paced(t, 100), async () => cursor(tip()))
    const s1 = source(
      's1',
      async function* () {
        yield batch(999)
      },
      async () => cursor(tip()),
    )
    const detection = { maxStalenessMs: null, paceWindowMs: 6000, headTtlMs: 0, clock: () => t.now }
    const fb = fallback([s0, s1], detection)

    const verdicts = new Set<string | undefined>()
    for await (const _ of fb.getStream({ ...QUERY, fromBlock: 900 })) {
      verdicts.add(fb.metrics().pace?.verdict)
      // The consumer handles 0.5 blocks/s on a chain at 1 block/s.
      t.now += 2000
      if (t.now > 300_000) {
        break
      }
    }

    expect(s1.reads).toHaveLength(0)
    expect(verdicts).toContain('consumer_too_slow')
    expect(verdicts).not.toContain('failed_over')
  })

  it('doubles the stay-away when the source fails again soon after it is taken back', async () => {
    const t: TestClock = { now: 0 }
    const s0 = source(
      's0',
      following(t, () => 5000),
      async () => cursor(tipAt(t)()),
    )
    const s1 = source(
      's1',
      following(t, () => 100),
      async () => cursor(tipAt(t)()),
    )
    const detection = { maxStalenessMs: null, paceWindowMs: 60_000, headTtlMs: 0, clock: () => t.now }
    const fb = fallback([s0, s1], detection, { strategy: { reclaimBackoffMs: 60_000 } })

    const failures = failureLog(fb, 0)
    for await (const _ of fb.getStream({ ...QUERY, fromBlock: 900 })) {
      failures.observe()
      if (t.now > 400_000) {
        break
      }
    }

    expect(failures.details[0]).toContain('(not preferred again for 60000ms)')
    expect(failures.details[1]).toContain('(not preferred again for 120000ms)')
  })

  it('starts the stay-away again from the base after a long spell of good service', async () => {
    const t: TestClock = { now: 0 }
    // Slow at first, fast from 150 s to 400 s, slow again after that.
    const s0ms = () => (t.now >= 150_000 && t.now < 400_000 ? 100 : 5000)
    const s0 = source('s0', following(t, s0ms), async () => cursor(tipAt(t)()))
    const s1 = source(
      's1',
      following(t, () => 100),
      async () => cursor(tipAt(t)()),
    )
    const detection = { maxStalenessMs: null, paceWindowMs: 60_000, headTtlMs: 0, clock: () => t.now }
    const fb = fallback([s0, s1], detection, { strategy: { reclaimBackoffMs: 60_000 } })

    const failures = failureLog(fb, 0)
    for await (const _ of fb.getStream({ ...QUERY, fromBlock: 900 })) {
      failures.observe()
      if (t.now > 600_000) {
        break
      }
    }

    expect(failures.details).toHaveLength(2)
    expect(failures.details[0]).toContain('(not preferred again for 60000ms)')
    expect(failures.details[1]).toContain('(not preferred again for 60000ms)')
  })

  it('keeps a spell of good service that ended when another source took over', async () => {
    const t: TestClock = { now: 0 }
    // Slow at first, fast from 150 s, a fault at 400 s, slow again after that.
    let faulted = false
    const s0 = source(
      's0',
      async function* (query: any) {
        for (let n = query.fromBlock; ; n++) {
          if (t.now >= 400_000 && !faulted) {
            faulted = true
            throw new Error('connection reset')
          }

          const ms = t.now >= 150_000 && t.now < 400_000 ? 100 : 5000
          t.now = Math.max(t.now + ms, (n - 1_000) * 1000)
          yield batch(n)
        }
      },
      async () => cursor(tipAt(t)()),
    )
    const s1 = source(
      's1',
      following(t, () => 100),
      async () => cursor(tipAt(t)()),
    )
    const detection = { maxStalenessMs: null, paceWindowMs: 60_000, headTtlMs: 0, clock: () => t.now }
    const fb = fallback([s0, s1], detection, { strategy: { reclaimBackoffMs: 60_000 } })

    const failures = failureLog(fb, 0)
    for await (const _ of fb.getStream({ ...QUERY, fromBlock: 900 })) {
      failures.observe()
      if (t.now > 800_000) {
        break
      }
    }

    // s0 served well from 150 s to the fault, longer than its stay-away.
    expect(failures.details[0]).toContain('(not preferred again for 60000ms)')
    expect(failures.details[1]).toContain('connection reset')
    expect(failures.details[2]).toContain('(not preferred again for 60000ms)')
  })

  it('goes back to the fastest of the slow sources, and then stays on it', async () => {
    const t: TestClock = { now: 0 }
    const tip = tipAt(t)
    // Every source is slower than the chain at 1 block/s; s1 is the least slow.
    const s0 = source('s0', paced(t, 10_000), async () => cursor(tip()))
    const s1 = source('s1', paced(t, 5000), async () => cursor(tip()))
    const s2 = source('s2', paced(t, 20_000), async () => cursor(tip()))
    const detection = { maxStalenessMs: null, paceWindowMs: 60_000, headTtlMs: 0, clock: () => t.now }
    const fb = fallback([s0, s1, s2], detection)

    const actives: number[] = []
    const verdicts: (string | undefined)[] = []
    for await (const _ of fb.getStream({ ...QUERY, fromBlock: 900 })) {
      const m = fb.metrics()
      if (actives[actives.length - 1] !== m.activeIndex) {
        actives.push(m.activeIndex!)
      }
      verdicts.push(m.pace?.verdict)
      if (t.now > 600_000) {
        break
      }
    }

    // When s2 is too slow, every other source is kept away: the pipe goes back to s1, the fastest.
    expect(actives).toEqual([0, 1, 2, 1])
    expect(verdicts).toContain('no_better_source')
  })
})

describe('FallbackClient — reclaim and abort correctness', () => {
  it('reclaims a recovered primary that trails the cursor by normal ingestion lag', async () => {
    // The canonical topology: a portal primary blips, a hot standby takes over at the tip, the
    // primary recovers. A portal's head always trails the block a hot source just delivered, so a
    // reclaim rule demanding `head >= cursor` would strand the pipe on the expensive standby
    // forever. Only a source that is *structurally* behind should be refused.
    let now = 0
    let attempts = 0
    const primary = source(
      'primary',
      async function* () {
        attempts++
        if (attempts === 1) {
          throw new Error('blip')
        }
        yield batch(500) // reclaimed
      },
      async () => cursor(97), // head trails the standby's cursor by a few blocks
    )
    const standby = source(
      'standby',
      async function* () {
        for (let n = 98; n <= 103; n++) {
          yield batch(n)
          now += 50 // let the primary's cooldown elapse
        }
      },
      async () => cursor(103),
    )
    const fb = fallback([primary, standby], {
      clock: () => now,
      cooldownMs: 20,
      headTtlMs: 0,
      livenessRecoverThreshold: 1,
      maxStalenessMs: null,
      maxLagBlocks: 10,
    })

    const got = await collect(fb)

    expect(got).toContain(500) // the primary was taken back
    expect(fb.metrics().switchCount).toBe(2) // primary → standby → primary
  })

  it('refuses to reclaim a source that is structurally behind the pipe', async () => {
    let now = 0
    let attempts = 0
    const exhausted = source(
      'exhausted',
      async function* () {
        attempts++
        if (attempts === 1) {
          throw new Error('blip')
        }
        yield batch(500) // must NOT be reached
      },
      async () => cursor(3), // stuck far behind, e.g. a finalized-only source past its frontier
    )
    const tip = source(
      'tip',
      async function* () {
        for (let n = 98; n <= 103; n++) {
          yield batch(n)
          now += 50
        }
      },
      async () => cursor(103),
    )
    const fb = fallback([exhausted, tip], {
      clock: () => now,
      cooldownMs: 20,
      headTtlMs: 0,
      livenessRecoverThreshold: 1,
      maxStalenessMs: null,
      maxLagBlocks: 10,
    })

    const got = await collect(fb)

    expect(got).not.toContain(500)
    expect(fb.metrics().switchCount).toBe(1) // handed off once and stayed
  })

  it('refuses to reclaim a source behind the pipe when its latest head poll failed', async () => {
    let now = 0
    let attempts = 0
    let polls = 0
    const behind = source(
      'behind',
      async function* () {
        attempts++
        if (attempts === 1) {
          throw new Error('blip')
        }
        yield batch(500) // must NOT be reached
      },
      async () => {
        polls++
        if (polls > 1) {
          throw new Error('head down')
        }

        return cursor(3)
      },
    )
    const tip = source(
      'tip',
      async function* () {
        for (let n = 98; n <= 103; n++) {
          yield batch(n)
          now += 50
        }
      },
      async () => cursor(103),
    )
    const fb = fallback([behind, tip], {
      clock: () => now,
      cooldownMs: 20,
      headTtlMs: 0,
      livenessRecoverThreshold: 1,
      livenessFailThreshold: 10,
      maxStalenessMs: null,
      maxLagBlocks: 10,
    })

    const got = await collect(fb)

    expect(got).not.toContain(500)
    expect(fb.metrics().switchCount).toBe(1)
  })

  it('a stream restarted after a fork does not select an exhausted finalized-only source again', async () => {
    // "Cheap bulk, then follow the tip": the primary stops at its finalized head and the pipe
    // follows the tip on the standby. A fork ends that stream; the next one must start on the
    // standby, or it stalls `maxStalenessMs` on the primary before it fails over again.
    let now = 0
    const exhausted = source(
      'exhausted',
      async function* () {
        yield batch(100)
        while (true) {
          now += 40
          yield emptyBatch() // past its finalized head: answering, not progressing
        }
      },
      async () => cursor(100),
    )
    let tipReads = 0
    const tip = source(
      'tip',
      async function* () {
        tipReads++
        if (tipReads === 1) {
          for (let n = 101; n <= 104; n++) {
            now += 50
            yield batch(n)
          }
          throw new ForkException([cursor(102)], { fromBlock: 105, parentBlockHash: '0x104' })
        }

        yield batch(103)
        yield batch(104)
      },
      async () => cursor(110),
    )
    const fb = fallback([exhausted, tip], {
      clock: () => now,
      cooldownMs: 20,
      headTtlMs: 0,
      maxStalenessMs: 100,
      freshnessTickMs: 10,
      maxLagBlocks: null,
    })

    await expect(collect(fb)).rejects.toBeInstanceOf(ForkException)
    const exhaustedReads = exhausted.reads.length

    expect(await collect(fb, { ...QUERY, fromBlock: 103 })).toEqual([103, 104])
    expect(exhausted.reads.length).toBe(exhaustedReads)
    expect(fb.metrics().switchCount).toBe(1)
  })

  it('keeps an exhausted source out across forks that come before any block of a stream', async () => {
    // A fork deeper than the canonical window takes several forks, and each restarted stream can
    // reach a boundary before its first block (a batch with only a finalized head). A head sampled
    // there must still be measured against the pipe's position, the block the stream resumes after,
    // or the exhausted source reads as level.
    let now = 0
    const exhausted = source(
      'exhausted',
      async function* () {
        yield batch(100)
        while (true) {
          now += 40
          yield emptyBatch()
        }
      },
      async () => cursor(100),
    )
    let tipReads = 0
    const tip = source(
      'tip',
      async function* () {
        tipReads++
        if (tipReads === 1) {
          for (let n = 101; n <= 104; n++) {
            now += 50
            yield batch(n)
          }
          throw new ForkException([cursor(103, '0xb103')], { fromBlock: 105, parentBlockHash: '0x104' })
        }
        if (tipReads === 2) {
          now += 50
          yield emptyBatch() // finality only: a boundary with no block of this stream
          throw new ForkException([cursor(102, '0xb102')], { fromBlock: 104, parentBlockHash: '0x103' })
        }

        yield batch(103)
        yield batch(104)
      },
      async () => cursor(110),
    )
    const fb = fallback([exhausted, tip], {
      clock: () => now,
      cooldownMs: 20,
      headTtlMs: 0,
      maxStalenessMs: 100,
      freshnessTickMs: 10,
      maxLagBlocks: null,
    })

    await expect(collect(fb)).rejects.toBeInstanceOf(ForkException)
    const exhaustedReads = exhausted.reads.length

    await expect(collect(fb, { ...QUERY, fromBlock: 104, parentBlockHash: '0x103' })).rejects.toBeInstanceOf(
      ForkException,
    )
    expect(await collect(fb, { ...QUERY, fromBlock: 103, parentBlockHash: '0x102' })).toEqual([103, 104])
    expect(exhausted.reads.length).toBe(exhaustedReads)
  })

  it('keeps an exhausted source out when its head was never sampled after it was left', async () => {
    // Heads of the other sources are polled at the active source's boundaries, but not while they
    // cool down. A tip source that delivers within the cooldown leaves no sample of the exhausted
    // one: a source left for not progressing has then not shown it is level again.
    let now = 0
    const exhausted = source(
      'exhausted',
      async function* () {
        yield batch(100)
        while (true) {
          now += 40
          yield emptyBatch()
        }
      },
      async () => cursor(100),
    )
    let tipReads = 0
    const tip = source(
      'tip',
      async function* () {
        tipReads++
        if (tipReads === 1) {
          yield batch(101)
          yield batch(102)
          now += 1_000 // the exhausted source's cooldown ends only after the last boundary
          throw new ForkException([cursor(101)], { fromBlock: 103, parentBlockHash: '0x102' })
        }

        yield batch(102)
      },
      async () => cursor(110),
    )
    const fb = fallback([exhausted, tip], {
      clock: () => now,
      cooldownMs: 500,
      headTtlMs: 0,
      maxStalenessMs: 100,
      freshnessTickMs: 10,
      maxLagBlocks: null,
    })

    await expect(collect(fb)).rejects.toBeInstanceOf(ForkException)
    const exhaustedReads = exhausted.reads.length

    expect(await collect(fb, { ...QUERY, fromBlock: 102, parentBlockHash: '0x101' })).toEqual([102])
    expect(exhausted.reads.length).toBe(exhaustedReads)
  })

  it("does not carry one source's unproductive wait into the next source it drives", async () => {
    // A failover can re-select the SAME source (single source, or an all-down gap it recovers from
    // first). Inheriting the previous run's stall clock judges it stale on its very first empty
    // batch — before it has had any chance to deliver — and with nothing else eligible that is a
    // livelock, not a failover.
    let now = 0
    let runs = 0
    const only = source('only', async function* () {
      runs++
      if (runs === 1) {
        for (let i = 0; i < 5; i++) {
          yield emptyBatch()
          now += 40
        }
        throw new Error('dropped')
      }
      // The fresh run also starts unproductive: it must get the full window of its own.
      yield emptyBatch()
      now += 10
      yield batch(1)
    })
    const fb = fallback([only], {
      clock: () => now,
      cooldownMs: 0,
      maxStalenessMs: 100,
      freshnessTickMs: 10,
      maxLagBlocks: null,
      allDownPollMs: 1,
    })

    expect(await collect(fb)).toEqual([1])
    expect(fb.metrics().switchCount).toBe(0)
  })

  it('ignores the cached head of an unhealthy source when deciding if anything is ahead', async () => {
    // A source can report a head far ahead and then go unhealthy through its *capability* probe,
    // which leaves that head sitting in the cache. Treating it as "fresher" fails the active source
    // over towards a source the selector will refuse to pick — an all-down gap caused by a standby
    // that was never eligible.
    let now = 0
    const active = source('active', async function* () {
      yield batch(10)
      for (let i = 0; i < 8; i++) {
        yield emptyBatch() // answering, not progressing
        now += 40
      }
      yield batch(11)
    })
    const poisoned = {
      // Always reachable, always looks far ahead.
      ...source(
        'poisoned',
        async function* () {},
        async () => cursor(9_999),
      ),
      probeCapability: async () => ({
        ok: false,
        cause: { check: 'capability' as const, reason: 'http' as const, code: 400, detail: 'x' },
      }),
    }
    const fb = fallback([active, poisoned], {
      clock: () => now,
      maxStalenessMs: 100,
      freshnessTickMs: 10,
      headTtlMs: 0,
      capabilityProbeIntervalMs: 0,
      maxLagBlocks: null,
      cooldownMs: 60_000,
    })

    expect(await collect(fb)).toEqual([10, 11])
    expect(servedLast(fb)).toBe(0) // never chased a source that could not be selected
    expect(fb.metrics().switchCount).toBe(0)
  })
})

describe('FallbackClient — head-poll timeout (robustness)', () => {
  // A head poll that never resolves — models a sick standby: TCP up, no response.
  const hangHead = (): Promise<BlockRef | undefined> => new Promise<BlockRef | undefined>(() => {})

  it('a sick standby whose getHead hangs does not stall the healthy active source', async () => {
    const s0 = source('s0', async function* () {
      yield batch(1)
      yield batch(2)
      yield batch(3)
    })
    // Its head poll hangs; without the timeout, the per-batch lag check would block s0 forever.
    const s1 = source('s1', async function* () {}, hangHead)
    const fb = fallback([s0, s1], {
      maxLagBlocks: 10,
      maxStalenessMs: null,
      headTtlMs: 0,
      headPollTimeoutMs: 20,
      livenessFailThreshold: 1, // one timed-out poll condemns the sick standby
      cooldownMs: 60_000,
    })

    expect(await collect(fb)).toEqual([1, 2, 3]) // the healthy primary streamed to completion
    expect(servedLast(fb)).toBe(0)
    const s1health = fb.metrics().sources[1]
    expect(s1health.health).toBe('unhealthy')
    expect(s1health.cause).toMatchObject({ check: 'liveness', reason: 'timeout' })
  }, 5000)
})

describe('FallbackClient — switch-up', () => {
  it.each([
    { switchUpProbationMs: 180_000, behindAt: undefined, failAt: undefined, back: 360_000 },
    { switchUpProbationMs: 0, behindAt: undefined, failAt: undefined, back: 180_000 },
    { switchUpProbationMs: 180_000, behindAt: 240_000, failAt: undefined, back: 480_000 },
    { switchUpProbationMs: 180_000, behindAt: undefined, failAt: 240_000, back: 600_000 },
  ])(
    'switches back after a probation of $switchUpProbationMs, the head behind at $behindAt, failed at $failAt',
    async ({ switchUpProbationMs, behindAt, failAt, back }) => {
      // s0 is healthy after 3 polls, at 180 s. Its probation starts there, and starts over if its
      // head falls behind the pipe or fails.
      const t: TestClock = { now: 0 }
      let backAt: number | undefined
      const s0 = source(
        's0',
        async function* (query) {
          if (s0.reads.length === 1) {
            throw new Error('s0 down')
          }

          backAt = t.now
          yield batch(query.fromBlock)
        },
        async () => {
          if (t.now === failAt) {
            throw new Error('s0 head failed')
          }

          return cursor(t.now === behindAt ? 50 : 1000)
        },
      )
      const s1 = source(
        's1',
        async function* (query) {
          for (let n = query.fromBlock; n < 120; n++) {
            t.now += 60_000
            yield batch(n)
          }
        },
        async () => cursor(1000),
      )
      const detection = {
        cooldownMs: 0,
        headTtlMs: 0,
        maxStalenessMs: null,
        paceWindowMs: null,
        livenessFailThreshold: 1,
        clock: () => t.now,
      }
      const fb = fallback([s0, s1], detection, { strategy: { switchUpProbationMs } })

      await collect(fb, { ...QUERY, fromBlock: 100 })

      expect(backAt).toBe(back)
    },
  )

  it.each([
    { switchUpProbationMs: 180_000, reads: 1 },
    { switchUpProbationMs: 0, reads: 2 },
  ])(
    'starts a new stream on the source the last one drove while the primary is on probation ($switchUpProbationMs)',
    async ({ switchUpProbationMs, reads }) => {
      const s0 = source(
        's0',
        async function* (query) {
          if (s0.reads.length === 1) {
            throw new Error('s0 down')
          }

          yield batch(query.fromBlock)
        },
        async () => cursor(1000),
      )
      const s1 = source(
        's1',
        async function* (query) {
          yield batch(query.fromBlock)
        },
        async () => cursor(1000),
      )
      const fb = fallback([s0, s1], { cooldownMs: 0 }, { strategy: { switchUpProbationMs } })

      await collect(fb, { ...QUERY, fromBlock: 1 })
      await collect(fb, { ...QUERY, fromBlock: 2 })

      expect(s0.reads).toHaveLength(reads)
    },
  )

  it('goes back to the source it left when the switch-up target fails at once', async () => {
    // s0 comes back from its cooldown but never shows liveness, so switch-up passes over it for s1.
    const s0 = source('s0', async function* (query) {
      if (s0.reads.length === 1) {
        throw new Error('s0 down')
      }

      yield batch(query.fromBlock)
    })
    const s1 = source(
      's1',
      async function* () {
        throw new Error('s1 down')
      },
      async () => cursor(100),
    )
    const s2 = source(
      's2',
      async function* (query) {
        for (let n = query.fromBlock; n <= 8; n++) {
          yield batch(n)
        }
      },
      async () => cursor(100),
    )
    const fb = fallback([s0, s1, s2], {
      cooldownMs: 0,
      headTtlMs: 0,
      maxStalenessMs: null,
      paceWindowMs: null,
    })

    expect(await collect(fb, { ...QUERY, fromBlock: 1 })).toEqual([1, 2, 3, 4, 5, 6, 7, 8])
    expect(s1.reads.length).toBeGreaterThan(1)
    expect(s0.reads).toHaveLength(1)
  })
})

describe('FallbackClient — refusals', () => {
  const httpError = (status: number) =>
    Object.assign(new Error(`Got ${status}`), { name: 'HttpError', response: { status, body: '' } })

  it('reports a source that refuses 3 data requests in a row, and counts no other failure', async () => {
    // s0's head is rate-limited too: a head request is not a data request.
    const s0errors = [httpError(403), new Error('boom'), httpError(403), httpError(403)]
    const s0 = source(
      's0',
      async function* () {
        throw s0errors.shift()
      },
      async () => {
        throw httpError(429)
      },
    )
    const s1errors = [httpError(401), httpError(401), new Error('boom')]
    const s1 = source(
      's1',
      async function* () {
        const error = s1errors.shift()
        if (error) {
          throw error
        }

        yield batch(1)
        yield batch(2)
      },
      async () => cursor(2),
    )
    const logger = defaultLogger({ level: 'silent' })
    const warn = vi.spyOn(logger, 'warn')
    const fb = fallback([s0, s1], { cooldownMs: 0, headTtlMs: 0 }, { logger })

    expect(await collect(fb)).toEqual([1, 2])

    const refusalWarnings = warn.mock.calls.filter(([, message]) => /refused/.test(String(message)))
    expect(fb.metrics().sources.map((s) => s.refusals)).toEqual([3, 0])
    expect(refusalWarnings).toEqual([[expect.objectContaining({ source: 's0', code: 403 }), expect.any(String)]])
  })

  it('counts a rate-limited capability probe as a refused data request', async () => {
    const s0 = source('s0', async function* () {
      yield batch(1)
      await wait(20)
      yield batch(2)
    })
    const s1: FallbackClientSource = {
      ...source(
        's1',
        async function* () {},
        async () => cursor(10),
      ),
      probeCapability: async () => RATE_LIMITED,
    }
    const fb = fallback([s0, s1], { headTtlMs: 0 })

    expect(await collect(fb)).toEqual([1, 2])
    expect(fb.metrics().sources[1].refusals).toBe(1)
  })
})

describe('FallbackClient — capability probe height', () => {
  it.each([
    { case: 'in a backfill', frontier: 10, claim: 1000, probed: 26 },
    { case: 'near the tip', frontier: 990, claim: 1000, probed: 984 },
    { case: 'below the tip margin', frontier: 1, claim: 5, probed: 0 },
  ])(
    'probes the blocks the pipe reads next, below the head of the source, $case',
    async ({ frontier, claim, probed }) => {
      const s0 = source('s0', async function* () {
        yield batch(frontier)
        await wait(20)
      })
      const heights: number[] = []
      const s1: FallbackClientSource = {
        ...source(
          's1',
          async function* () {},
          async () => cursor(claim),
        ),
        probeCapability: async (at) => {
          heights.push(at!.number)

          return { ok: true }
        },
      }
      const fb = fallback([s0, s1], { headTtlMs: 0 })

      await collect(fb, { ...QUERY, fromBlock: frontier })

      expect(heights).toEqual([probed])
    },
  )
})

describe('FallbackClient — transient probe failures', () => {
  it('reports a rate-limited probe as a liveness failure', async () => {
    const s0 = source('s0', async function* () {
      yield batch(1)
      await wait(20)
      yield batch(2)
    })
    const s1 = source(
      's1',
      async function* () {
        throw Object.assign(new Error('Got 429'), { name: 'HttpError', response: { status: 429, body: '' } })
      },
      async () => cursor(10),
    )
    // A probe timeout shorter than the first retry pause gives the verdict at once.
    const fb = new FallbackClient({
      sources: [s0, s1],
      detection: { capabilityProbe: { timeoutMs: 500 }, livenessFailThreshold: 1, headTtlMs: 0 },
      logger: silent,
    })

    await collect(fb)
    const standby = fb.metrics().sources[1]

    expect(standby).toMatchObject({ health: 'unhealthy', cause: { check: 'liveness', reason: 'http', code: 429 } })
    expect(standby.cause?.detail).toMatch(/^liveness check failed/)
  })

  it('reports a custom probe that throws a rate limit as a liveness failure', async () => {
    const s0 = source('s0', async function* () {
      yield batch(1)
      await wait(20)
      yield batch(2)
    })
    const s1 = {
      ...source(
        's1',
        async function* () {},
        async () => cursor(10),
      ),
      probeCapability: async (): Promise<ProbeResult> => {
        throw Object.assign(new Error('Got 429'), { name: 'HttpError', response: { status: 429, body: '' } })
      },
    }
    const fb = fallback([s0, s1], { livenessFailThreshold: 1, headTtlMs: 0 })

    await collect(fb)

    expect(fb.metrics().sources[1]).toMatchObject({ health: 'unhealthy', cause: { check: 'liveness', code: 429 } })
  })

  it('ends the signal it gives a probe when the stream ends', async () => {
    let signal: AbortSignal | undefined
    const s0 = source('s0', async function* () {
      yield batch(1)
      await wait(5)
      yield batch(2)
    })
    const s1 = {
      ...source(
        's1',
        async function* () {},
        async () => cursor(10),
      ),
      probeCapability: async (_at?: BlockCursor, probeSignal?: AbortSignal) => {
        signal = probeSignal

        return { ok: true }
      },
    }
    const fb = fallback([s0, s1])

    await collect(fb)

    expect(signal?.aborted).toBe(true)
  })

  it('starts no probe, and counts no verdict, once the consumer aborts the read', async () => {
    const abort = new AbortController()
    let probes = 0
    const s0 = source('s0', async function* () {
      yield batch(1)
      await wait(50)
      yield batch(2)
    })
    const s1 = {
      ...source(
        's1',
        async function* () {},
        async () => {
          abort.abort()
          await wait(20)

          return cursor(10)
        },
      ),
      probeCapability: async (): Promise<ProbeResult> => {
        probes++

        return RATE_LIMITED
      },
    }
    const fb = fallback([s0, s1], { livenessFailThreshold: 1 })

    await collect(fb, QUERY, { abort: abort.signal })

    expect(probes).toBe(0)
    expect(fb.metrics().sources[1].health).not.toBe('unhealthy')
  })

  it.each([
    {
      name: 'keeps the probe interval when it is longer than the cooldown',
      clockAt: [undefined, 31_000, 60_001, undefined],
      probeMs: 0,
      detection: { capabilityProbeIntervalMs: 60_000 },
      probesAtBatch: [0, 1, 1, 2],
    },
    {
      name: 'waits the probe interval from the end of a probe that is slow to fail',
      clockAt: [undefined, undefined, 70_001, 100_001, undefined],
      probeMs: 40_000,
      detection: { capabilityProbeIntervalMs: 60_000 },
      probesAtBatch: [0, 1, 1, 1, 2],
    },
    {
      name: 'waits the cooldown when it is longer than the probe interval',
      clockAt: [undefined, undefined, 6000, 30_001, undefined],
      probeMs: 0,
      detection: {},
      probesAtBatch: [0, 1, 1, 1, 2],
    },
  ])('$name', async ({ clockAt, probeMs, detection, probesAtBatch }) => {
    let now = 0
    let probes = 0
    const s0 = source('s0', async function* () {
      for (const [i, at] of clockAt.entries()) {
        if (i > 0) {
          await wait(5)
        }
        if (at != null) {
          now = at
        }

        yield batch(i + 1)
      }
    })
    const s1 = {
      ...source(
        's1',
        async function* () {},
        async () => cursor(10),
      ),
      probeCapability: async (): Promise<ProbeResult> => {
        probes++
        now += probeMs

        return RATE_LIMITED
      },
    }
    const fb = fallback([s0, s1], { clock: () => now, headTtlMs: 0, ...detection })

    const seen: number[] = []
    const health: string[] = []
    for await (const _ of fb.getStream(QUERY)) {
      seen.push(probes)
      health.push(fb.metrics().sources[1].health)
    }

    expect(seen).toEqual(probesAtBatch)
    // A source that could not answer two probes still answered its head polls in between.
    expect(health).not.toContain('unhealthy')
  })

  it('keeps the cooldown of a source that could not answer when the stream restarts', async () => {
    let now = 0
    let probes = 0
    const s0 = source('s0', async function* () {
      yield batch(1)
      await wait(5)
      yield batch(2)
    })
    const s1 = {
      ...source(
        's1',
        async function* () {},
        async () => cursor(10),
      ),
      probeCapability: async (): Promise<ProbeResult> => {
        probes++

        return RATE_LIMITED
      },
    }
    const fb = fallback([s0, s1], { clock: () => now, headTtlMs: 0 })

    await collect(fb)
    // Past the probe interval, inside the cooldown: a stream restarted after a fork.
    now = 6000
    await collect(fb)
    const inCooldown = probes
    now = 30_001
    await collect(fb)

    expect({ inCooldown, afterCooldown: probes }).toEqual({ inCooldown: 1, afterCooldown: 2 })
  })

  it('ends the read of the generic probe when the consumer aborts', async () => {
    const abort = new AbortController()
    let probeSignal: AbortSignal | undefined
    const s0 = source('s0', async function* () {
      yield batch(1)
      await wait(50)
      yield batch(2)
    })
    const s1 = source(
      's1',
      async function* () {},
      async () => cursor(10),
    )
    vi.spyOn(s1.client, 'getStream').mockImplementation((_query, options) => {
      probeSignal = options?.request?.abort

      return (async function* () {
        await hang()
      })()
    })
    const fb = new FallbackClient({ sources: [s0, s1], detection: { headTtlMs: 0 }, logger: silent })

    const stream = fb.getStream(QUERY, { request: { abort: abort.signal } })[Symbol.asyncIterator]()
    await stream.next()
    const second = stream.next()
    await vi.waitFor(() => expect(probeSignal).toBeDefined())
    const beforeAbort = probeSignal?.aborted
    abort.abort()

    expect({ beforeAbort, afterAbort: probeSignal?.aborted }).toEqual({ beforeAbort: false, afterAbort: true })
    await second.catch(() => {})
    await stream.return?.()
  })
})

describe('FallbackClient — slow and stuck heads', () => {
  it('counts one slow head request as one liveness failure, and keeps its late answer', async () => {
    let now = 0
    const s0 = source('s0', async function* () {
      yield batch(1)
      now = 1500
      yield batch(2)
      await wait(40)
      yield batch(3)
      yield batch(4)
    })
    let calls = 0
    const s1 = source(
      's1',
      async function* () {},
      async () => {
        calls++
        if (calls > 1) {
          return hang()
        }

        await wait(30)

        return cursor(100)
      },
    )
    const fb = fallback([s0, s1], { clock: () => now, headPollTimeoutMs: 10, headTtlMs: 1000 })

    const chainHeads: (number | undefined)[] = []
    const health: string[] = []
    for await (const _ of fb.getStream(QUERY)) {
      chainHeads.push(fb.metrics().chainHead)
      health.push(fb.metrics().sources[1].health)
    }

    expect(chainHeads).toEqual([undefined, 1, 2, 100])
    expect(health).not.toContain('unhealthy')
    expect(calls).toBe(1)
  })

  it('uses a standby head that answers after its poll timed out', async () => {
    const s0 = source('s0', async function* () {
      yield batch(1)
      await wait(60)
      yield batch(2)
      yield batch(3)
    })
    const s1 = source(
      's1',
      async function* () {},
      async () => {
        await wait(30)

        return cursor(100)
      },
    )
    const fb = fallback([s0, s1], { headPollTimeoutMs: 10, headTtlMs: 10_000 })

    // A batch shows the head polled at the boundary before it.
    const chainHeads: (number | undefined)[] = []
    for await (const _ of fb.getStream(QUERY)) {
      chainHeads.push(fb.metrics().chainHead)
    }

    expect(chainHeads).toEqual([undefined, 1, 100])
  })

  it('does not let a late head from an earlier stream answer for a later one', async () => {
    let streams = 0
    const s0 = source('s0', async function* () {
      streams++
      yield batch(1)
      if (streams === 1) {
        return
      }

      await wait(60)
      yield batch(2)
      yield batch(3)
    })
    let polls = 0
    const s1 = source(
      's1',
      async function* () {},
      async () => {
        polls++
        if (polls === 1) {
          await wait(40)

          return cursor(100)
        }

        return cursor(200)
      },
    )
    const fb = fallback([s0, s1], { headPollTimeoutMs: 10, headTtlMs: 10_000 })

    await collect(fb)
    const chainHeads: (number | undefined)[] = []
    for await (const _ of fb.getStream(QUERY, { finalized: true })) {
      chainHeads.push(fb.metrics().chainHead)
    }

    // The later stream's first poll finds the earlier request in flight and skips; the late hot
    // head must not answer for the finalized commitment, so the next poll asks again.
    expect(chainHeads).toEqual([undefined, 1, 200])
    expect(polls).toBe(2)
  })

  it('sends no head request to a source while an earlier one has not settled', async () => {
    const s0 = source('s0', async function* () {
      for (let n = 1; n <= 6; n++) {
        yield batch(n)
      }
    })
    const s1 = source('s1', async function* () {}, hang)
    const fb = fallback([s0, s1], { headPollTimeoutMs: 5, headTtlMs: 0, livenessFailThreshold: 100 })

    expect(await collect(fb)).toEqual([1, 2, 3, 4, 5, 6])
    expect(s1.client.getHead).toHaveBeenCalledTimes(1)
  })

  it('sends no head poll to a source while its startup head lookup has not settled', async () => {
    const s0 = source(
      's0',
      async function* () {
        for (let n = 1; n <= 3; n++) {
          yield batch(n)
        }
      },
      async () => cursor(10),
    )
    const s1 = source('s1', async function* () {}, hang)
    const fb = fallback([s0, s1], { headPollTimeoutMs: 5, headTtlMs: 0, livenessFailThreshold: 100 })

    await fb.getHead()

    expect(await collect(fb)).toEqual([1, 2, 3])
    expect(s1.client.getHead).toHaveBeenCalledTimes(1)
  })

  it('sends no head poll to a source while an earlier startup lookup has not settled', async () => {
    const s0 = source('s0', async function* () {
      for (let n = 1; n <= 3; n++) {
        yield batch(n)
      }
    })
    const s1 = source('s1', async function* () {})
    vi.mocked(s1.client.getHead)
      .mockImplementationOnce(hang)
      .mockImplementation(async () => cursor(10))
    const fb = fallback([s0, s1], { headPollTimeoutMs: 5, headTtlMs: 0, livenessFailThreshold: 100 })

    // A source busy with the finalized lookup still answers the hot one.
    expect(await fb.getHead({ finalized: true })).toBeUndefined()
    expect(await fb.getHead()).toEqual(cursor(10))

    expect(await collect(fb)).toEqual([1, 2, 3])
    expect(s1.client.getHead).toHaveBeenCalledTimes(2)
  })
})

describe('FallbackClient — active capability confirmation', () => {
  it('reaches healthy by serving batches, without the standby capability probe ever running', async () => {
    let probed = 0
    const s0 = {
      ...source('s0', async function* () {
        yield batch(1)
        yield batch(2)
        yield batch(3)
        yield batch(4)
      }),
      probeCapability: async () => {
        probed++
        return { ok: true }
      },
    }
    const fb = fallback([s0], { livenessRecoverThreshold: 3, maxLagBlocks: null, maxStalenessMs: null })

    expect(await collect(fb)).toEqual([1, 2, 3, 4])
    // The active source proved capability by serving the query — the standby probe never ran for it,
    // yet it still left `unknown` for `healthy`.
    expect(probed).toBe(0)
    expect(fb.metrics().sources[0].health).toBe('healthy')
  })
})

describe('FallbackClient — BlockStreamClient surface', () => {
  it('getHead returns the highest head any source reports; getMetadata the first that answers', async () => {
    const s0 = source(
      's0',
      async function* () {},
      async () => cursor(10),
    )
    const s1 = source(
      's1',
      async function* () {},
      async () => cursor(42),
    )
    for (const s of [s0, s1]) {
      vi.spyOn(s.client, 'getMetadata').mockResolvedValue({
        dataset: s.name,
        aliases: [],
        real_time: true,
        start_block: 0,
      })
    }
    const fb = fallback([s0, s1])

    expect((await fb.getHead())?.number).toBe(42)
    expect((await fb.getMetadata()).dataset).toBe('s0')
  })

  it('reports finality conservatively: hot unless EVERY source is finalized-only', () => {
    // The flag tells a target whether a fork can arrive — it gates the target's rollback machinery
    // and whether a finalized-requiring target forces the finalized stream. One hot source in the
    // list is enough to make a fork reachable, so a mixed set must report hot.
    const hot = () => source('hot', async function* () {})
    const finalizedOnly = () => ({
      name: 'final',
      client: new StubPortalClient(async function* () {}, { finalized: true }),
    })

    expect(fallback([finalizedOnly(), hot()]).finalized).toBe(false) // mixed ⇒ hot
    expect(fallback([hot(), finalizedOnly()]).finalized).toBe(false) // order does not matter
    expect(fallback([finalizedOnly(), finalizedOnly()]).finalized).toBe(true)
    expect(fallback([hot(), hot()]).finalized).toBe(false)
  })

  it('getUrl names the active source', async () => {
    const s0 = source('s0', async function* () {
      throw new Error('down')
    })
    const s1 = source('s1', async function* () {
      yield batch(1)
    })
    const fb = fallback([s0, s1])

    expect(fb.getUrl()).toBe(s0.client.getUrl()) // nothing driven yet → primary
    await collect(fb)
    expect(fb.getUrl()).toBe(s1.client.getUrl())
  })
})

describe('FallbackClient — standby traffic', () => {
  it('skips boundary head polls entirely when nothing can consume them', async () => {
    // Lag detection off, not stale, most-preferred source active: the polled heads would feed no
    // verdict and no reclaim. Before the gate this cost one
    // `eth_getBlockByNumber`-class call per block per standby at tip pace (batch cadence > headTtlMs).
    let polls = 0
    const s0 = source('s0', async function* () {
      for (let n = 1; n <= 5; n++) {
        yield batch(n)
      }
    })
    const standby = source(
      'standby',
      async function* () {},
      async () => {
        polls++
        return cursor(1000)
      },
    )

    const fb = fallback([s0, standby], { headTtlMs: 0, maxLagBlocks: null, maxStalenessMs: null })

    const out = await collect(fb)

    expect(out).toEqual([1, 2, 3, 4, 5])
    expect(polls).toBe(0)
  })

  it('keeps polling at the boundary while lag detection is on', async () => {
    let polls = 0
    const s0 = source('s0', async function* () {
      for (let n = 1; n <= 3; n++) {
        yield batch(n)
      }
    })
    const standby = source(
      'standby',
      async function* () {},
      async () => {
        polls++
        return cursor(3)
      },
    )

    // Default detection (maxLagBlocks on); headTtlMs 0 so every boundary re-polls.
    const fb = fallback([s0, standby], { headTtlMs: 0 })
    await collect(fb)

    expect(polls).toBeGreaterThan(0)
  })

  it('skips boundary head polls on a standby when the strategy never reclaims (onFailureOnly)', async () => {
    const pollsIn = async (preferPrimary: 'eager' | 'onFailureOnly') => {
      let polls = 0
      const head = async () => {
        polls++
        return cursor(1000)
      }
      const s0 = source(
        's0',
        async function* () {
          throw new Error('s0 down')
        },
        head,
      )
      const s1 = source('s1', async function* () {
        for (let n = 1; n <= 5; n++) {
          yield batch(n)
        }
      })
      const s2 = source('s2', async function* () {}, head)

      const fb = fallback(
        [s0, s1, s2],
        { headTtlMs: 0, maxLagBlocks: null, maxStalenessMs: null },
        { strategy: { preferPrimary } },
      )
      expect(await collect(fb)).toEqual([1, 2, 3, 4, 5])

      return polls
    }

    // WP-63: with no reclaim possible, a non-primary active source is no reason to poll.
    expect(await pollsIn('onFailureOnly')).toBe(0)
    expect(await pollsIn('eager')).toBeGreaterThan(0)
  })

  it("prefers a source's cheap `getHeight` over `getHead` for the poll", async () => {
    // On an RPC source `getHeight` is `eth_blockNumber` while `getHead` is a block lookup; only
    // the number is consumed, so the cheap call must win whenever the client offers it.
    let heights = 0
    let heads = 0
    const s0 = source('s0', async function* () {
      for (let n = 1; n <= 3; n++) {
        yield batch(n)
      }
    })
    const standby = source(
      'standby',
      async function* () {},
      async () => {
        heads++
        return cursor(1000)
      },
    )
    // A PortalClient has no `getHeight`; an RPC client does.
    Object.assign(standby.client, {
      getHeight: async () => {
        heights++
        return 1000
      },
    })

    const fb = fallback([s0, standby], { headTtlMs: 0 })
    await collect(fb)

    expect(heights).toBeGreaterThan(0)
    expect(heads).toBe(0)
  })
})

describe('FallbackClient — probes, reclaim and head lookup', () => {
  it('ignores a capability probe that answers after its stream has ended', async () => {
    // Probes are fire-and-forget and outlive their stream (30s timeout by default). A late verdict
    // describes the query — and possibly the commitment — of a stream that is no longer running,
    // so letting it rule a source healthy or unhealthy would corrupt the next stream's view.
    const resolvers: ((r: { ok: boolean; cause?: any }) => void)[] = []
    const s0 = source('s0', async function* () {
      yield batch(1)
    })
    const standby = {
      ...source(
        'standby',
        async function* () {},
        async () => cursor(50),
      ),
      probeCapability: (() => new Promise((resolve) => resolvers.push(resolve as any))) as any,
    }
    // Lag detection keeps the standby polls (and so its probe) flowing at every boundary.
    const fb = fallback([s0, standby], { headTtlMs: 0, capabilityProbeIntervalMs: 0 })

    await collect(fb) // stream 1: drives s0, fires the standby's probe, then ends
    expect(resolvers).toHaveLength(1)
    await collect(fb) // stream 2 fires its own probe; stream 1's is still pending

    const before = fb.metrics().sources[1].health
    // Answer stream 1's probe, long after stream 1 is gone.
    resolvers[0]({ ok: false, cause: { check: 'capability', reason: 'http', code: 400, detail: 'stale verdict' } })
    await new Promise((r) => setTimeout(r, 10))

    expect(fb.metrics().sources[1].health).toBe(before) // the late answer changed nothing
    expect(fb.metrics().sources[1].cause).toBeUndefined()
  }, 10_000)

  it('ignores a capability probe that answers after its stream ended, before any other read', async () => {
    const resolvers: ((r: { ok: boolean; cause?: any }) => void)[] = []
    const s0 = source('s0', async function* () {
      yield batch(1)
    })
    const standby = {
      ...source(
        'standby',
        async function* () {},
        async () => cursor(50),
      ),
      probeCapability: (() => new Promise((resolve) => resolvers.push(resolve as any))) as any,
    }
    const fb = fallback([s0, standby], { headTtlMs: 0, capabilityProbeIntervalMs: 0 })

    await collect(fb)
    expect(resolvers).toHaveLength(1)

    const before = fb.metrics().sources[1].health
    resolvers[0]({ ok: false, cause: { check: 'capability', reason: 'http', code: 400, detail: 'stale verdict' } })
    await new Promise((r) => setTimeout(r, 10))

    expect(fb.metrics().sources[1].health).toBe(before)
    expect(fb.metrics().sources[1].cause).toBeUndefined()
  }, 10_000)

  it('reclaims a source dropped for stalling once it is level with the pipe again', async () => {
    // Demanding it be *ahead* of the cursor is a bar nothing can clear: the cursor is set by the
    // source currently driving at the tip, so a recovered primary that has caught up sits exactly
    // level with it and would stay demoted for the life of the stream.
    let caughtUp = false
    let currentTip = 100
    let runs = 0
    const primary = source(
      'primary',
      async function* () {
        runs++
        if (runs === 1) {
          yield batch(100)
          await hang() // stops progressing ⇒ dropped for staleness
        }
        yield batch(500) // must be reclaimed
      },
      // Level with the pipe once caught up — never ahead of a source driving at the tip.
      async () => cursor(caughtUp ? currentTip : 100),
    )
    const standby = source(
      'standby',
      async function* () {
        // Keeps delivering, so nothing ever fails it over: the ONLY way back to the primary is an
        // eager reclaim, which is what this test is about.
        for (let n = 101; n <= 140; n++) {
          currentTip = n
          yield batch(n)
          if (n === 103) {
            caughtUp = true // the primary has ingested up to the tip too
          }
          await wait(12)
        }
      },
      async () => cursor(140),
    )

    const fb = fallback([primary, standby], {
      cooldownMs: 20,
      headTtlMs: 0,
      livenessRecoverThreshold: 1,
      maxStalenessMs: 60,
      freshnessTickMs: 10,
      maxLagBlocks: 10,
    })

    const got: number[] = []
    const drain = (async () => {
      for await (const b of fb.getStream(QUERY)) {
        got.push(...b.blocks.map((x: any) => x.header.number))
        activeAtBatch.set(fb, fb.metrics().activeIndex)
      }
    })()
    drain.catch(() => {})
    await wait(600)

    expect(got).toContain(500) // the recovered primary was taken back
    expect(servedLast(fb)).toBe(0)
  }, 10_000)

  it('does not let one hung endpoint block the aggregate head lookup', async () => {
    // `from: 'latest'` resolves through getHead, so a source whose head poll never settles would
    // hang the pipe at startup even though another source can answer.
    const hung = source(
      'hung',
      async function* () {},
      () => new Promise<BlockRef | undefined>(() => {}),
    )
    const good = source(
      'good',
      async function* () {},
      async () => cursor(77),
    )
    const fb = fallback([hung, good], { headPollTimeoutMs: 20 })

    expect((await fb.getHead())?.number).toBe(77)
  }, 5000)

  it('waits for the first head without a limit when every source is slow', async () => {
    // A cold start (DNS, TLS, a lazy import) can exceed the head-poll guard on every source; the
    // `from: 'latest'` lookup must wait for it instead of failing the pipe at startup.
    const slow = (n: number) =>
      source(
        `slow-${n}`,
        async function* () {},
        async () => {
          await wait(60)
          return cursor(n)
        },
      )
    const fb = fallback([slow(10), slow(20)], { headPollTimeoutMs: 20 })

    expect((await fb.getHead())?.number).toBe(20)
  }, 5000)

  it('throws rather than reporting "no head" when no source answers within allDownTimeoutMs', async () => {
    // Reporting `undefined` here would resolve `from: 'latest'` to block 0 and silently backfill
    // the entire chain — "we could not ask" must not be passed off as "there is no head".
    const broken = (name: string) =>
      source(
        name,
        async function* () {},
        async () => {
          throw new Error('head down')
        },
      )
    const fb = fallback(
      [broken('broken-0'), broken('broken-1')],
      { headPollTimeoutMs: 20, allDownPollMs: 5 },
      { strategy: { allDownTimeoutMs: 30 } },
    )

    await expect(fb.getHead()).rejects.toThrowError(
      expect.objectContaining({ name: 'AllSourcesDownError', message: 'no fallback source could report a chain head' }),
    )
  }, 5000)

  it('asks every source again while none answers, and warns once', async () => {
    const answers = [undefined, undefined, cursor(42)]
    const s0 = source(
      's0',
      async function* () {},
      async () => {
        const answer = answers.shift()
        if (!answer) {
          throw new Error('head down')
        }

        return answer
      },
    )
    const logger = defaultLogger({ level: 'silent' })
    const warn = vi.spyOn(logger, 'warn')
    const fb = fallback([s0], { allDownPollMs: 5 }, { logger })

    expect(await fb.getHead()).toEqual(cursor(42))

    const waitWarnings = warn.mock.calls.filter(([, message]) => /could report a chain head/.test(String(message)))
    expect(waitWarnings).toHaveLength(1)
  }, 5000)

  it('stops asking when the head request is aborted', async () => {
    const s0 = source(
      's0',
      async function* () {},
      async () => {
        throw new Error('head down')
      },
    )
    const fb = fallback([s0], { allDownPollMs: 5 })
    const controller = new AbortController()

    const head = fb.getHead({ abort: controller.signal })
    controller.abort()

    await expect(head).rejects.toThrowError(expect.objectContaining({ name: 'AbortError' }))
  }, 5000)

  it('stops waiting on abort for a source that ignores the signal', async () => {
    const s0 = source(
      's0',
      async function* () {},
      () => new Promise<never>(() => {}),
    )
    const fb = fallback([s0])
    const controller = new AbortController()

    const head = fb.getHead({ abort: controller.signal })
    controller.abort()

    await expect(head).rejects.toThrowError(expect.objectContaining({ name: 'AbortError' }))
  }, 5000)

  it('still reports "no head" when a source genuinely answers that it has none', async () => {
    const empty = source(
      'empty',
      async function* () {},
      async () => undefined,
    )
    const fb = fallback([empty], { headPollTimeoutMs: 20 })

    await expect(fb.getHead()).resolves.toBeUndefined()
  }, 5000)
})

describe('FallbackClient — abort', () => {
  it('ends the stream on abort instead of failing over', async () => {
    const controller = new AbortController()
    const s0 = source('s0', async function* () {
      yield batch(1)
      controller.abort()
      throw new Error('request aborted')
    })
    const s1 = source('s1', async function* () {
      yield batch(2)
    })

    const out: number[] = []
    const fb = fallback([s0, s1])
    const stream = fb.getStream(QUERY, { request: { abort: controller.signal } })
    for await (const b of stream) {
      out.push(...b.blocks.map((x: any) => x.header.number))
    }

    expect(out).toEqual([1])
    expect(s1.reads).toHaveLength(0)
    // The error that the abort caused is not the source's fault.
    expect(fb.metrics().sources[0].health).not.toBe('unhealthy')
  })
})

/** A test that records each timer set while it runs, by its delay, and clears them when it ends. */
const withTimers = it.extend<{ timersSet: Map<number, NodeJS.Timeout[]> }>({
  timersSet: async ({}, use) => {
    const realSetTimeout = globalThis.setTimeout
    const set = new Map<number, NodeJS.Timeout[]>()
    const spy = vi.spyOn(globalThis, 'setTimeout').mockImplementation(((fn: () => void, ms = 0, ...args: unknown[]) => {
      const timer = realSetTimeout(fn, ms, ...args) as NodeJS.Timeout
      set.set(ms, [...(set.get(ms) ?? []), timer])

      return timer
    }) as typeof setTimeout)

    await use(set)
    spy.mockRestore()
    for (const timers of set.values()) {
      timers.forEach((timer) => clearTimeout(timer))
    }
  },
})

describe('FallbackClient — return() of a stream', () => {
  it.each([{ maxStalenessMs: 180_000 }, { maxStalenessMs: null }])(
    'ends the stream at once while the source does not answer (maxStalenessMs $maxStalenessMs)',
    async ({ maxStalenessMs }) => {
      const s0 = source('s0', async function* (query) {
        yield batch(query.fromBlock)
        if (s0.reads.length === 1) {
          await hang()
        }
      })
      const fb = fallback([s0], { maxStalenessMs })
      const stream = fb.getStream({ ...QUERY, fromBlock: 1 })[Symbol.asyncIterator]()

      await stream.next()
      const pending = stream.next()
      await wait(10)

      expect(await stream.return!()).toEqual({ done: true, value: undefined })
      expect(await pending).toEqual({ done: true, value: undefined })
      expect(await collect(fb, { ...QUERY, fromBlock: 2 })).toEqual([2])
      expect(fb.metrics().sources[0].health).not.toBe('unhealthy')
    },
    2000,
  )

  it('ends the stream at once while the boundary waits for the head of the active source', async () => {
    const s0 = source(
      's0',
      async function* () {
        yield batch(90)
        yield batch(91)
      },
      hang,
    )
    const s1 = source(
      's1',
      async function* () {},
      async () => cursor(110),
    )
    const fb = fallback([s0, s1], { maxStalenessMs: null, headTtlMs: 0 })
    const stream = fb.getStream({ ...QUERY, fromBlock: 90 })[Symbol.asyncIterator]()

    await stream.next()
    const pending = stream.next()
    await wait(10)

    expect(await stream.return!()).toEqual({ done: true, value: undefined })
    expect(await pending).toEqual({ done: true, value: undefined })
    expect(fb.metrics().switchCount).toBe(0)
  }, 2000)

  it('records the answer of a standby poll that comes after the stream ended', async () => {
    const s0 = source('s0', async function* () {
      yield batch(1)
      yield batch(2)
    })
    const s1 = source(
      's1',
      async function* () {},
      async () => {
        await wait(30)

        return cursor(100)
      },
    )
    const fb = fallback([s0, s1], { maxStalenessMs: null })
    const stream = fb.getStream({ ...QUERY, fromBlock: 1 })[Symbol.asyncIterator]()

    await stream.next()
    const pending = stream.next()
    await wait(10)
    await stream.return!()
    await pending

    expect(fb.metrics().sources[1].claimedHeight).toBeUndefined()
    await wait(40)
    expect(fb.metrics().sources[1].claimedHeight).toBe(100)
  }, 2000)

  it('asks no head of the active source once the stream ended during the standby polls', async () => {
    let activeHeads = 0
    const s0 = source(
      's0',
      async function* () {
        yield batch(90)
        yield batch(91)
      },
      async () => {
        activeHeads++

        return cursor(91)
      },
    )
    const s1 = source(
      's1',
      async function* () {},
      async () => cursor(110),
    )
    const s2 = source('s2', async function* () {}, hang)
    const fb = fallback([s0, s1, s2], { maxStalenessMs: null, headTtlMs: 0 })
    const stream = fb.getStream({ ...QUERY, fromBlock: 90 })[Symbol.asyncIterator]()

    await stream.next()
    const pending = stream.next()
    await wait(10)
    await stream.return!()
    await pending

    expect(activeHeads).toBe(0)
  }, 2000)

  it('does not fail over a stalled source once the stream ended during the standby polls', async () => {
    const s0 = source('s0', async function* () {
      yield batch(1)
      await hang()
    })
    const s1 = source(
      's1',
      async function* () {},
      async () => cursor(100),
    )
    const s2 = source('s2', async function* () {}, hang)
    const fb = fallback([s0, s1, s2], { maxStalenessMs: 30, freshnessTickMs: 5, headTtlMs: 0, maxLagBlocks: null })
    const stream = fb.getStream(QUERY)[Symbol.asyncIterator]()

    await stream.next()
    const pending = stream.next()
    await wait(60)
    await stream.return!()
    await pending

    expect(fb.metrics().sources[0].health).toBe('unknown')
  }, 2000)

  it.each([
    { next: [undefined], health: 'unhealthy' },
    { next: [true], health: 'unknown' },
    { next: [true, undefined], health: 'unknown' },
  ])(
    'counts a standby poll that fails after its stream ended for next streams with finalized $next',
    async ({ next, health }) => {
      const s0 = source('s0', async function* (query) {
        yield batch(query.fromBlock)
        yield batch(query.fromBlock + 1)
      })
      const s1 = source(
        's1',
        async function* () {},
        async () => {
          await wait(30)
          throw new Error('s1 head failed')
        },
      )
      const fb = fallback([s0, s1], { maxStalenessMs: null, livenessFailThreshold: 1 })
      const stream = fb.getStream({ ...QUERY, fromBlock: 1 })[Symbol.asyncIterator]()

      await stream.next()
      const pending = stream.next()
      await wait(10)
      await stream.return!()
      await pending
      for (const finalized of next) {
        await collect(fb, { ...QUERY, fromBlock: 10 }, { finalized })
      }
      await wait(40)

      expect(fb.metrics().sources[1].health).toBe(health)
    },
    2000,
  )

  it.each([{ maxStalenessMs: null }, { maxStalenessMs: 180_000 }])(
    'reads no source when return() comes right after next() (maxStalenessMs $maxStalenessMs)',
    async ({ maxStalenessMs }) => {
      const s0 = source('s0', async function* (query) {
        yield batch(query.fromBlock)
      })
      const fb = fallback([s0], { maxStalenessMs })
      const stream = fb.getStream(QUERY)[Symbol.asyncIterator]()

      const pending = stream.next()
      await stream.return!()

      expect(await pending).toEqual({ done: true, value: undefined })
      expect(s0.reads).toHaveLength(0)
    },
  )

  it.each(
    (['batch', 'error'] as const).flatMap((outcome) =>
      [null, 180_000].flatMap((maxStalenessMs) =>
        Array.from({ length: 16 }, (_, ticks) => ({ outcome, maxStalenessMs, ticks })),
      ),
    ),
  )(
    'changes no health when the read ends with a $outcome $ticks microtasks before return() (maxStalenessMs $maxStalenessMs)',
    async ({ outcome, maxStalenessMs, ticks }) => {
      const gate = Promise.withResolvers<void>()
      const read = Promise.withResolvers<void>()
      const s0 = source('s0', async function* (query) {
        read.resolve()
        await gate.promise
        if (outcome === 'error') {
          throw new Error('s0 failed')
        }

        yield batch(query.fromBlock)
      })
      const fb = fallback([s0], { maxStalenessMs, livenessRecoverThreshold: 1 })
      const stream = fb.getStream(QUERY)[Symbol.asyncIterator]()

      const pending = stream.next()
      await read.promise
      gate.resolve()
      for (let i = 0; i < ticks; i++) {
        await Promise.resolve()
      }
      const health = fb.metrics().sources[0].health
      await stream.return!()
      await pending

      expect(fb.metrics().sources[0].health).toBe(health)
    },
  )

  withTimers('keeps the time-box of a head lookup alive after a stream ends', async ({ timersSet }) => {
    const s0 = source(
      's0',
      async function* () {
        yield batch(1)
      },
      async () => cursor(42),
    )
    const s1 = source('s1', async function* () {}, hang)
    const fb = fallback([s0, s1], { maxStalenessMs: null, headPollTimeoutMs: 7_000 })
    const stream = fb.getStream(QUERY)[Symbol.asyncIterator]()

    await stream.next()
    void fb.getHead().catch(() => {})
    await wait(10)
    await stream.return!()
    const lookupTimeBoxes = timersSet.get(7_000) ?? []

    expect(lookupTimeBoxes.map((timer) => timer.hasRef())).toEqual([true])
  })

  withTimers(
    'lets no head time-box keep the process alive once the stream ended',
    async ({ timersSet }) => {
      const s0 = source(
        's0',
        async function* () {
          yield batch(90)
          yield batch(91)
        },
        hang,
      )
      const s1 = source(
        's1',
        async function* () {},
        async () => cursor(110),
      )
      const fb = fallback([s0, s1], { maxStalenessMs: null, headTtlMs: 0 })
      const stream = fb.getStream({ ...QUERY, fromBlock: 90 })[Symbol.asyncIterator]()

      await stream.next()
      const pending = stream.next()
      await wait(10)
      await stream.return!()
      await pending

      const headTimeBoxes = timersSet.get(60_000) ?? []

      expect(headTimeBoxes.map((timer) => timer.hasRef())).toEqual([false])
    },
    2000,
  )

  it('rejects with the error given to throw(), and ends the stream', async () => {
    const s0 = source('s0', async function* (query) {
      yield batch(query.fromBlock)
      if (s0.reads.length === 1) {
        await hang()
      }
    })
    const fb = fallback([s0])
    const stream = fb.getStream({ ...QUERY, fromBlock: 1 })[Symbol.asyncIterator]()
    const error = new Error('consumer failed')

    await stream.next()
    void stream.next()
    await wait(10)

    await expect(stream.throw!(error)).rejects.toBe(error)
    expect(await collect(fb, { ...QUERY, fromBlock: 2 })).toEqual([2])
  }, 2000)
})
