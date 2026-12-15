import { describe, expect, it, vi } from 'vitest'

import { ForkException, PortalClient, StreamData } from '~/portal-client/index.js'
import { withPortal } from '~/testing/portal-fixture.js'
import { StubPortalClient } from '~/testing/stub-portal.js'

import { BlockCursor } from '../types.js'
import { makeCapabilityProbe } from './capability.js'

function cursor(n: number): BlockCursor {
  return { number: n, hash: `0x${n}` }
}

function batch(n: number): StreamData<{ header: { number: number; hash: string } }> {
  return {
    blocks: [{ header: { number: n, hash: `0x${n}` } }],
    head: {},
    meta: { bytes: 0, requestedFromBlock: n, lastBlockReceivedAt: new Date(), requests: {} },
  }
}

const QUERY = { type: 'evm', fields: { block: { number: true } }, fromBlock: 0, parentBlockHash: '0xdead' }

describe('makeCapabilityProbe', () => {
  it('reads a one-block slice AT the cursor and reports capable when it serves', async () => {
    const c = new StubPortalClient(async function* () {
      yield batch(99)
    })
    expect(await makeCapabilityProbe(c, QUERY)(cursor(99))).toEqual({ ok: true })

    // The slice is bounded to one block at the frontier — the last DELIVERED block, never the one
    // past it: that block may not exist yet at the tip, and a parked slice re-fetches an RPC
    // source's head every ~100ms until it does. It keeps the full query (fields + request) and
    // drops the resume anchor — a probe must never fault a 409 out of a reorg.
    expect(c.reads).toHaveLength(1)
    expect(c.reads[0]).toMatchObject({ fromBlock: 99, toBlock: 99, fields: QUERY.fields })
    expect(c.reads[0].parentBlockHash).toBeUndefined()
  })

  it('anchors at the query start when no cursor is given', async () => {
    const c = new StubPortalClient(async function* () {
      yield batch(0)
    })
    expect(await makeCapabilityProbe(c, QUERY)()).toEqual({ ok: true })
    expect(c.reads[0]).toMatchObject({ fromBlock: 0, toBlock: 0 })
  })

  it('reports capable when the slice is empty (served the query, nothing matched)', async () => {
    const c = new StubPortalClient(async function* () {})
    expect(await makeCapabilityProbe(c, QUERY)(cursor(99))).toEqual({ ok: true })
  })

  it('reports not-capable, with the classified cause, when the source cannot serve the slice', async () => {
    const c = new StubPortalClient(async function* () {
      throw new Error('the method trace_block does not exist')
    })
    const r = await makeCapabilityProbe(c, QUERY)(cursor(99))
    expect(r.ok).toBe(false)
    expect(r.cause?.check).toBe('capability')
    expect(r.cause?.detail).toContain('trace_block')
  })

  it('classifies a Portal HTTP 400 as an http failure carrying its status code', async () => {
    const c = new StubPortalClient(async function* () {
      throw Object.assign(new Error('Got 400 from https://portal.example/q'), {
        name: 'HttpError',
        response: { status: 400, url: 'https://portal.example/q', body: 'not a hypothetical' },
      })
    })
    const r = await makeCapabilityProbe(c, QUERY)(cursor(99))
    expect(r.ok).toBe(false)
    expect(r.cause?.reason).toBe('http')
    expect(r.cause?.code).toBe(400)
  })

  it('treats a ForkException as capable (served + reorg, not an inability to serve)', async () => {
    const c = new StubPortalClient(async function* () {
      throw new ForkException([cursor(99)], { fromBlock: 100, parentBlockHash: '0x99' })
    })
    expect(await makeCapabilityProbe(c, QUERY)(cursor(99))).toEqual({ ok: true })
  })

  it('reads the slice again after 1 s and 5 s while it fails transiently', async () => {
    let reads = 0
    const c = new StubPortalClient(async function* () {
      reads++
      if (reads < 3) {
        throw httpError(429)
      }

      yield batch(99)
    })

    const result = await withFakeTimers(async () => {
      const probe = makeCapabilityProbe(c, QUERY)(cursor(99))
      await vi.advanceTimersByTimeAsync(999)
      expect(reads).toBe(1)
      await vi.advanceTimersByTimeAsync(1)
      expect(reads).toBe(2)
      await vi.advanceTimersByTimeAsync(5000)

      return probe
    })

    expect(result).toEqual({ ok: true })
    expect(reads).toBe(3)
  })

  it('reports a transient failure when the retries fail too', async () => {
    const c = new StubPortalClient(async function* () {
      throw httpError(503)
    })

    const result = await withFakeTimers(async () => {
      const probe = makeCapabilityProbe(c, QUERY)(cursor(99))
      await vi.advanceTimersByTimeAsync(6000)

      return probe
    })

    expect(result).toMatchObject({
      ok: false,
      cause: { check: 'liveness', reason: 'http', code: 503 },
    })
    expect(result.cause?.detail).toMatch(/^liveness check failed/)
    expect(c.reads).toHaveLength(3)
  })

  it('reads the slice again after a JSON-RPC rate limit', async () => {
    let reads = 0
    const c = new StubPortalClient(async function* () {
      reads++
      if (reads === 1) {
        throw Object.assign(new Error('Too many requests'), { name: 'RpcError', code: -32005 })
      }

      yield batch(99)
    })

    const result = await withFakeTimers(async () => {
      const probe = makeCapabilityProbe(c, QUERY)(cursor(99))
      await vi.advanceTimersByTimeAsync(1000)

      return probe
    })

    expect(result).toEqual({ ok: true })
    expect(reads).toBe(2)
  })

  it('reads the slice again when the stream fails before it is read', async () => {
    let calls = 0
    const c = new StubPortalClient(async function* () {
      yield batch(99)
    })
    const getStream = c.getStream.bind(c)
    vi.spyOn(c, 'getStream').mockImplementation((query) => {
      calls++
      if (calls === 1) {
        throw httpError(503)
      }

      return getStream(query)
    })

    const result = await withFakeTimers(async () => {
      const probe = makeCapabilityProbe(c, QUERY)(cursor(99))
      await vi.advanceTimersByTimeAsync(1000)

      return probe
    })

    expect(result).toEqual({ ok: true })
    expect(calls).toBe(2)
  })

  it('starts no retry that would end after the probe timeout', async () => {
    const c = new StubPortalClient(async function* () {
      throw httpError(429)
    })

    const result = await withFakeTimers(async () => {
      const probe = makeCapabilityProbe(c, QUERY, { timeoutMs: 3000 })(cursor(99))
      await vi.advanceTimersByTimeAsync(10_000)

      return probe
    })

    expect(result).toMatchObject({ ok: false, cause: { check: 'liveness' } })
    expect(c.reads).toHaveLength(2)
  })

  it('starts no retry when the pause timer fires after the probe timeout', async () => {
    const c = new StubPortalClient(async function* () {
      throw httpError(429)
    })

    const result = await withFakeTimers(async () => {
      const probe = makeCapabilityProbe(c, QUERY, { timeoutMs: 1050 })(cursor(99))
      await vi.advanceTimersByTimeAsync(0)
      // The clock moves on while the 1 s pause timer has not fired yet.
      vi.setSystemTime(Date.now() + 100)
      await vi.advanceTimersByTimeAsync(1000)

      return probe
    })

    expect(result).toMatchObject({ ok: false, cause: { check: 'liveness' } })
    expect(c.reads).toHaveLength(1)
  })

  it('gives a retry only the time left of the probe timeout', async () => {
    let reads = 0
    const c = new StubPortalClient(async function* () {
      reads++
      if (reads === 1) {
        throw httpError(429)
      }

      await new Promise<void>(() => {})
    })

    const settled = await withFakeTimers(async () => {
      let done = false
      void makeCapabilityProbe(c, QUERY, { timeoutMs: 3000 })(cursor(99)).then(() => {
        done = true
      })
      await vi.advanceTimersByTimeAsync(2999)
      const early = done
      await vi.advanceTimersByTimeAsync(1)

      return { early, done }
    })

    expect(settled).toEqual({ early: false, done: true })
    expect(reads).toBe(2)
  })

  it('stops the retries when its signal ends', async () => {
    const c = new StubPortalClient(async function* () {
      throw httpError(503)
    })
    const ended = new AbortController()

    const result = await withFakeTimers(async () => {
      const probe = makeCapabilityProbe(c, QUERY)(cursor(99), ended.signal)
      await vi.advanceTimersByTimeAsync(500)
      ended.abort()
      await vi.advanceTimersByTimeAsync(6000)

      return probe
    })

    expect(result).toMatchObject({ ok: false, cause: { check: 'liveness' } })
    expect(c.reads).toHaveLength(1)
  })

  it('reads no slice when its signal has already aborted', async () => {
    const c = new StubPortalClient(async function* () {
      yield batch(99)
    })
    const ended = new AbortController()
    ended.abort()
    // The signal replaces the request's own: the caller combines the two.
    const streamOptions = { request: { abort: new AbortController().signal } }

    await makeCapabilityProbe(c, QUERY, { streamOptions })(cursor(99), ended.signal)

    expect(c.reads).toHaveLength(0)
  })

  withPortal('ends the request in flight when its signal ends', async ({ portal }) => {
    const ended = new AbortController()
    let received = () => {}
    const reached = new Promise<void>((resolve) => {
      received = resolve
    })
    const node = await portal({
      latest: 100,
      delay: async () => {
        received()
        await new Promise((resolve) => ended.signal.addEventListener('abort', resolve))
      },
    })
    node.fail({ status: 503, times: 10 })
    const client = new PortalClient({ url: node.url, http: { retryAttempts: 5 } })

    const probe = makeCapabilityProbe(client, QUERY)(cursor(99), ended.signal)
    await reached
    ended.abort()
    await new Promise((resolve) => setTimeout(resolve, 700))

    expect(node.requests).toHaveLength(1)
    await probe
  })

  it('reads a slice refused for good only once', async () => {
    const c = new StubPortalClient(async function* () {
      throw httpError(400)
    })

    const result = await makeCapabilityProbe(c, QUERY)(cursor(99))

    expect(result).toMatchObject({ ok: false, cause: { check: 'capability' } })
    expect(c.reads).toHaveLength(1)
  })

  it('reports not-capable when the slice exceeds the probe timeout', async () => {
    const c = new StubPortalClient(async function* () {
      await new Promise<void>(() => {}) // hang — never yields
    })
    const r = await makeCapabilityProbe(c, QUERY, { timeoutMs: 20 })(cursor(99))
    expect(r.ok).toBe(false)
    expect(r.cause?.check).toBe('capability')
    expect(r.cause?.reason).toBe('timeout')
    expect(r.cause?.detail).toContain('timed out')
    expect(c.reads).toHaveLength(1)
  })
})

function httpError(status: number): Error {
  return Object.assign(new Error(`Got ${status} from https://portal.example/q`), {
    name: 'HttpError',
    response: { status, url: 'https://portal.example/q', body: '' },
  })
}

async function withFakeTimers<T>(run: () => Promise<T>): Promise<T> {
  vi.useFakeTimers()
  try {
    return await run()
  } finally {
    vi.useRealTimers()
  }
}
