import Module from 'node:module'

import { EvmRpcDataSource, Rpc } from '@subsquid/evm-rpc'
import { RpcClient } from '@subsquid/rpc-client'
import { MockInstance, describe, expect, it, test, vi } from 'vitest'

import { makeCapabilityProbe } from '~/core/fallback/capability.js'
import { FallbackClient } from '~/core/index.js'
import { BlockStreamClient, PortalClient } from '~/portal-client/index.js'
import { withPortal } from '~/testing/portal-fixture.js'
import { StubPortalClient } from '~/testing/stub-portal.js'

import * as evmBarrel from './browser.js'
import {
  createEvmFallbackClient,
  listedRpcConnection,
  resolveEvmSource,
  translateMissingRpcPeer,
} from './evm-fallback.js'

const withoutPeer = test.extend<{ missingPeer: (peer: string) => void }>({
  missingPeer: async ({}, use) => {
    const missing = new Set<string>()
    // `require.resolve` goes through it, also when another test file loaded the module under test.
    const modules = Module as unknown as { _resolveFilename: (request: string, ...rest: unknown[]) => string }
    const resolve = modules._resolveFilename
    const spy = vi.spyOn(modules, '_resolveFilename').mockImplementation(function (this: unknown, request, ...rest) {
      if (missing.has(request)) {
        throw Object.assign(new Error(`Cannot find module '${request}'`), { code: 'MODULE_NOT_FOUND' })
      }

      return resolve.call(this, request, ...rest)
    })

    await use((peer) => missing.add(peer))
    spy.mockRestore()
  },
})

describe('public ./evm exports', () => {
  it('surfaces the fallback + facade through the evm barrel (reachable by consumers)', () => {
    // Guards the whole feature being unreachable — the barrel must re-export it, and doing so must
    // not eagerly pull the optional evm-rpc peers (the import chain references them as types only).
    expect(typeof evmBarrel.createEvmFallbackClient).toBe('function')
    expect(typeof evmBarrel.evmStream).toBe('function')
    expect(typeof evmBarrel.evmPortalStream).toBe('function')
  })
})

/**
 * The lazy RPC loader must translate a *missing optional peer* into an actionable message, while
 * letting every other load failure surface unchanged — mirrors the Squid evm-rpc-stream
 * load-rpc-stream tests. A blanket `catch` that always blamed the peers would misdiagnose a broken
 * transitive dependency or an init error inside the RPC stack.
 */

function moduleNotFound(message: string, code = 'ERR_MODULE_NOT_FOUND'): NodeJS.ErrnoException {
  const e = new Error(message) as NodeJS.ErrnoException
  e.code = code
  return e
}

describe('translateMissingRpcPeer', () => {
  it('maps a missing @subsquid/evm-rpc (ESM loader) to an actionable, named error', () => {
    const out = translateMissingRpcPeer(
      moduleNotFound("Cannot find package '@subsquid/evm-rpc' imported from /app/evm-rpc-source.js"),
      'rpc-1',
    )
    expect(out).toBeInstanceOf(Error)
    expect((out as Error).message).toContain('rpc-1')
    expect((out as Error).message).toContain('@subsquid/evm-rpc')
    expect((out as Error).message).toContain('@subsquid/evm-normalization')
  })

  it('maps a missing @subsquid/evm-normalization (CJS loader code) too', () => {
    const out = translateMissingRpcPeer(
      moduleNotFound("Cannot find module '@subsquid/evm-normalization'", 'MODULE_NOT_FOUND'),
    )
    expect((out as Error).message).toContain('optional peer dependencies')
  })

  it("maps evm-rpc's transitive peers (http-client / rpc-client) and names the whole stack", () => {
    // A consumer who installed only evm-rpc + evm-normalization can still miss these; the message
    // must name them so the guidance is complete.
    const out = translateMissingRpcPeer(
      moduleNotFound("Cannot find package '@subsquid/http-client' imported from /app/rpc.js"),
    )
    const msg = (out as Error).message
    expect(msg).toContain('@subsquid/http-client')
    expect(msg).toContain('@subsquid/rpc-client')
    expect(msg).toContain('@subsquid/evm-rpc')
    expect(msg).toContain('@subsquid/evm-normalization')
  })

  it('passes through a module-not-found for an UNRELATED module unchanged', () => {
    const original = moduleNotFound("Cannot find package 'some-other-dep' imported from /app/x.js")
    expect(translateMissingRpcPeer(original)).toBe(original) // not masked as a missing peer
  })

  it('passes through a non-module-not-found fault (e.g. an init/syntax error) unchanged', () => {
    const original = new SyntaxError('Unexpected token in the RPC stack')
    expect(translateMissingRpcPeer(original)).toBe(original)
  })
})

describe('createEvmFallbackClient — source specs', () => {
  it('builds portal sources from strings and option objects, naming them by position or by `name`', () => {
    const fb = createEvmFallbackClient([
      'http://localhost:1/datasets/eth',
      { url: 'http://localhost:2/datasets/eth', name: 'private' },
    ])

    expect(fb).toBeInstanceOf(FallbackClient)
    expect(fb.metrics().sources.map((s) => s.name)).toEqual(['portal-0', 'private'])
    expect(fb.getUrl()).toBe('http://localhost:1/datasets/eth')
  })

  it("builds an RPC source from a plain {type: 'rpc'} spec without touching the peer at build time", () => {
    // Construction must not import @subsquid/evm-rpc: the lazy client resolves its URL and
    // metadata surface up front, and only loads the stack when the endpoint is actually needed.
    const fb = createEvmFallbackClient([
      'http://localhost:1/datasets/eth',
      { type: 'rpc', url: 'https://rpc.example/eth/verysecretapikeyvalue1234567890', rateLimit: 10 },
    ])

    const names = fb.metrics().sources.map((s) => s.name)
    expect(names).toEqual(['portal-0', 'rpc-1'])
  })

  withoutPeer('throws the missing-peer error when the list is built, not on first use', ({ missingPeer }) => {
    missingPeer('@subsquid/rpc-client')

    expect(() =>
      createEvmFallbackClient([
        'http://localhost:1/datasets/eth',
        { type: 'rpc', name: 'standby', url: 'http://localhost:2' },
      ]),
    ).toThrow(/RPC fallback source "standby" requires the optional peer dependencies/)
  })

  it('redacts credentials in the lazy RPC source URL', async () => {
    const fb = createEvmFallbackClient([
      { type: 'rpc', name: 'rpc', url: 'https://rpc.example/eth/verysecretapikeyvalue1234567890' },
    ])

    expect(fb.getUrl()).not.toContain('verysecretapikeyvalue1234567890')
    expect(fb.getUrl()).toContain('rpc.example')
  })

  it('loads the RPC stack lazily on first use — getMetadata answers without any network', async () => {
    const fb = createEvmFallbackClient([{ type: 'rpc', name: 'standby', url: 'http://localhost:1' }])

    expect(await fb.getMetadata()).toMatchObject({ dataset: 'standby', real_time: true })
  })

  it('accepts a custom BlockStreamClient and validates its shape', () => {
    const custom = {
      finalized: false,
      getUrl: () => 'custom://x',
      getMetadata: async () => ({ dataset: 'x', aliases: [], real_time: true, start_block: 0 }),
      getHead: async () => undefined,
      resolveTimestamp: async () => 0,
      getStream: () => ({ [Symbol.asyncIterator]: async function* () {} }),
    } as unknown as BlockStreamClient

    const fb = createEvmFallbackClient([{ type: 'custom', name: 'mine', client: custom }])
    expect(fb.metrics().sources[0].name).toBe('mine')

    expect(() => createEvmFallbackClient([{ type: 'custom', client: {} as BlockStreamClient }])).toThrowError(
      /BlockStreamClient/,
    )
  })

  withPortal(
    'rides out a transient transport failure instead of burning a switch',
    async ({ portal }) => {
      // A lone portal retries a retryable status indefinitely (there is nothing else to read); the
      // transport default is zero retries, which would hand over on every blip. Inside a list the
      // budget is short but non-zero.
      const flaky = await portal([
        { statusCode: 503 },
        { statusCode: 503 },
        { statusCode: 503 },
        { statusCode: 503 },
        { statusCode: 200, data: [{ header: { number: 1, hash: '0x1', timestamp: 1000 } }] },
      ])
      const standby = await portal([
        { statusCode: 200, data: [{ header: { number: 1, hash: '0xbad', timestamp: 1000 } }] },
      ])

      const fb = createEvmFallbackClient([flaky.url, standby.url], { detection: { capabilityProbe: false } })
      const seen: string[] = []
      for await (const batch of fb.getStream({ type: 'evm', fromBlock: 0 } as any)) {
        seen.push(...batch.blocks.map((b: any) => b.header.hash))
        break
      }

      expect(seen).toEqual(['0x1']) // served by the flaky primary, after its retries
      expect(fb.metrics().switchCount).toBe(0)
    },
    20_000,
  )

  withPortal(
    'lets the retry budget be tuned for the whole list',
    async ({ portal }) => {
      // The budget is a parameter of the fallback, so a caller using bare URL specs can raise or
      // lower it without rewriting every source into an options object.
      const flaky = await portal([
        { statusCode: 503 },
        { statusCode: 503 },
        { statusCode: 503 },
        { statusCode: 200, data: [{ header: { number: 1, hash: '0x1', timestamp: 1000 } }] },
      ])
      const standby = await portal([
        { statusCode: 200, data: [{ header: { number: 1, hash: '0xstandby', timestamp: 1000 } }] },
      ])

      const fb = createEvmFallbackClient([flaky.url, standby.url], {
        sourceRetries: 0, // opt out entirely: hand over on the first failure
        detection: { capabilityProbe: false },
      })
      const seen: string[] = []
      for await (const batch of fb.getStream({ type: 'evm', fromBlock: 0 } as any)) {
        seen.push(...batch.blocks.map((b: any) => b.header.hash))
        break
      }

      expect(seen).toEqual(['0xstandby'])
      expect(fb.metrics().switchCount).toBe(1)
    },
    20_000,
  )

  withPortal(
    "lets a caller's own transport settings win",
    async ({ portal }) => {
      // Opting out of the budget must actually opt out: the first failure hands over.
      const flaky = await portal([{ statusCode: 503 }, { statusCode: 503 }, { statusCode: 503 }])
      const standby = await portal([
        { statusCode: 200, data: [{ header: { number: 1, hash: '0xstandby', timestamp: 1000 } }] },
      ])

      const fb = createEvmFallbackClient([{ url: flaky.url, http: { retryAttempts: 0 } }, standby.url], {
        detection: { capabilityProbe: false },
      })
      const seen: string[] = []
      for await (const batch of fb.getStream({ type: 'evm', fromBlock: 0 } as any)) {
        seen.push(...batch.blocks.map((b: any) => b.header.hash))
        break
      }

      expect(seen).toEqual(['0xstandby'])
      expect(fb.metrics().switchCount).toBe(1)
    },
    20_000,
  )

  it('applies a uniform `finalized` to every source', () => {
    const fb = createEvmFallbackClient(
      ['http://localhost:1/datasets/eth', { type: 'rpc', url: 'http://localhost:2' }],
      { finalized: true },
    )

    expect(fb.finalized).toBe(true)
  })

  it('allows a finalized-only primary with a hot standby, and reports the set as hot', () => {
    // The "cheap bulk, then follow the tip" topology: backfill from a finalized portal, hand off to
    // an RPC at the finality frontier. The pipe must report hot so the target keeps fork handling.
    const fb = createEvmFallbackClient([
      { url: 'http://localhost:1/datasets/eth', name: 'bulk', finalized: true },
      { type: 'rpc', url: 'http://localhost:2', name: 'tip' }, // defaults to finalized: false
    ])

    expect(fb.finalized).toBe(false)
    expect(fb.metrics().sources.map((s) => s.name)).toEqual(['bulk', 'tip'])
  })
})

describe('resolveEvmSource — a lone source', () => {
  it("builds the lazy RPC client for an {type: 'rpc'} spec, not a portal client", async () => {
    const client = resolveEvmSource({ type: 'rpc', url: 'https://rpc.example/eth/verysecretapikeyvalue1234567890' })

    expect(client).not.toBeInstanceOf(PortalClient)
    expect(await (client as BlockStreamClient).getMetadata()).toMatchObject({ dataset: 'rpc-0', real_time: true })
  })

  it("returns the client of a {type: 'custom'} spec", () => {
    const client = new StubPortalClient(async function* () {})

    expect(resolveEvmSource({ type: 'custom', client })).toBe(client)
  })

  it('keeps a portal spec as plain portal options, so the portal keeps its own retry policy', () => {
    expect(resolveEvmSource('http://localhost:1/datasets/eth')).toBe('http://localhost:1/datasets/eth')
    expect(resolveEvmSource({ type: 'portal', name: 'main', url: 'http://localhost:1' })).toEqual({
      url: 'http://localhost:1',
    })
  })
})

/** Spies on the two evm-rpc head calls: `eth_blockNumber` (`getHeight`) and the block lookup (`getHead`). */
const withRpcHeads = withPortal.extend<{ rpcHeads: { height: MockInstance; lookup: MockInstance } }>({
  rpcHeads: async ({}, use) => {
    const height = vi.spyOn(Rpc.prototype, 'getHeight').mockResolvedValue(100)
    const lookup = vi.spyOn(EvmRpcDataSource.prototype, 'getHead').mockResolvedValue({ number: 100, hash: '0x64' })

    await use({ height, lookup })

    height.mockRestore()
    lookup.mockRestore()
  },
})

describe('lazy RPC source — head-poll wire cost', () => {
  withRpcHeads(
    'polls a standby RPC source with eth_blockNumber, never a block lookup',
    async ({ portal, rpcHeads }) => {
      // Regression: the lazy wrapper enumerates the client contract method by method, so a newly
      // added optional method (`getHeight`) that is not forwarded is silently invisible — the
      // fallback then quietly downgrades every poll to the full block lookup. Only an end-to-end
      // path through `createEvmFallbackClient` catches that.
      const primary = await portal([
        { statusCode: 200, data: [{ header: { number: 1, hash: '0x1', timestamp: 1000 } }] },
        { statusCode: 200, data: [{ header: { number: 2, hash: '0x2', timestamp: 2000 } }] },
      ])

      const fb = createEvmFallbackClient([primary.url, { type: 'rpc', url: 'http://rpc.invalid', name: 'standby' }], {
        // Lag detection stays on (the default) so the boundary polls the standby; probes off so the
        // standby is never asked to stream; headTtlMs 0 so every boundary re-polls.
        detection: { capabilityProbe: false, headTtlMs: 0, headPollTimeoutMs: 5000 },
      })

      const numbers: number[] = []
      for await (const b of fb.getStream({ type: 'evm', fromBlock: 1, toBlock: 2 } as never)) {
        numbers.push(...(b.blocks as { header: { number: number } }[]).map((x) => x.header.number))
      }

      expect(numbers).toEqual([1, 2])
      expect(rpcHeads.height).toHaveBeenCalled()
      expect(rpcHeads.lookup).not.toHaveBeenCalled()
    },
  )
})

/** `getHead()` gives up after one lookup of every source, so a test can count its requests. */
const ONE_HEAD_LOOKUP = { strategy: { allDownTimeoutMs: 0 } }

describe('RPC source transport — in a list and alone', () => {
  withPortal('retries a rate-limited request after a pause of 1 s', async ({ portal }) => {
    const node = await portal({ latest: 10 })
    node.fail({ status: 429 })
    const fb = createEvmFallbackClient([{ type: 'rpc', url: node.rpcUrl }])

    const started = Date.now()
    const head = await fb.getHead()

    expect(head?.number).toBe(10)
    expect(node.rpcCalls.map((c) => c.fault)).toEqual(['status 429', undefined])
    expect(Date.now() - started).toBeGreaterThanOrEqual(900)
  })

  withPortal('does not retry a request that timed out', async ({ portal }) => {
    const node = await portal({ latest: 10 })
    node.fail({ stallAfter: 0 })
    const fb = createEvmFallbackClient([{ type: 'rpc', url: node.rpcUrl, requestTimeout: 200 }], ONE_HEAD_LOOKUP)

    await expect(fb.getHead()).rejects.toThrow()
    expect(node.rpcCalls).toHaveLength(1)
  })

  it('gives a request a timeout of 30 s unless the source sets one', () => {
    const url = 'http://rpc.invalid'

    expect(listedRpcConnection({ url }, {})).toEqual({
      url,
      requestTimeout: 30_000,
      retryAttempts: 2,
      retryTimeouts: false,
      retrySchedule: [1000, 3000],
    })
    expect(listedRpcConnection({ url, requestTimeout: undefined }, {}).requestTimeout).toBe(30_000)
    expect(listedRpcConnection({ url, requestTimeout: 5000 }, {}).requestTimeout).toBe(5000)
  })

  withPortal('keeps explicit transport settings of a source', async ({ portal }) => {
    const node = await portal({ latest: 10 })
    node.fail({ status: 429 })
    const fb = createEvmFallbackClient([{ type: 'rpc', url: node.rpcUrl, retryAttempts: 0 }], ONE_HEAD_LOOKUP)

    await expect(fb.getHead()).rejects.toThrow()
    expect(node.rpcCalls).toHaveLength(1)
  })

  withPortal('applies `sourceRetries` to an RPC source', async ({ portal }) => {
    const node = await portal({ latest: 10 })
    node.fail({ status: 429 })
    const fb = createEvmFallbackClient([{ type: 'rpc', url: node.rpcUrl }], { ...ONE_HEAD_LOOKUP, sourceRetries: 0 })

    await expect(fb.getHead()).rejects.toThrow()
    expect(node.rpcCalls).toHaveLength(1)
  })

  withPortal('gives a lone RPC source no retries', async ({ portal }) => {
    const node = await portal({ latest: 10 })
    node.fail({ status: 429 })
    const client = resolveEvmSource({ type: 'rpc', url: node.rpcUrl }) as BlockStreamClient

    await expect(client.getHead()).rejects.toThrow()
    expect(node.rpcCalls).toHaveLength(1)
  })
})

/** Counts the JSON-RPC requests the client sends, when it sends them, not when the server parses them. */
const withRpcDispatch = withPortal.extend<{ rpcDispatch: { count: () => number } }>({
  rpcDispatch: async ({}, use) => {
    const call = vi.spyOn(RpcClient.prototype, 'call')
    const batchCall = vi.spyOn(RpcClient.prototype, 'batchCall')

    await use({ count: () => call.mock.calls.length + batchCall.mock.calls.length })

    call.mockRestore()
    batchCall.mockRestore()
  },
})

describe('lazy RPC source — capability probe', () => {
  withRpcDispatch('sends no request after a probe slice times out', async ({ portal, rpcDispatch }) => {
    // The finalized head stays below the slice, so the finalized stream polls for it.
    const node = await portal({ latest: 20, finalized: 5 })
    const client = resolveEvmSource({ type: 'rpc', url: node.rpcUrl, finalized: true }) as BlockStreamClient
    const query = { type: 'evm', fields: { block: { number: true } }, fromBlock: 0 } as const
    // The stream of the probe stays open.
    const stream = new AbortController()

    const result = await makeCapabilityProbe(client, query as never, { timeoutMs: 1000 })(
      { number: 10, hash: '0xa' },
      stream.signal,
    )
    const sentAtTimeout = rpcDispatch.count()
    await new Promise((resolve) => setTimeout(resolve, 2000))

    expect(result.cause?.reason).toBe('timeout')
    expect(sentAtTimeout).toBeGreaterThan(0)
    expect(rpcDispatch.count()).toBe(sentAtTimeout)
  })
})
