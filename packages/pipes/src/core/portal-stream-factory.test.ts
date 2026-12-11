import { describe, expect, expectTypeOf, it, vi } from 'vitest'

import { bitcoinQuery } from '~/bitcoin/bitcoin-query-builder.js'
import { BlockValidationError } from '~/core/errors.js'
import type { PortalStream } from '~/core/portal-source.js'
import type { EvmStreamData } from '~/evm/evm-portal-source.js'
import { evmQuery } from '~/evm/evm-query-builder.js'
import { HyperliquidFillsQueryBuilder, hyperliquidFillsQuery } from '~/hyperliquid/hyperliquid-fills-query-builder.js'
import { readAll } from '~/testing/index.js'
import { withPortal } from '~/testing/portal-fixture.js'
import { StubPortalClient, stubBatch } from '~/testing/stub-portal.js'

import { StreamData, portalStreamOf } from './portal-stream-factory.js'

const fillsStream = portalStreamOf<HyperliquidFillsQueryBuilder<any>>({
  query: () => hyperliquidFillsQuery().addFields({ block: { hash: true, number: true } }),
})

type DataOf<S> = S extends PortalStream<any, infer T> ? T : never

// biome-ignore lint/complexity/noBannedTypes: a header with no selected fields is the empty object type
type NoHeaderFields = {}

const header = { number: 1, hash: '0x01', parentHash: '0x00' }

describe('portalStreamOf', () => {
  it('yields the blocks of a single builder', () => {
    const outputs = hyperliquidFillsQuery().addFields({ fill: { px: true } })

    expectTypeOf<DataOf<ReturnType<typeof fillsStream<typeof outputs>>>>().toEqualTypeOf<
      { header: NoHeaderFields; fills: { px: number }[] }[]
    >()
  })

  it('yields one entry per key of a record', () => {
    const outputs = {
      a: hyperliquidFillsQuery().addFields({ fill: { px: true } }),
      b: hyperliquidFillsQuery()
        .addFields({ fill: { sz: true } })
        .build(),
    }

    expectTypeOf<DataOf<ReturnType<typeof fillsStream<typeof outputs>>>>().toEqualTypeOf<{
      a: { header: NoHeaderFields; fills: { px: number }[] }[]
      b: { header: NoHeaderFields; fills: { sz: number }[] }[]
    }>()
  })

  // The EVM stream keeps its own type for the `schema` option. With no rules, it must give the same data.
  it('gives the EVM stream data for each kind of output', () => {
    const builder = evmQuery().addFields({ log: { address: true } })
    const built = builder.build()
    const piped = built.pipe((blocks) => blocks.length)
    const record = { builder, built, piped }

    expectTypeOf<StreamData<typeof builder>>().toEqualTypeOf<EvmStreamData<typeof builder>>()
    expectTypeOf<StreamData<typeof built>>().toEqualTypeOf<EvmStreamData<typeof built>>()
    expectTypeOf<StreamData<typeof piped>>().toEqualTypeOf<EvmStreamData<typeof piped>>()
    expectTypeOf<StreamData<typeof record>>().toEqualTypeOf<EvmStreamData<typeof record>>()
  })

  it('reads from a client', async () => {
    const portal = new StubPortalClient(async function* () {
      yield stubBatch([1], { finalized: { number: 1, hash: '0x1' } })
    })

    const stream = fillsStream({
      id: 'test',
      logger: 'silent',
      portal,
      outputs: hyperliquidFillsQuery().addRange({ from: 1, to: 1 }),
    })

    const blocks = await readAll(stream)

    expect(blocks).toEqual([{ header: { number: 1, hash: '0x1' }, fills: [] }])
  })

  it('reads options that a class gives through getters', async () => {
    const portal = new StubPortalClient(async function* () {
      yield stubBatch([1], { finalized: { number: 1, hash: '0x1' } })
    })

    class Options {
      get id() {
        return 'test'
      }

      get portal() {
        return portal
      }

      get outputs() {
        return hyperliquidFillsQuery().addRange({ from: 1, to: 1 })
      }

      get progress() {
        return new ProgressOptions()
      }
    }

    const onComplete = vi.fn()
    class ProgressOptions {
      get onComplete() {
        return onComplete
      }
    }

    const blocks = await readAll(fillsStream(new Options()))

    expect(blocks).toEqual([{ header: { number: 1, hash: '0x1' }, fills: [] }])
    expect(onComplete).toHaveBeenCalledOnce()
  })

  it('rejects a builder for another dataset', () => {
    function neverCalled() {
      // @ts-expect-error a bitcoin builder is not an output of the fills stream
      fillsStream({ id: 't', portal: 'u', outputs: bitcoinQuery() })
    }

    expect(neverCalled).toBeTypeOf('function')
  })

  withPortal('adds the block hash and number to the query', async ({ portal: open }) => {
    const portal = await open({ blocks: [{ header, fills: [{ px: 1.5 }] }] })

    const stream = fillsStream({
      id: 'test',
      logger: 'silent',
      portal: portal.url,
      outputs: hyperliquidFillsQuery()
        .addFields({ fill: { px: true } })
        .addRange({ from: 1, to: 1 }),
    })

    await readAll(stream)

    const [sent] = portal.requests

    expect(sent.query['fields']).toEqual({ block: { hash: true, number: true }, fill: { px: true } })
  })

  withPortal('fails on a block that does not match the selected fields', async ({ portal: open }) => {
    const portal = await open({ blocks: [{ header, fills: [{ px: 'high' }] }] })

    const stream = fillsStream({
      id: 'test',
      logger: 'silent',
      portal: portal.url,
      outputs: hyperliquidFillsQuery()
        .addFields({ fill: { px: true } })
        .addRange({ from: 1, to: 1 }),
    })

    await expect(readAll(stream)).rejects.toThrow(BlockValidationError)
  })
})
