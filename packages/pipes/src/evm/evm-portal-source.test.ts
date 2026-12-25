import { describe, expect, expectTypeOf, it, vi } from 'vitest'

import { BlockValidationError } from '~/core/errors.js'
import { type ChainStreamOptions, QueryAwareTransformer } from '~/core/index.js'
import { PortalClient } from '~/portal-client/client.js'
import { mockBlock } from '~/testing/evm/index.js'
import { blockDecoder, readAll } from '~/testing/index.js'
import { withPortal } from '~/testing/portal-fixture.js'

import { commonAbis } from './abi/common.js'
import { evmEventDecoder } from './evm-decoder.js'
import { type EvmOutputs, type EvmSchemaRules, evmPortalStream } from './evm-portal-source.js'
import { EvmQueryBuilder, evmQuery } from './evm-query-builder.js'
import { evmSchemas } from './evm-schemas.js'

// A Mantle transaction from before block 29,460: the portal serves null receipt fields.
function legacyBlock() {
  const block = mockBlock({ number: 2, transactions: [{ logs: [] }] })
  const [tx] = block.transactions

  return { ...block, transactions: [{ ...tx, effectiveGasPrice: null, type: null }] }
}

// A Mantle transaction with only `effectiveGasPrice: null`, to show which preset rules an override keeps.
function nullPriceBlock() {
  const block = legacyBlock()
  const [tx] = block.transactions

  return { ...block, transactions: [{ ...tx, type: 2 }] }
}

// An OP Stack post-execution transaction: the portal serves no gas price and no signature.
function postExecBlock() {
  const block = mockBlock({ number: 2, transactions: [{ logs: [] }] })
  const [tx] = block.transactions

  return { ...block, transactions: [{ ...tx, nonce: 0, type: 0x7d }] }
}

const MANTLE_URL = 'https://portal.sqd.dev/datasets/mantle-mainnet'
const ETHEREUM_URL = 'https://portal.sqd.dev/datasets/ethereum-mainnet'
const OPTIMISM_URL = 'https://portal.sqd.dev/datasets/optimism-mainnet'

type TxOf<S> = S extends AsyncIterable<{ data: { transactions: (infer T)[] }[] }> ? T : never

function receiptQuery() {
  return evmQuery()
    .addFields({ transaction: { hash: true, effectiveGasPrice: true, type: true } })
    .addTransactionRequest({ range: { from: 0, to: 2 }, request: {} })
}

function signatureQuery() {
  return evmQuery()
    .addFields({ transaction: { hash: true, nonce: true, type: true, gasPrice: true, v: true, r: true, s: true } })
    .addTransactionRequest({ range: { from: 0, to: 2 }, request: {} })
}

describe('evmPortalStream', () => {
  withPortal('sends the apiKey of the portal options in the x-api-key header', async ({ portal: open }) => {
    const keyed = await open({ blocks: [mockBlock({ number: 2, transactions: [{ logs: [] }] })] })
    const keyless = await open({ blocks: [mockBlock({ number: 2, transactions: [{ logs: [] }] })] })
    const hashes = () =>
      evmQuery()
        .addFields({ transaction: { hash: true } })
        .addTransactionRequest({ range: { from: 0, to: 2 }, request: {} })

    await readAll(evmPortalStream({ id: 'test', portal: { url: keyed.url, apiKey: 'key-1' }, outputs: hashes() }))
    await readAll(evmPortalStream({ id: 'test', portal: { url: keyless.url }, outputs: hashes() }))
    const sentKeys = keyed.requests.map((r) => r.headers?.['x-api-key'])
    const sentWithoutKey = keyless.requests.map((r) => r.headers?.['x-api-key'])

    expect(sentKeys).toEqual(['key-1'])
    expect(sentWithoutKey).toEqual([undefined])
  })

  withPortal('should add default fields', async ({ portal: open }) => {
    const portal = await open([
      {
        statusCode: 200,
        data: [
          { header: { number: 1, hash: '0x123', timestamp: 1000 } },
          { header: { number: 2, hash: '0x456', timestamp: 2000 } },
        ],
      },
    ])

    const fields = {
      log: { address: true, data: true, topics: true },
      block: { number: true, hash: true, timestamp: true },
      transaction: { from: true, to: true, hash: true },
      stateDiff: { address: true, key: true },
      trace: { error: true },
    }

    const stream = evmPortalStream({
      id: 'test',
      portal: portal.url,
      outputs: evmQuery().addFields(fields).addRange({ from: 0, to: 2 }),
    })

    for await (const { data } of stream) {
      const [block] = data

      expect(block.logs).toBeInstanceOf(Array)
      expect(block.traces).toBeInstanceOf(Array)
      expect(block.transactions).toBeInstanceOf(Array)
      expect(block.stateDiffs).toBeInstanceOf(Array)
    }
  })

  // A query with no item requests gets only the range's last block, so the bad block ends the range.
  withPortal('names the block a field of which does not match the schema', async ({ portal: open }) => {
    const bad = mockBlock({ number: 2 })
    const portal = await open({ blocks: [{ ...bad, header: { ...bad.header, timestamp: 'noon' as any } }] })

    const stream = evmPortalStream({ id: 'test', portal: portal.url, outputs: blockDecoder({ from: 0, to: 2 }) })
    const reading = readAll(stream)

    await expect(reading).rejects.toThrow(BlockValidationError)
    await expect(reading).rejects.toThrow('Block 2 does not match the schema of the selected fields')
  })

  withPortal('names the schema rule that accepts a null field', async ({ portal: open }) => {
    const portal = await open({ blocks: [nullPriceBlock()] })

    const stream = evmPortalStream({ id: 'test', portal: portal.url, outputs: receiptQuery() })
    const reading = readAll(stream)

    await expect(reading).rejects.toThrow(BlockValidationError)
    await expect(reading).rejects.toThrow(
      'If the chain really has this value, relax the field in the stream options:\n' +
        '\n' +
        '  schema: { transaction: { effectiveGasPrice: { optional: true } } }',
    )
  })

  withPortal('names every failing field of the block and one rule for all of them', async ({ portal: open }) => {
    const portal = await open({ blocks: [legacyBlock()] })

    const stream = evmPortalStream({ id: 'test', portal: portal.url, outputs: receiptQuery() })

    await expect(readAll(stream)).rejects.toThrow(
      'Block 2 does not match the schema of the selected fields:\n' +
        '  - invalid value at /transactions/0/effectiveGasPrice: null is not a hex encoded natural number\n' +
        '  - invalid value at /transactions/0/type: null is not a safe natural number\n' +
        'The pipe stopped before the block reached any output or target.\n' +
        '\n' +
        'If the chain really has these values, relax the fields in the stream options:\n' +
        '\n' +
        '  schema: { transaction: { effectiveGasPrice: { optional: true }, type: { optional: true } } }\n' +
        '\n' +
        'Otherwise, report it with the block number and the fields.',
    )
  })

  withPortal('keeps E1008 when a validator throws on a field after the first failure', async ({ portal: open }) => {
    const block = mockBlock({ number: 2, transactions: [{ logs: [] }] })
    const [tx] = block.transactions
    const portal = await open({
      blocks: [{ ...block, transactions: [{ ...tx, gasUsed: null, effectiveGasPrice: '0x' }] }],
    })

    const outputs = evmQuery()
      .addFields({ transaction: { hash: true, gasUsed: true, effectiveGasPrice: true } })
      .addTransactionRequest({ range: { from: 0, to: 2 }, request: {} })
    const stream = evmPortalStream({ id: 'test', portal: portal.url, outputs })

    await expect(readAll(stream)).rejects.toThrow(
      'Block 2 does not match the schema of the selected fields: invalid value at /transactions/0/gasUsed: null is not a hex encoded natural number.\n' +
        'The pipe stopped before the block reached any output or target.\n' +
        '\n' +
        'If the chain really has this value, relax the field in the stream options:\n' +
        '\n' +
        '  schema: { transaction: { gasUsed: { optional: true } } }\n' +
        '\n' +
        'Otherwise, report it with the block number and the field.\n' +
        'The SDK did not check the fields after the last field in the list. This block can stop the pipe again.',
    )
  })

  withPortal('names only the rule to merge when the pipe already has rules', async ({ portal: open }) => {
    const portal = await open({ blocks: [legacyBlock()] })

    const stream = evmPortalStream({
      id: 'test',
      portal: portal.url,
      outputs: receiptQuery(),
      schema: { transaction: { effectiveGasPrice: { decimal: true } } },
    })

    await expect(readAll(stream)).rejects.toThrow(
      'If the chain really has these values, merge this rule into the `schema` option. Keep the flags that the fields already have:\n' +
        '\n' +
        '  transaction: { effectiveGasPrice: { optional: true }, type: { optional: true } }',
    )
  })

  withPortal('keeps a built query a pass-through after `pipe()` on it', async ({ portal: open }) => {
    const portal = await open({ blocks: [legacyBlock()] })
    const built = receiptQuery().build()
    const step = vi.fn((blocks: { transactions: { type: number }[] }[]) =>
      blocks.flatMap((block) => block.transactions.map((tx) => tx.type.toFixed())),
    )

    const piped = built.pipe(step)
    const stream = evmPortalStream({ id: 'test', portal: portal.url, schema: evmSchemas.mantle, outputs: built })
    const [tx] = (await readAll(stream)).flatMap((block) => block.transactions)

    expect(piped).not.toBe(built)
    expect(step).not.toHaveBeenCalled()
    expect(tx).toEqual({ hash: legacyBlock().transactions[0].hash })

    // @ts-expect-error the step reads `type`, which the rules make optional
    evmPortalStream({ id: 'test', portal: portal.url, schema: evmSchemas.mantle, outputs: piped })
  })

  withPortal('keeps the hooks of a built query on the transformer that `pipe()` returns', async ({ portal: open }) => {
    const block = mockBlock({ number: 2, transactions: [{ logs: [] }] })
    const portal = await open({ blocks: [block] })
    const built = evmQuery()
      .addFields({ transaction: { hash: true } })
      .addTransactionRequest({ range: { from: 0, to: 2 }, request: {} })
      .build()
    const start = vi.fn()
    built.options.start = start

    const piped = built.pipe((blocks) => blocks.flatMap((b) => b.transactions.map((tx) => tx.hash)))
    const hashes = await readAll(evmPortalStream({ id: 'test', portal: portal.url, outputs: piped }))

    expect(start).toHaveBeenCalledOnce()
    expect(hashes).toEqual([block.transactions[0].hash])
  })

  withPortal('reads null fields that the schema rules relax', async ({ portal: open }) => {
    const portal = await open({ blocks: [legacyBlock()] })

    const stream = evmPortalStream({
      id: 'test',
      portal: portal.url,
      outputs: receiptQuery(),
      schema: evmSchemas.mantle,
    })
    const blocks = await readAll(stream)
    const [tx] = blocks.flatMap((block) => block.transactions)

    expect(tx).toEqual({ hash: legacyBlock().transactions[0].hash })
  })

  withPortal('reads options that a class gives through getters', async ({ portal: open }) => {
    const portal = await open({ blocks: [legacyBlock()] })

    class Options {
      get id() {
        return 'test'
      }

      get portal() {
        return portal.url
      }

      get outputs() {
        return receiptQuery()
      }

      get schema() {
        return evmSchemas.mantle
      }
    }

    const blocks = await readAll(evmPortalStream(new Options()))
    const [tx] = blocks.flatMap((block) => block.transactions)

    expect(tx).toEqual({ hash: legacyBlock().transactions[0].hash })
  })

  it('makes the relaxed fields optional in the block type', () => {
    const relaxed = () =>
      evmPortalStream({ id: 'test', portal: 'http://x', outputs: receiptQuery(), schema: evmSchemas.mantle })
    const strict = () => evmPortalStream({ id: 'test', portal: 'http://x', outputs: receiptQuery() })

    type RelaxedTx = TxOf<ReturnType<typeof relaxed>>
    type StrictTx = TxOf<ReturnType<typeof strict>>

    expectTypeOf<RelaxedTx['effectiveGasPrice']>().toEqualTypeOf<bigint | undefined>()
    expectTypeOf<RelaxedTx['type']>().toEqualTypeOf<number | undefined>()
    expectTypeOf<StrictTx['effectiveGasPrice']>().toEqualTypeOf<bigint>()
    expectTypeOf<StrictTx['type']>().toEqualTypeOf<number>()
  })

  it('applies the schema rules to the type of a built query output', () => {
    const single = () =>
      evmPortalStream({ id: 'test', portal: 'http://x', outputs: receiptQuery().build(), schema: evmSchemas.mantle })
    const named = () =>
      evmPortalStream({
        id: 'test',
        portal: 'http://x',
        outputs: { receipts: receiptQuery().build() },
        schema: evmSchemas.mantle,
      })

    type SingleTx = TxOf<ReturnType<typeof single>>
    type NamedTx =
      ReturnType<typeof named> extends AsyncIterable<{ data: { receipts: { transactions: (infer T)[] }[] } }>
        ? T
        : never

    expectTypeOf<SingleTx['effectiveGasPrice']>().toEqualTypeOf<bigint | undefined>()
    expectTypeOf<NamedTx['effectiveGasPrice']>().toEqualTypeOf<bigint | undefined>()
  })

  it('makes a field optional when any preset of a union relaxes it', () => {
    const useMantle = Math.random() > 0.5
    const stream = () =>
      evmPortalStream({
        id: 'test',
        portal: 'http://x',
        outputs: receiptQuery(),
        schema: useMantle ? evmSchemas.mantle : evmSchemas.cronos,
      })

    expectTypeOf<TxOf<ReturnType<typeof stream>>['type']>().toEqualTypeOf<number | undefined>()
  })

  it('keeps a field required when its rule is only `decimal`', () => {
    const stream = () =>
      evmPortalStream({
        id: 'test',
        portal: 'http://x',
        outputs: evmQuery().addFields({ transaction: { gasUsed: true } }),
        schema: { transaction: { gasUsed: { decimal: true } } },
      })

    expectTypeOf<TxOf<ReturnType<typeof stream>>['gasUsed']>().toEqualTypeOf<bigint>()
  })

  it('refuses schema rules when the output type argument is explicit and the rules type is not', () => {
    const outputs = receiptQuery()

    evmPortalStream<typeof outputs>({
      id: 'test',
      portal: 'http://x',
      outputs,
      // @ts-expect-error the rules would not reach the block type
      schema: evmSchemas.mantle,
    })
  })

  withPortal('applies the preset of a Mantle dataset without a schema option', async ({ portal: open }) => {
    const portal = await open({ blocks: [legacyBlock()], dataset: 'mantle-mainnet' })

    const stream = evmPortalStream({ id: 'test', portal: portal.url, outputs: receiptQuery() })
    const [tx] = (await readAll(stream)).flatMap((block) => block.transactions)

    expect(tx).toEqual({ hash: legacyBlock().transactions[0].hash })
  })

  it('types the preset fields of a literal Mantle URL as optional', () => {
    const stream = () => evmPortalStream({ id: 'test', portal: MANTLE_URL, outputs: receiptQuery() })
    type Tx = TxOf<ReturnType<typeof stream>>

    expectTypeOf<Tx['type']>().toEqualTypeOf<number | undefined>()
    expectTypeOf<Tx['effectiveGasPrice']>().toEqualTypeOf<bigint | undefined>()
  })

  it('types the preset fields of portal options with a literal Mantle URL as optional', () => {
    const stream = () => evmPortalStream({ id: 'test', portal: { url: MANTLE_URL }, outputs: receiptQuery() })

    expectTypeOf<TxOf<ReturnType<typeof stream>>['type']>().toEqualTypeOf<number | undefined>()
  })

  it('keeps the strict type for a literal URL of a dataset without a preset', () => {
    const stream = () => evmPortalStream({ id: 'test', portal: ETHEREUM_URL, outputs: receiptQuery() })
    type Tx = TxOf<ReturnType<typeof stream>>

    expectTypeOf<Tx['type']>().toEqualTypeOf<number>()
    expectTypeOf<Tx['effectiveGasPrice']>().toEqualTypeOf<bigint>()
  })

  it('types a URL that is not a literal with the fields that any preset relaxes as optional', () => {
    const url: string = ETHEREUM_URL
    const dataset = 'ethereum-mainnet' as string
    const strictFlags = { transaction: { effectiveGasPrice: { optional: false }, type: { optional: false } } } as const

    const fromVariable = () => evmPortalStream({ id: 'test', portal: url, outputs: receiptQuery() })
    const fromTemplate = () =>
      evmPortalStream({ id: 'test', portal: `https://portal.sqd.dev/datasets/${dataset}`, outputs: receiptQuery() })
    const fromOptions = () => evmPortalStream({ id: 'test', portal: { url }, outputs: receiptQuery() })
    const overridden = () => evmPortalStream({ id: 'test', portal: url, outputs: receiptQuery(), schema: strictFlags })

    expectTypeOf<TxOf<ReturnType<typeof fromVariable>>['type']>().toEqualTypeOf<number | undefined>()
    expectTypeOf<TxOf<ReturnType<typeof fromTemplate>>['type']>().toEqualTypeOf<number | undefined>()
    expectTypeOf<TxOf<ReturnType<typeof fromOptions>>['effectiveGasPrice']>().toEqualTypeOf<bigint | undefined>()
    expectTypeOf<TxOf<ReturnType<typeof overridden>>['type']>().toEqualTypeOf<number>()
  })

  it('accepts a generic helper that builds the URL from a string', () => {
    function datasetStream<Out extends EvmOutputs>(dataset: string, options: Omit<ChainStreamOptions<Out>, 'portal'>) {
      return evmPortalStream({ ...options, portal: `https://portal.sqd.dev/datasets/${dataset}` })
    }

    function explicitStream<Out extends EvmOutputs>(options: ChainStreamOptions<Out>) {
      return evmPortalStream<Out>(options)
    }

    const viaTemplate = () => datasetStream('ethereum-mainnet', { id: 'test', outputs: receiptQuery() })
    const viaExplicit = () => explicitStream({ id: 'test', portal: ETHEREUM_URL, outputs: receiptQuery() })

    expectTypeOf<TxOf<ReturnType<typeof viaTemplate>>['type']>().toEqualTypeOf<number | undefined>()
    expectTypeOf<TxOf<ReturnType<typeof viaExplicit>>['type']>().toEqualTypeOf<number | undefined>()
  })

  it('keeps the dataset types of a literal URL with an apiKey', () => {
    const apiKey = process.env['PORTAL_API_KEY']
    const ethereum = () =>
      evmPortalStream({ id: 'test', portal: { url: ETHEREUM_URL, apiKey }, outputs: receiptQuery() })
    const mantle = () => evmPortalStream({ id: 'test', portal: { url: MANTLE_URL, apiKey }, outputs: receiptQuery() })

    expectTypeOf<TxOf<ReturnType<typeof ethereum>>['type']>().toEqualTypeOf<number>()
    expectTypeOf<TxOf<ReturnType<typeof mantle>>['type']>().toEqualTypeOf<number | undefined>()
  })

  it('does not check the outputs against the presets of a URL that is not a literal', () => {
    const url: string = ETHEREUM_URL
    const step = receiptQuery()
      .build()
      .pipe((blocks) => blocks.flatMap((block) => block.transactions.map((tx) => tx.effectiveGasPrice.toString())))

    evmPortalStream({ id: 'test', portal: url, outputs: step })
    // @ts-expect-error a `schema` keeps the check
    evmPortalStream({ id: 'test', portal: url, outputs: step, schema: evmSchemas.mantle })
  })

  withPortal('applies the preset of a URL in a variable, as its type shows', async ({ portal: open }) => {
    const portal = await open({ blocks: [legacyBlock()], dataset: 'mantle-mainnet' })
    const url: string = portal.url

    const stream = evmPortalStream({ id: 'test', portal: url, outputs: receiptQuery() })
    const [tx] = (await readAll(stream)).flatMap((block) => block.transactions)

    expectTypeOf(tx.effectiveGasPrice).toEqualTypeOf<bigint | undefined>()
    expect(tx).toEqual({ hash: legacyBlock().transactions[0].hash })
  })

  withPortal('applies the preset of each dataset that serves null', async ({ portal: open }) => {
    const nullType = () => {
      const block = nullPriceBlock()
      const [tx] = block.transactions

      return { ...block, transactions: [{ ...tx, effectiveGasPrice: '0x1', type: null }] }
    }
    const cases = [
      { dataset: 'metis-mainnet', block: legacyBlock() },
      { dataset: 'hedera-mainnet', block: nullType() },
      { dataset: 'arbitrum-one', block: nullType() },
      { dataset: 'etherlink-mainnet', block: nullType() },
    ]

    const hashes: string[][] = []
    for (const { dataset, block } of cases) {
      const portal = await open({ blocks: [block], dataset })
      const blocks = await readAll(evmPortalStream({ id: 'test', portal: portal.url, outputs: receiptQuery() }))
      hashes.push(blocks.flatMap((b) => b.transactions.map((tx) => tx.hash)))
    }

    expect(hashes).toEqual(cases.map(({ block }) => [block.transactions[0].hash]))
  })

  withPortal('reads an OP Stack post-execution transaction', async ({ portal: open }) => {
    const block = postExecBlock()
    const portal = await open({ blocks: [block], dataset: 'optimism-mainnet' })

    const stream = evmPortalStream({ id: 'test', portal: portal.url, outputs: signatureQuery() })
    const [tx] = (await readAll(stream)).flatMap((b) => b.transactions)

    expect(tx).toEqual({ hash: block.transactions[0].hash, nonce: 0n, type: 0x7d })
  })

  withPortal('rejects a post-execution transaction on a dataset without a preset', async ({ portal: open }) => {
    const portal = await open({ blocks: [postExecBlock()], dataset: 'ethereum-mainnet' })

    const stream = evmPortalStream({ id: 'test', portal: portal.url, outputs: signatureQuery() })

    await expect(readAll(stream)).rejects.toThrow(BlockValidationError)
  })

  it('types the gas price and the signature as optional only on an OP Stack dataset', () => {
    const optimism = () => evmPortalStream({ id: 'test', portal: OPTIMISM_URL, outputs: signatureQuery() })
    const ethereum = () => evmPortalStream({ id: 'test', portal: ETHEREUM_URL, outputs: signatureQuery() })
    type OptimismTx = TxOf<ReturnType<typeof optimism>>
    type EthereumTx = TxOf<ReturnType<typeof ethereum>>

    expectTypeOf<OptimismTx['gasPrice']>().toEqualTypeOf<bigint | undefined>()
    expectTypeOf<OptimismTx['v']>().toEqualTypeOf<bigint | undefined>()
    expectTypeOf<OptimismTx['r']>().toEqualTypeOf<string | undefined>()
    expectTypeOf<OptimismTx['s']>().toEqualTypeOf<string | undefined>()
    expectTypeOf<OptimismTx['type']>().toEqualTypeOf<number>()
    expectTypeOf<EthereumTx['gasPrice']>().toEqualTypeOf<bigint>()
    expectTypeOf<EthereumTx['r']>().toEqualTypeOf<string>()
  })

  withPortal('rejects a null value with E1008 on a dataset without a preset', async ({ portal: open }) => {
    const portal = await open({ blocks: [legacyBlock()], dataset: 'ethereum-mainnet' })

    const stream = evmPortalStream({ id: 'test', portal: portal.url, outputs: receiptQuery() })

    await expect(readAll(stream)).rejects.toThrow(BlockValidationError)
  })

  withPortal('applies no preset from the metadata, also when it names a preset dataset', async ({ portal: open }) => {
    const portal = await open({ blocks: [legacyBlock()], dataset: 'ethereum-mainnet', aliases: ['mantle-mainnet'] })

    const stream = evmPortalStream({ id: 'test', portal: portal.url, outputs: receiptQuery() })

    await expect(readAll(stream)).rejects.toThrow(BlockValidationError)
  })

  withPortal('applies no preset to a ready client and types it strict', async ({ portal: open }) => {
    const portal = await open({ blocks: [legacyBlock()], dataset: 'mantle-mainnet' })
    const client = new PortalClient({ url: portal.url })

    const stream = evmPortalStream({ id: 'test', portal: client, outputs: receiptQuery() })
    const relaxed = evmPortalStream({ id: 'test', portal: client, outputs: receiptQuery(), schema: evmSchemas.mantle })
    const [tx] = (await readAll(relaxed)).flatMap((block) => block.transactions)

    expectTypeOf<TxOf<typeof stream>['type']>().toEqualTypeOf<number>()
    await expect(readAll(stream)).rejects.toThrow(BlockValidationError)
    expect(tx).toEqual({ hash: legacyBlock().transactions[0].hash })
  })

  withPortal('keeps the other preset rules when the schema option overrides one flag', async ({ portal: open }) => {
    const overrides = { transaction: { type: { optional: false } } } as const
    const nullPrice = await open({ blocks: [nullPriceBlock()], dataset: 'mantle-mainnet' })
    const nullType = await open({ blocks: [legacyBlock()], dataset: 'mantle-mainnet' })

    const reading = evmPortalStream({ id: 'test', portal: nullPrice.url, outputs: receiptQuery(), schema: overrides })
    const failing = evmPortalStream({ id: 'test', portal: nullType.url, outputs: receiptQuery(), schema: overrides })
    const [tx] = (await readAll(reading)).flatMap((block) => block.transactions)

    expect(tx).toEqual({ hash: nullPriceBlock().transactions[0].hash, type: 2 })
    await expect(readAll(failing)).rejects.toThrow(/invalid value at \/transactions\/0\/type/)
  })

  it('types an overridden preset flag and keeps the other preset rules', () => {
    const stream = () =>
      evmPortalStream({
        id: 'test',
        portal: MANTLE_URL,
        outputs: receiptQuery(),
        schema: { transaction: { type: { optional: false }, gasUsed: { decimal: true } } },
      })
    type Tx = TxOf<ReturnType<typeof stream>>

    expectTypeOf<Tx['type']>().toEqualTypeOf<number>()
    expectTypeOf<Tx['effectiveGasPrice']>().toEqualTypeOf<bigint | undefined>()
  })

  it('keeps a preset field optional when the section or the flag of an override can be absent', () => {
    const maybeSection = { transaction: { type: { optional: false } } } as {
      transaction?: { type: { optional: false } }
    }
    const maybeFlag = { transaction: { type: { optional: false } } } as { transaction: { type: { optional?: false } } }
    const withSection = () =>
      evmPortalStream({ id: 'test', portal: MANTLE_URL, outputs: receiptQuery(), schema: maybeSection })
    const withFlag = () =>
      evmPortalStream({ id: 'test', portal: MANTLE_URL, outputs: receiptQuery(), schema: maybeFlag })

    expectTypeOf<TxOf<ReturnType<typeof withSection>>['type']>().toEqualTypeOf<number | undefined>()
    expectTypeOf<TxOf<ReturnType<typeof withFlag>>['type']>().toEqualTypeOf<number | undefined>()
  })

  it('refuses a step that reads a preset field on a literal Mantle URL', () => {
    const step = receiptQuery()
      .build()
      .pipe((blocks) => blocks.flatMap((block) => block.transactions.map((tx) => tx.effectiveGasPrice.toString())))

    // @ts-expect-error the Mantle preset makes effectiveGasPrice optional
    evmPortalStream({ id: 'test', portal: MANTLE_URL, outputs: step })

    evmPortalStream({ id: 'test', portal: ETHEREUM_URL, outputs: step })
    evmPortalStream({
      id: 'test',
      portal: MANTLE_URL,
      outputs: step,
      schema: { transaction: { effectiveGasPrice: { optional: false }, type: { optional: false } } },
    })
  })

  it('refuses a step that reads a preset field on a union of literal URLs', () => {
    const cronos = 'https://portal.sqd.dev/datasets/cronos-mainnet'
    const url = Math.random() > 0.5 ? MANTLE_URL : cronos
    const step = receiptQuery()
      .build()
      .pipe((blocks) => blocks.flatMap((block) => block.transactions.map((tx) => tx.effectiveGasPrice.toString())))

    // @ts-expect-error both presets make effectiveGasPrice optional
    evmPortalStream({ id: 'test', portal: url, outputs: step })
  })

  it('refuses a piped step whose input type reads a field that the rules make optional', () => {
    evmPortalStream({
      id: 'test',
      portal: 'http://x',
      schema: evmSchemas.mantle,
      // @ts-expect-error the step would read effectiveGasPrice as a bigint
      outputs: receiptQuery()
        .build()
        .pipe((blocks) => blocks.flatMap((block) => block.transactions.map((tx) => tx.effectiveGasPrice.toString()))),
    })

    evmPortalStream({
      id: 'test',
      portal: 'http://x',
      schema: evmSchemas.mantle,
      outputs: {
        // @ts-expect-error the same step as a named output
        prices: receiptQuery()
          .build()
          .pipe((blocks) => blocks.flatMap((block) => block.transactions.map((tx) => tx.effectiveGasPrice.toString()))),
      },
    })
  })

  it('accepts a decoder that reads no relaxed field', () => {
    const transfers = evmEventDecoder({
      range: { from: 0 },
      contracts: ['0x0000000000000000000000000000000000000001'],
      events: { Transfer: commonAbis.erc20.events.Transfer },
    })

    const stream = () =>
      evmPortalStream({ id: 'test', portal: 'http://x', schema: evmSchemas.mantle, outputs: { transfers } })

    expectTypeOf<ReturnType<typeof stream>>().not.toBeNever()
  })

  it('refuses a conflicting step that a condition chooses', () => {
    const useStep = Math.random() > 0.5
    const step = receiptQuery()
      .build()
      .pipe((blocks) => blocks.flatMap((block) => block.transactions.map((tx) => tx.effectiveGasPrice.toString())))

    evmPortalStream({
      id: 'test',
      portal: 'http://x',
      schema: evmSchemas.mantle,
      // @ts-expect-error the step branch reads effectiveGasPrice as a bigint
      outputs: useStep ? step : receiptQuery(),
    })

    evmPortalStream({
      id: 'test',
      portal: 'http://x',
      schema: evmSchemas.mantle,
      // @ts-expect-error the same, when the other branch is a record of named outputs
      outputs: useStep ? step : { raw: receiptQuery() },
    })

    evmPortalStream({
      id: 'test',
      portal: 'http://x',
      schema: useStep ? evmSchemas.mantle : undefined,
      // @ts-expect-error the same, when a condition also chooses the rules
      outputs: step,
    })
  })

  it('checks a custom step by its declared input type', () => {
    const custom = <In>() =>
      new QueryAwareTransformer<In, string[], EvmQueryBuilder<any>>(() => {}, { transform: () => [] })

    const withCursorField = custom<{ header: { number: number }; transactions: { effectiveGasPrice: bigint }[] }[]>()
    const optionalCollection = custom<{ transactions?: { effectiveGasPrice: bigint }[] }[]>()
    const unionAcceptsMissing =
      custom<{ transactions: ({ effectiveGasPrice: bigint } | { effectiveGasPrice?: bigint })[] }[]>()
    const optionalField = custom<{ transactions: { effectiveGasPrice?: bigint }[] }[]>()
    type TxBlock = { transactions: { effectiveGasPrice: bigint }[] }
    const nonEmptyBatch = custom<[TxBlock, ...TxBlock[]]>()

    // @ts-expect-error the input requires effectiveGasPrice
    evmPortalStream({ id: 'test', portal: 'http://x', schema: evmSchemas.mantle, outputs: withCursorField })
    // @ts-expect-error the input requires effectiveGasPrice when transactions are present
    evmPortalStream({ id: 'test', portal: 'http://x', schema: evmSchemas.mantle, outputs: optionalCollection })
    // @ts-expect-error the input is a non-empty batch that requires effectiveGasPrice
    evmPortalStream({ id: 'test', portal: 'http://x', schema: evmSchemas.mantle, outputs: nonEmptyBatch })

    evmPortalStream({ id: 'test', portal: 'http://x', outputs: withCursorField })
    evmPortalStream({ id: 'test', portal: 'http://x', schema: evmSchemas.mantle, outputs: unionAcceptsMissing })
    evmPortalStream({ id: 'test', portal: 'http://x', schema: evmSchemas.mantle, outputs: optionalField })
  })

  it('types each branch of a named output that is a query or a built query', () => {
    const useBuilt = Math.random() > 0.5
    const stream = () =>
      evmPortalStream({
        id: 'test',
        portal: 'http://x',
        outputs: { raw: useBuilt ? receiptQuery().build() : receiptQuery() },
        schema: evmSchemas.mantle,
      })

    type RawTx =
      ReturnType<typeof stream> extends AsyncIterable<{ data: { raw: { transactions: (infer T)[] }[] } }> ? T : never

    expectTypeOf<RawTx['effectiveGasPrice']>().toEqualTypeOf<bigint | undefined>()
  })

  it('keeps the rules of a preset when the other branch is `undefined`', () => {
    const useMantle = Math.random() > 0.5
    const stream = () =>
      evmPortalStream({
        id: 'test',
        portal: 'http://x',
        outputs: receiptQuery(),
        schema: useMantle ? evmSchemas.mantle : undefined,
      })

    expectTypeOf<TxOf<ReturnType<typeof stream>>['type']>().toEqualTypeOf<number | undefined>()
  })

  it('keeps the rules of both custom rule sets written in the condition', () => {
    const pickBoth = Math.random() > 0.5
    const stream = () =>
      evmPortalStream({
        id: 'test',
        portal: 'http://x',
        outputs: receiptQuery(),
        schema: pickBoth
          ? { transaction: { effectiveGasPrice: { optional: true }, type: { optional: true } } }
          : { transaction: { effectiveGasPrice: { optional: true } } },
      })

    expectTypeOf<TxOf<ReturnType<typeof stream>>['type']>().toEqualTypeOf<number | undefined>()
  })

  it('keeps the rules of both custom rule sets when the union is asserted', () => {
    const both = { transaction: { effectiveGasPrice: { optional: true }, type: { optional: true } } } as const
    const one = { transaction: { effectiveGasPrice: { optional: true } } } as const
    const pickBoth = Math.random() > 0.5
    const stream = () =>
      evmPortalStream({
        id: 'test',
        portal: 'http://x',
        outputs: receiptQuery(),
        schema: (pickBoth ? both : one) as typeof both | typeof one,
      })

    expectTypeOf<TxOf<ReturnType<typeof stream>>['type']>().toEqualTypeOf<number | undefined>()
  })

  it('refuses a schema without rules, which would hide the rules of the other branch', () => {
    const useMantle = Math.random() > 0.5

    evmPortalStream({
      id: 'test',
      portal: 'http://x',
      outputs: receiptQuery(),
      // @ts-expect-error `{}` turns the union into `{}`
      schema: useMantle ? evmSchemas.mantle : {},
    })
  })

  it('rejects invalid schema rules when the stream is created', () => {
    const create = (schema: unknown) => () =>
      evmPortalStream({ id: 'test', portal: 'http://x', outputs: receiptQuery(), schema: schema as never })

    expect(create({ transaction: { gasPriceTypo: { optional: true } } })).toThrow(
      'The schema rule for transaction.gasPriceTypo names a field that transaction does not have',
    )
    expect(create({ transaction: { effectiveGasPrice: true } })).toThrow(
      'The schema rule for transaction.effectiveGasPrice is true, not an object such as { optional: true }',
    )
    expect(create({ transaction: true })).toThrow(
      'The schema section `transaction` is true, not an object of field rules',
    )
    expect(create(true)).toThrow('The schema is true, not an object of sections')
  })

  it('refuses rules typed with the wide `EvmSchemaRules` annotation', () => {
    const annotated: EvmSchemaRules = evmSchemas.mantle
    const declared = evmSchemas.mantle satisfies EvmSchemaRules
    const decoder = evmEventDecoder({ range: { from: 0 }, events: { transfer: commonAbis.erc20.events.Transfer } })

    // A query output takes any block, so only the rules check refuses these calls.
    // @ts-expect-error the annotation lets the rules relax any field
    evmPortalStream({ id: 'test', portal: 'http://x', outputs: receiptQuery(), schema: annotated })
    evmPortalStream({
      id: 'test',
      portal: 'http://x',
      outputs: receiptQuery(),
      // @ts-expect-error the same for an optional annotation
      schema: annotated as EvmSchemaRules | undefined,
    })

    evmPortalStream({ id: 'test', portal: 'http://x', outputs: decoder, schema: declared })
  })

  it('accepts literal rules that name every field of a section', () => {
    const strict = { optional: false } as const
    const everyLogField = {
      log: {
        logIndex: strict,
        transactionIndex: strict,
        transactionHash: strict,
        address: strict,
        data: strict,
        topics: strict,
      },
    } as const satisfies EvmSchemaRules

    evmPortalStream({ id: 'test', portal: 'http://x', outputs: receiptQuery(), schema: everyLogField })
  })

  withPortal('keeps a preset flag when the override sets it to `undefined`', async ({ portal: open }) => {
    const portal = await open({ blocks: [legacyBlock()], dataset: 'mantle-mainnet' })
    const config: { strict?: boolean } = {}

    const stream = evmPortalStream({
      id: 'test',
      portal: portal.url,
      outputs: receiptQuery(),
      schema: { transaction: { type: { optional: config.strict } } },
    })
    const typed = () =>
      evmPortalStream({
        id: 'test',
        portal: MANTLE_URL,
        outputs: receiptQuery(),
        schema: { transaction: { type: { optional: config.strict } } },
      })
    const [tx] = (await readAll(stream)).flatMap((block) => block.transactions)

    expectTypeOf<TxOf<ReturnType<typeof typed>>['type']>().toEqualTypeOf<number | undefined>()
    expect(tx).toEqual({ hash: legacyBlock().transactions[0].hash })
  })
})
