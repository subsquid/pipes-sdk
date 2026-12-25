import { describe, expect, expectTypeOf, it } from 'vitest'

import { StubPortalClient } from '~/testing/stub-portal.js'

import {
  type EvmSchemaPresetName,
  type PresetsOfSource,
  effectiveSchemaRules,
  evmSchemas,
  presetsOfSource,
} from './evm-schemas.js'

const MANTLE_URL = 'https://portal.sqd.dev/datasets/mantle-mainnet'
const ETHEREUM_URL = 'https://portal.sqd.dev/datasets/ethereum-mainnet'

describe('presetsOfSource', () => {
  it('names the preset of the dataset that a portal URL names', () => {
    expect(presetsOfSource(MANTLE_URL)).toEqual(['mantle'])
    expect(presetsOfSource(`${MANTLE_URL}/`)).toEqual(['mantle'])
    expect(presetsOfSource({ url: MANTLE_URL })).toEqual(['mantle'])

    expectTypeOf<PresetsOfSource<typeof MANTLE_URL>>().toEqualTypeOf<'mantle'>()
    expectTypeOf<PresetsOfSource<`${typeof MANTLE_URL}/`>>().toEqualTypeOf<'mantle'>()
    expectTypeOf<PresetsOfSource<{ url: typeof MANTLE_URL }>>().toEqualTypeOf<'mantle'>()
  })

  it('names the preset of each dataset that serves no value in a strict field', () => {
    const datasets = {
      'arbitrum-one': 'arbitrum',
      'etherlink-mainnet': 'etherlink',
      'etherlink-shadownet': 'etherlink',
      'hedera-mainnet': 'hedera',
      'metis-mainnet': 'metis',
      'ink-mainnet': 'opStack',
      'ink-sepolia': 'opStack',
      'optimism-mainnet': 'opStack',
      'optimism-sepolia': 'opStack',
      'soneium-mainnet': 'opStack',
      'soneium-minato-testnet': 'opStack',
      'unichain-mainnet': 'opStack',
      'unichain-sepolia': 'opStack',
    } as const
    const named = Object.keys(datasets).map((d) => presetsOfSource(`https://portal.sqd.dev/datasets/${d}`))

    expect(named).toEqual(Object.values(datasets).map((preset) => [preset]))

    expectTypeOf<PresetsOfSource<'https://portal.sqd.dev/datasets/metis-mainnet'>>().toEqualTypeOf<'metis'>()
    expectTypeOf<PresetsOfSource<'https://portal.sqd.dev/datasets/hedera-mainnet'>>().toEqualTypeOf<'hedera'>()
  })

  it('names no preset for a URL of another dataset or without a dataset path', () => {
    const urls = [ETHEREUM_URL, 'http://localhost:8000', `${MANTLE_URL}/extra`] as const

    expect(urls.map(presetsOfSource)).toEqual(urls.map(() => []))

    expectTypeOf<PresetsOfSource<(typeof urls)[0]>>().toBeNever()
    expectTypeOf<PresetsOfSource<(typeof urls)[1]>>().toBeNever()
    expectTypeOf<PresetsOfSource<(typeof urls)[2]>>().toBeNever()
  })

  it('types every preset for a URL whose type is not a literal', () => {
    expectTypeOf<PresetsOfSource<string>>().toEqualTypeOf<EvmSchemaPresetName>()
    expectTypeOf<PresetsOfSource<{ url: string }>>().toEqualTypeOf<EvmSchemaPresetName>()
    expectTypeOf<PresetsOfSource<`https://portal.sqd.dev/datasets/${string}`>>().toEqualTypeOf<EvmSchemaPresetName>()
    expectTypeOf<PresetsOfSource<`https://${string}/datasets/mantle-mainnet`>>().toEqualTypeOf<EvmSchemaPresetName>()
    expectTypeOf<PresetsOfSource<typeof ETHEREUM_URL | string>>().toEqualTypeOf<EvmSchemaPresetName>()
  })

  it('names no preset for an RPC, a custom source or a ready client', () => {
    const rpc = { type: 'rpc', url: MANTLE_URL } as const
    const custom = { type: 'custom', client: {} } as const
    const client = Object.assign(new StubPortalClient(async function* () {}), { url: MANTLE_URL })

    expect(presetsOfSource(rpc)).toEqual([])
    expect(presetsOfSource(custom)).toEqual([])
    expect(presetsOfSource(client)).toEqual([])

    expectTypeOf<PresetsOfSource<typeof rpc>>().toBeNever()
    expectTypeOf<PresetsOfSource<typeof custom>>().toBeNever()
    expectTypeOf<PresetsOfSource<typeof client>>().toBeNever()
  })

  it('names the presets of every portal URL in a list', () => {
    const list = [ETHEREUM_URL, { type: 'rpc', url: 'http://rpc' }, MANTLE_URL] as const

    expect(presetsOfSource(list)).toEqual(['mantle'])
    expectTypeOf<PresetsOfSource<typeof list>>().toEqualTypeOf<'mantle'>()
  })
})

describe('evmSchemas', () => {
  // A preset assigned to a wide `EvmSchemaRules` variable can be changed, and the change must stay in that preset.
  it('gives each preset rule objects of its own', () => {
    const nested = (value: object): object[] => [
      value,
      ...Object.values(value)
        .filter((child): child is object => typeof child === 'object' && child !== null)
        .flatMap(nested),
    ]
    const objects = Object.values(evmSchemas).flatMap(nested)

    expect(new Set(objects).size).toBe(objects.length)
  })
})

describe('effectiveSchemaRules', () => {
  it('returns the stream rules when the source names no preset', () => {
    const own = { block: { miner: { optional: true } } }

    expect(effectiveSchemaRules([], own)).toBe(own)
    expect(effectiveSchemaRules([], undefined)).toBeUndefined()
  })

  it('merges every preset', () => {
    expect(effectiveSchemaRules(['cronos', 'mantle'], undefined)).toEqual(evmSchemas.mantle)
  })

  it('merges the rules by section, field and flag, and a flag of the stream wins', () => {
    const own = {
      transaction: { type: { optional: false }, effectiveGasPrice: { decimal: true }, gasUsed: undefined },
      block: { miner: { optional: true } },
    }

    expect(effectiveSchemaRules(['mantle'], own)).toEqual({
      transaction: {
        effectiveGasPrice: { optional: true, decimal: true },
        type: { optional: false },
      },
      block: { miner: { optional: true } },
    })
  })

  it('keeps a preset flag that the stream rules set to `undefined`', () => {
    const own = { transaction: { type: { optional: undefined } } }

    expect(effectiveSchemaRules(['mantle'], own)).toEqual(evmSchemas.mantle)
  })
})
