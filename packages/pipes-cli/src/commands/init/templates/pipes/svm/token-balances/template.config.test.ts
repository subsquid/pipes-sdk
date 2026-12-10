import { describe, expect, it } from 'vitest'

import { getTemplateDirname } from '~/utils/fs.js'
import { TemplateReader } from '~/utils/template-reader.js'

import { tokenBalancesTemplate } from './template.config.js'
import { formatUnits } from './templates/transformer.js'

describe('tokenBalancesTemplate (defineTemplate)', () => {
  const ctx = {
    network: 'solana-mainnet',
    projectPath: '/tmp/project',
    networkType: 'svm' as const,
    target: 'clickhouse' as const,
  }
  const reader = new TemplateReader(getTemplateDirname('svm'), 'token-balances')

  it('has the expected identity metadata', () => {
    expect(tokenBalancesTemplate.id).toBe('tokenBalances')
    expect(tokenBalancesTemplate.name).toBe('Token Balances')
    expect(tokenBalancesTemplate.networkType).toBe('svm')
  })

  it('render() with the default params returns the static template files', () => {
    const artifacts = tokenBalancesTemplate.render(tokenBalancesTemplate.defaultParams!, ctx)

    expect(artifacts.transformer).toBe(reader.readTransformer())
    expect(artifacts.postgresSchema).toBe(reader.readPgTable())
    expect(artifacts.clickhouseTable).toBe(reader.readClickhouseTable())
    expect(artifacts.decoderIds).toEqual(['tokenBalances'])
  })

  it('render() puts the configured slot range into the query', () => {
    const range = { from: '400,000,000', to: '400,000,199' }

    const { transformer } = tokenBalancesTemplate.render({ range }, ctx)

    expect(transformer).toContain("range: { from: '400,000,000', to: '400,000,199' },")
    expect(transformer).not.toContain('372,195,730')
  })

  it('asks for the slot range', async () => {
    const range = { from: '400,000,000', to: '400,000,199' }
    const prompt = { blockRange: async () => range } as unknown as Parameters<
      NonNullable<typeof tokenBalancesTemplate.prompt>
    >[0]

    expect(await tokenBalancesTemplate.prompt!(prompt)).toEqual({ range })
  })

  // ReplacingMergeTree makes the SDK warn on every start, because its rollback needs CollapsingMergeTree.
  it('stores the balances in a CollapsingMergeTree', () => {
    expect(reader.readClickhouseTable()).toContain('ENGINE = CollapsingMergeTree(sign)')
  })
})

describe('formatUnits', () => {
  it.each([
    [107828357967893402n, 8, '1078283579.67893402'],
    [1500000n, 6, '1.5'],
    [5n, 9, '0.000000005'],
    [0n, 6, '0'],
    [42n, 0, '42'],
    [18446744073709551615n, 9, '18446744073.709551615'],
  ])('formats %s with %s decimals as %s', (amount, decimals, expected) => {
    expect(formatUnits(amount, decimals)).toBe(expected)
  })
})
