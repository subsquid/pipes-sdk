import { cast } from '@subsquid/util-internal-validation'
import { describe, expect, it } from 'vitest'

import { getBlockSchema } from './solana.js'

function castCostUnits(value: unknown) {
  const schema = getBlockSchema({ transaction: { costUnits: true } })
  const block = { header: {}, transactions: [{ costUnits: value }] }

  return cast(schema, block).transactions[0].costUnits
}

describe('Solana transaction costUnits', () => {
  it('parses costUnits as a bigint', () => {
    expect(castCostUnits('2725')).toBe(2725n)
  })

  it('normalizes a null costUnits to undefined', () => {
    expect(castCostUnits(null)).toBeUndefined()
  })
})
