import * as codec from '@subsquid/evm-codec'
import { describe, expect, it } from 'vitest'

import { DbMappingError, evmToClickhouseType, evmToPostgresType, svmToClickhouseType } from './db-type-map.js'

describe('evmToPostgresType', () => {
  it('maps well-known scalar types', () => {
    expect(evmToPostgresType('bool')).toBe('boolean()')
    expect(evmToPostgresType('address')).toBe('char({ length: 42 })')
    expect(evmToPostgresType('tuple')).toBe('jsonb()')
  })

  it('falls back to jsonb() for array types', () => {
    expect(evmToPostgresType('tuple[]')).toBe('jsonb()')
    expect(evmToPostgresType('address[]')).toBe('jsonb()')
    expect(evmToPostgresType('uint256[]')).toBe('jsonb()')
    expect(evmToPostgresType('bytes32[5]')).toBe('jsonb()')
    expect(evmToPostgresType('string[]')).toBe('jsonb()')
  })

  it('throws DbMappingError for unknown non-array types', () => {
    expect(() => evmToPostgresType('fixedN')).toThrow(DbMappingError)
  })

  // A column whose TypeScript type differs from the decoded value fails `tsc` at the insert.
  it('gives each integer a column that takes the value that evm-codec decodes', () => {
    const mismatches = integerTypes().flatMap((type) => {
      const decoded = typeof decodeZero(type)
      const column = takesBigint(evmToPostgresType(type)) ? 'bigint' : 'number'

      return decoded === column ? [] : [`${type}: decodes ${decoded}, column takes ${column}`]
    })

    expect(mismatches).toEqual([])
  })
})

function integerTypes(): string[] {
  const sizes = Array.from({ length: 32 }, (_, index) => (index + 1) * 8)

  return sizes.flatMap((bits) => [`uint${bits}`, `int${bits}`])
}

function decodeZero(type: string): unknown {
  const decoder = codec[type as keyof typeof codec] as codec.Codec<unknown, unknown>

  return decoder.decode(new codec.Src(new Uint8Array(32)))
}

// drizzle gives a `bigint` TypeScript type only to a column in bigint mode.
function takesBigint(column: string): boolean {
  return column.includes("mode: 'bigint'")
}

describe('evmToClickhouseType', () => {
  it('maps well-known scalar types', () => {
    expect(evmToClickhouseType('bool')).toBe('Bool')
    expect(evmToClickhouseType('address')).toBe('LowCardinality(FixedString(42))')
    expect(evmToClickhouseType('tuple')).toBe('JSON')
  })

  it('falls back to JSON for array types', () => {
    expect(evmToClickhouseType('tuple[]')).toBe('JSON')
    expect(evmToClickhouseType('address[]')).toBe('JSON')
    expect(evmToClickhouseType('uint256[]')).toBe('JSON')
    expect(evmToClickhouseType('bytes32[5]')).toBe('JSON')
    expect(evmToClickhouseType('string[]')).toBe('JSON')
  })

  it('throws DbMappingError for unknown non-array types', () => {
    expect(() => evmToClickhouseType('nope')).toThrow(DbMappingError)
  })
})

describe('svmToClickhouseType', () => {
  // A FixedString pads a base58 key that is shorter than the column with NUL bytes.
  it('maps a public key to String', () => {
    expect(svmToClickhouseType('publicKey')).toBe('String')
    expect(svmToClickhouseType('pubkey')).toBe('String')
  })
})
