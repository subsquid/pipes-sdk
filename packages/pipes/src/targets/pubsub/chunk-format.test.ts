import { describe, expect, it } from 'vitest'

import { type ChunkRow, decodeChunk, encodeChunks } from './chunk-format.js'
import { toBytes } from './protocol.js'

function row(seq: number, overrides: Partial<ChunkRow> = {}): ChunkRow {
  return {
    rowId: seq,
    seq,
    route: 'transfers',
    topic: 'transfers-topic',
    orderingKey: '',
    op: 'upsert',
    id: `row-${seq}`,
    attributes: { chain: 'mock' },
    payload: toBytes(`{"n":${seq}}`),
    blockNumber: 100 + seq,
    ...overrides,
  }
}

function encodeChunk(rows: ChunkRow[]): Buffer {
  const [chunk] = encodeChunks(rows, Number.POSITIVE_INFINITY)

  return chunk.bytes
}

/** Rows with their payloads as text, so a `Buffer` view compares equal to the bytes it was written from. */
function readable(rows: ChunkRow[]) {
  return rows.map(({ payload, inverse, ...fields }) => ({
    ...fields,
    payload: Buffer.from(payload).toString(),
    inverse: inverse && { op: inverse.op, payload: Buffer.from(inverse.payload).toString() },
  }))
}

describe('decodeChunk', () => {
  it('reads back every field of every row, in order', () => {
    const rows = [
      row(1, { orderingKey: 'key-a', attributes: { chain: 'mock', table: 'transfers' } }),
      row(2, { op: 'delete', inverse: { op: 'upsert', payload: toBytes('{"n":2,"before":true}') } }),
      row(3),
    ]

    expect(readable(decodeChunk(encodeChunk(rows)))).toEqual(readable(rows))
  })

  it('tells an inverse with an empty payload from no inverse', () => {
    const rows = [row(1, { inverse: { op: 'delete', payload: new Uint8Array() } }), row(2)]

    const [withInverse, without] = decodeChunk(encodeChunk(rows))

    expect(withInverse.inverse).toEqual({ op: 'delete', payload: Buffer.alloc(0) })
    expect(without.inverse).toBeUndefined()
  })

  it('keeps an empty payload and bytes that are not text', () => {
    const binary = new Uint8Array([0, 255, 10, 0])

    const decoded = decodeChunk(encodeChunk([row(1, { payload: new Uint8Array() }), row(2, { payload: binary })]))

    expect(decoded.map(({ payload }) => [...payload])).toEqual([[], [...binary]])
  })

  it('reads no rows from an empty chunk', () => {
    expect(decodeChunk(new Uint8Array())).toEqual([])
  })

  it('reads a chunk that starts inside a larger buffer', () => {
    const chunk = encodeChunk([row(1), row(2)])
    const padded = new Uint8Array(chunk.byteLength + 16)
    padded.set(chunk, 8)

    const decoded = decodeChunk(padded.subarray(8, 8 + chunk.byteLength))

    expect(decoded.map(({ seq }) => seq)).toEqual([1, 2])
  })

  it('refuses a chunk that was cut short', () => {
    const chunk = encodeChunk([row(1), row(2)])

    expect(() => decodeChunk(chunk.subarray(0, chunk.byteLength - 3))).toThrow(RangeError)
  })
})

describe('encodeChunks', () => {
  const rows = [row(1), row(2), row(3), row(4), row(5)]
  const rowBytes = encodeChunk([rows[0]]).byteLength

  it.for([
    { maxBytes: rowBytes * 5, sizes: [5] },
    { maxBytes: rowBytes * 5 - 1, sizes: [4, 1] },
    { maxBytes: rowBytes * 2, sizes: [2, 2, 1] },
    { maxBytes: 1, sizes: [1, 1, 1, 1, 1] },
  ])('splits five rows into chunks of at most $maxBytes bytes: $sizes', ({ maxBytes, sizes }) => {
    const chunks = [...encodeChunks(rows, maxBytes)]

    const decoded = chunks.flatMap(({ bytes }) => decodeChunk(bytes))
    expect(chunks.map((chunk) => chunk.rows.length)).toEqual(sizes)
    expect(readable(decoded)).toEqual(readable(rows))
  })

  it('counts the payload of an inverse', () => {
    const withInverse = row(1, { inverse: { op: 'upsert', payload: new Uint8Array(1000) } })

    const chunks = [...encodeChunks([withInverse, row(2)], 1000)]

    expect(chunks).toHaveLength(2)
  })

  it('makes no chunk of no rows', () => {
    expect([...encodeChunks([], 100)]).toEqual([])
  })
})
