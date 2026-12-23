import { describe, expect, it } from 'vitest'

import { PUBSUB_ERROR_CODES, PubsubTargetError } from './errors.js'
import {
  PUBSUB_LIMITS,
  UidValues,
  assertPublishRequestSize,
  buildAttributes,
  buildCdcMessage,
  canonicalCdcMessageBytes,
  canonicalJson,
  changeSequenceNumber,
  encodeCdcMessage,
  encodeRow,
  maxCanonicalCdcMessageBytes,
  payloadBytesThatAlwaysFit,
  readRowId,
  uidValue,
  validateUserAttributes,
} from './protocol.js'

function codeOf(fn: () => unknown): string {
  try {
    fn()
  } catch (e) {
    if (e instanceof PubsubTargetError) return e.code

    throw e
  }

  throw new Error('expected the codec to reject this value')
}

describe('canonicalJson', () => {
  const accepted: [name: string, input: unknown, output: string][] = [
    ['bigint', 10n ** 18n, '"1000000000000000000"'],
    ['negative bigint', -1n, '"-1"'],
    ['safe integer', 42, '42'],
    ['finite non-integer', 0.5, '0.5'],
    ['exponential non-integer', 1e-7, '1e-7'],
    ['negative zero', -0, '0'],
    ['string', 'a"b\\c\n', '"a\\"b\\\\c\\n"'],
    ['non-ascii string stays raw', 'привет', '"привет"'],
    ['boolean', true, 'true'],
    ['null', null, 'null'],
    ['undefined object property is omitted', { a: 1, b: undefined }, '{"a":1}'],
    ['Uint8Array', new Uint8Array([0xde, 0xad, 0xbe, 0xef]), '"0xdeadbeef"'],
    ['empty Uint8Array', new Uint8Array([]), '"0x"'],
    ['other ArrayBufferView', new Uint16Array([0x0102]), '"0x0201"'],
    ['ArrayBuffer', new Uint8Array([1, 255]).buffer, '"0x01ff"'],
    ['Date is RFC 3339 and keeps milliseconds', new Date(1_700_000_000_999), '"2023-11-14T22:13:20.999Z"'],
    ['Date before the epoch', new Date(-1), '"1969-12-31T23:59:59.999Z"'],
    ['array preserves order', [3, 1, 2], '[3,1,2]'],
    ['nested object sorts keys', { b: 1, a: { d: 2, c: 3 } }, '{"a":{"c":3,"d":2},"b":1}'],
    ['null-prototype object', Object.assign(Object.create(null), { z: 1, a: 2 }), '{"a":2,"z":1}'],
    ['empty object', {}, '{}'],
  ]

  it.each(accepted)('encodes %s', (_name, input, output) => {
    expect(canonicalJson(input)).toBe(output)
  })

  const rejected: [name: string, input: unknown, code: string][] = [
    ['unsafe integer', 2 ** 53, PUBSUB_ERROR_CODES.CODEC_UNSUPPORTED_VALUE],
    ['NaN', Number.NaN, PUBSUB_ERROR_CODES.CODEC_UNSUPPORTED_VALUE],
    ['Infinity', Number.POSITIVE_INFINITY, PUBSUB_ERROR_CODES.CODEC_UNSUPPORTED_VALUE],
    ['-Infinity', Number.NEGATIVE_INFINITY, PUBSUB_ERROR_CODES.CODEC_UNSUPPORTED_VALUE],
    ['undefined at the top level', undefined, PUBSUB_ERROR_CODES.CODEC_UNSUPPORTED_VALUE],
    ['undefined in an array', [1, undefined], PUBSUB_ERROR_CODES.CODEC_UNSUPPORTED_VALUE],
    ['function in an array', [() => 1], PUBSUB_ERROR_CODES.CODEC_UNSUPPORTED_VALUE],
    ['symbol in an array', [Symbol('x')], PUBSUB_ERROR_CODES.CODEC_UNSUPPORTED_VALUE],
    ['function property', { fn: () => 1 }, PUBSUB_ERROR_CODES.CODEC_UNSUPPORTED_VALUE],
    ['Map', new Map([['a', 1]]), PUBSUB_ERROR_CODES.CODEC_UNSUPPORTED_VALUE],
    ['Set', new Set([1]), PUBSUB_ERROR_CODES.CODEC_UNSUPPORTED_VALUE],
    ['RegExp', /x/, PUBSUB_ERROR_CODES.CODEC_UNSUPPORTED_VALUE],
    ['class instance', new (class Row {})(), PUBSUB_ERROR_CODES.CODEC_UNSUPPORTED_VALUE],
    ['Invalid Date', new Date(Number.NaN), PUBSUB_ERROR_CODES.CODEC_UNSUPPORTED_VALUE],
  ]

  it.each(rejected)('rejects %s', (_name, input, code) => {
    expect(codeOf(() => canonicalJson(input))).toBe(code)
  })

  it('rejects cycles', () => {
    const row: Record<string, unknown> = { a: 1 }
    row['self'] = row

    expect(codeOf(() => canonicalJson(row))).toBe(PUBSUB_ERROR_CODES.CODEC_CYCLE)
  })

  it('names the offending path', () => {
    expect(() => canonicalJson({ swap: { amounts: [1, Number.NaN] } })).toThrow('$.swap.amounts[1]')
  })

  /** `{"a":{"a":…leaf…}}` with `depth` objects around the leaf. */
  function nested(depth: number, leaf: unknown): unknown {
    let value = leaf
    for (let i = 0; i < depth; i++) {
      value = { a: value }
    }

    return value
  }

  it.each([1, 31, 32, 33, 100])('encodes a value under %i levels of nesting', (depth) => {
    expect(canonicalJson(nested(depth, [1n, 'x']))).toBe(`${'{"a":'.repeat(depth)}["1","x"]${'}'.repeat(depth)}`)
  })

  it.each(accepted)('encodes %s the same under 40 levels of nesting', (_name, input, output) => {
    expect(canonicalJson(nested(40, input))).toBe(`${'{"a":'.repeat(40)}${output}${'}'.repeat(40)}`)
  })

  it.each([1, 31, 32, 33, 100])('names the path of a value rejected under %i levels of nesting', (depth) => {
    expect(() => canonicalJson(nested(depth, Number.NaN))).toThrow(`$${'.a'.repeat(depth)}:`)
  })

  it('rejects a row whose last field is unsupported after encoding the fields before it', () => {
    const row = { a: 1, b: [new Uint8Array([1])], c: { d: new Date(0) }, z: new Map() }

    expect(() => canonicalJson(row)).toThrow('$.z')
  })

  it('encodes the same value identically regardless of key insertion order', () => {
    const a = { pool: '0xab', amount: 1n, block: { number: 10, hash: '0xcd' } }
    const b = { block: { hash: '0xcd', number: 10 }, amount: 1n, pool: '0xab' }

    expect(canonicalJson(a)).toBe(canonicalJson(b))
  })

  it('reuses a repeated (non-cyclic) reference instead of calling it a cycle', () => {
    const shared = { a: 1 }

    expect(canonicalJson({ x: shared, y: shared })).toBe('{"x":{"a":1},"y":{"a":1}}')
  })

  it('matches the golden bytes of a decoded transfer', () => {
    const row = {
      to: '0x0000000000000000000000000000000000000002',
      from: '0x0000000000000000000000000000000000000001',
      value: 1_000_000_000_000_000_000n,
      block: { number: 31842007, hash: '0xab34', timestamp: new Date(1_700_000_000_000) },
      raw: new Uint8Array([0x00, 0x0f]),
    }

    expect(canonicalJson(row)).toBe(
      '{"block":{"hash":"0xab34","number":31842007,"timestamp":"2023-11-14T22:13:20.000Z"},' +
        '"from":"0x0000000000000000000000000000000000000001",' +
        '"raw":"0x000f",' +
        '"to":"0x0000000000000000000000000000000000000002",' +
        '"value":"1000000000000000000"}',
    )
  })
})

describe('BigQuery CDC encoding', () => {
  it('stores a plain row in canonical form', () => {
    expect(encodeRow({ b: 1, a: 2n })).toEqual(new TextEncoder().encode('{"a":"2","b":1}'))
  })

  it('stores a user-supplied id separately from the row payload', () => {
    expect(encodeRow({ _id: 'row-1', value: 2 })).toEqual(new TextEncoder().encode('{"value":2}'))
  })

  it('keeps an `_id` field of a nested object in the row payload', () => {
    expect(encodeRow({ _id: 'row-1', owner: { _id: 'owner-1' }, list: [{ _id: 'item-1' }] })).toEqual(
      new TextEncoder().encode('{"list":[{"_id":"item-1"}],"owner":{"_id":"owner-1"}}'),
    )
  })

  it('rejects invalid ids, non-object rows, and target-owned CDC fields', () => {
    expect(codeOf(() => encodeRow({ _id: 42 }))).toBe(PUBSUB_ERROR_CODES.INVALID_CDC_ROW)
    expect(codeOf(() => encodeRow({ _id: '' }))).toBe(PUBSUB_ERROR_CODES.INVALID_CDC_ROW)
    expect(codeOf(() => encodeRow(null))).toBe(PUBSUB_ERROR_CODES.INVALID_CDC_ROW)
    expect(codeOf(() => encodeRow(undefined))).toBe(PUBSUB_ERROR_CODES.INVALID_CDC_ROW)
    expect(codeOf(() => readRowId(null))).toBe(PUBSUB_ERROR_CODES.INVALID_CDC_ROW)
    expect(codeOf(() => readRowId(undefined))).toBe(PUBSUB_ERROR_CODES.INVALID_CDC_ROW)
    expect(codeOf(() => encodeRow([]))).toBe(PUBSUB_ERROR_CODES.INVALID_CDC_ROW)
    expect(codeOf(() => encodeRow({ _CHANGE_TYPE: 'UPSERT' }))).toBe(PUBSUB_ERROR_CODES.INVALID_CDC_ROW)
  })

  it('flattens the row and adds the BigQuery CDC fields', () => {
    expect(buildCdcMessage({ op: 'upsert', id: 'row-1', seq: 43981, payload: encodeRow({ value: 2n }) })).toEqual({
      value: '2',
      _id: 'row-1',
      _CHANGE_TYPE: 'UPSERT',
      _CHANGE_SEQUENCE_NUMBER: 'ABCD',
    })
  })

  it('publishes a delete with the row columns needed to identify composite primary keys', () => {
    expect(
      buildCdcMessage({
        op: 'delete',
        id: 'row-1',
        seq: 2,
        payload: encodeRow({ account: '0x01', asset: 'USDC' }),
      }),
    ).toEqual({
      account: '0x01',
      asset: 'USDC',
      _id: 'row-1',
      _CHANGE_TYPE: 'DELETE',
      _CHANGE_SEQUENCE_NUMBER: '2',
    })
  })

  it('passes the complete CDC message to a custom encoder', () => {
    let received: object | undefined
    const encoded = encodeCdcMessage(
      { op: 'upsert', id: 'row-1', seq: 1, payload: encodeRow({ value: 2 }) },
      (message) => {
        received = message
        return new Uint8Array([7])
      },
    )

    expect(encoded).toEqual(new Uint8Array([7]))
    expect(received).toMatchObject({ value: 2, _id: 'row-1', _CHANGE_TYPE: 'UPSERT' })
  })

  it('formats the sequence as uppercase hexadecimal', () => {
    expect(changeSequenceNumber(43981)).toBe('ABCD')
  })

  it.each([0, 9, 10, 255, 43981, 2 ** 32, Number.MAX_SAFE_INTEGER])(
    'formats sequence %i the same from a number and from a decimal string',
    (seq) => {
      expect(changeSequenceNumber(seq)).toBe(BigInt(seq).toString(16).toUpperCase())
      expect(changeSequenceNumber(String(seq))).toBe(changeSequenceNumber(seq))
    },
  )

  it('rejects a negative sequence', () => {
    expect(codeOf(() => changeSequenceNumber(-1))).toBe(PUBSUB_ERROR_CODES.SEQUENCE_EXHAUSTED)
    expect(codeOf(() => changeSequenceNumber('-1'))).toBe(PUBSUB_ERROR_CODES.SEQUENCE_EXHAUSTED)
  })

  it('uses a dedicated error for sequence exhaustion and names the route', () => {
    expect(
      codeOf(() => changeSequenceNumber('9007199254740992', { route: 'transfers', topic: 'evm.base.transfers' })),
    ).toBe(PUBSUB_ERROR_CODES.SEQUENCE_EXHAUSTED)
    expect(() => changeSequenceNumber('9007199254740992', { route: 'transfers', topic: 'evm.base.transfers' })).toThrow(
      'route "transfers" (topic "evm.base.transfers")',
    )
  })

  it('computes the canonical wire size without decoding the stored row', () => {
    const operation = { op: 'delete' as const, id: 'строка-1', seq: 2, payload: encodeRow({ key: 'значение' }) }

    expect(canonicalCdcMessageBytes(operation)).toBe(encodeCdcMessage(operation).byteLength)
  })
})

describe('buildAttributes', () => {
  const operation = {
    topic: 'evm.base.transfers',
    op: 'upsert' as const,
    id: 'pipe:transfers:1:0xab:0',
    seq: 1041,
    orderingKey: '',
    attributes: { token: '0x42' },
    payload: new Uint8Array(),
  }

  it('keeps only the business filter attributes when no finalized head is known', () => {
    expect(buildAttributes(operation, {})).toEqual({ token: '0x42' })
  })

  it('stamps the finalized head as a decimal string, because filters compare strings', () => {
    const attributes = buildAttributes(operation, { finalized: 19_000_000 })

    expect(attributes['_finalized']).toBe('19000000')
  })

  it('stamps block 0, which a nullish check would drop', () => {
    expect(buildAttributes(operation, { finalized: 0 })['_finalized']).toBe('0')
  })

  it('mirrors the producer-wide constant attributes a route declares once', () => {
    const attributes = buildAttributes(operation, { constant: { chain: 'base', table: 'logs' } })

    expect(attributes).toEqual({ chain: 'base', table: 'logs', token: '0x42' })
  })

  it('fully qualifies _uid when it is enabled', () => {
    const attributes = buildAttributes({ ...operation, orderingKey: 'shard-1' }, { uid: new UidValues('pipe') })

    expect(attributes['_uid']).toBe('["pipe","evm.base.transfers","shard-1","1041"]')
  })

  it('keeps _uid distinct when namespace and ordering key contain separators', () => {
    const first = uidValue({ topic: 'events', orderingKey: 'events:shard', seq: 1 }, 'pipe')
    const second = uidValue({ topic: 'events', orderingKey: 'shard', seq: 1 }, 'pipe:events')

    expect(first).not.toBe(second)
  })

  it.each(['pipe', 'a"b\\c'])(
    'builds _uid as the JSON tuple when the topic, ordering key or sequence changes between calls (namespace %j)',
    (namespace) => {
      const values = new UidValues(namespace)
      const operations: { topic: string; orderingKey: string; seq: number | string }[] = [
        { topic: 'events', orderingKey: '', seq: 1 },
        { topic: 'events', orderingKey: '', seq: 2 },
        { topic: 'events', orderingKey: '', seq: '3' },
        { topic: 'events', orderingKey: '', seq: 'a"b' },
        { topic: 'events', orderingKey: 'shard-1', seq: 3 },
        { topic: 'events-2', orderingKey: 'shard-1', seq: Number.MAX_SAFE_INTEGER },
        { topic: 'тема', orderingKey: 'k\n"', seq: 0 },
        { topic: 'events', orderingKey: '', seq: 1 },
      ]

      for (const operation of operations) {
        const tuple = JSON.stringify([namespace, operation.topic, operation.orderingKey, String(operation.seq)])

        expect(values.of(operation)).toBe(tuple)
        expect(uidValue(operation, namespace)).toBe(tuple)
      }
    },
  )

  it('keeps the _uid values of two namespaces apart when their calls alternate', () => {
    const first = new UidValues('pipe')
    const second = new UidValues('pipe-2')
    const operation = { topic: 'events', orderingKey: '', seq: 7 }

    expect(first.of(operation)).toBe('["pipe","events","","7"]')
    expect(second.of(operation)).toBe('["pipe-2","events","","7"]')
    expect(first.of({ ...operation, seq: 8 })).toBe('["pipe","events","","8"]')
  })
})

describe('validateUserAttributes', () => {
  const context = { topic: 'evm.base.transfers', route: 'transfers', protocolAttributes: 1 }

  it('accepts unprefixed business names, including id and op', () => {
    expect(() => validateUserAttributes({ id: 'x', op: 'y', token: 'z' }, context)).not.toThrow()
  })

  it('rejects the reserved underscore namespace', () => {
    expect(codeOf(() => validateUserAttributes({ _uid: '1' }, context))).toBe(PUBSUB_ERROR_CODES.RESERVED_ATTRIBUTE)
  })

  it('rejects GCP-reserved names', () => {
    expect(codeOf(() => validateUserAttributes({ googclient_x: '1' }, context))).toBe(
      PUBSUB_ERROR_CODES.RESERVED_ATTRIBUTE,
    )
  })

  it('rejects more user attributes than fit beside protocol attributes', () => {
    const many = Object.fromEntries(Array.from({ length: 100 }, (_, i) => [`a${i}`, '1']))

    expect(codeOf(() => validateUserAttributes(many, context))).toBe(PUBSUB_ERROR_CODES.ATTRIBUTE_BUDGET)
    expect(() => validateUserAttributes(many, { ...context, protocolAttributes: 0 })).not.toThrow()
  })

  it('rejects oversized keys and values', () => {
    expect(codeOf(() => validateUserAttributes({ ['k'.repeat(257)]: '1' }, context))).toBe(
      PUBSUB_ERROR_CODES.ATTRIBUTE_BUDGET,
    )
    expect(codeOf(() => validateUserAttributes({ k: 'v'.repeat(1025) }, context))).toBe(
      PUBSUB_ERROR_CODES.ATTRIBUTE_BUDGET,
    )
  })

  it('rejects non-string values instead of letting the client coerce them', () => {
    expect(codeOf(() => validateUserAttributes({ block: 1 as unknown as string }, context))).toBe(
      PUBSUB_ERROR_CODES.ATTRIBUTE_BUDGET,
    )
  })
})

describe('canonicalJson key cache, cycle cleanup, and arithmetic byte sizing', () => {
  it('encodes homogeneous and heterogeneous key shapes deterministically without mutating input rows', () => {
    const rowA = { z: 1, _id: 'drop-me', a: 'hello' }
    const rowB = { z: 2, _id: 'drop-me-2', a: 'world' }
    const rowC = { b: true, a: null }

    const dec = new TextDecoder()
    expect(dec.decode(encodeRow(rowA))).toBe('{"a":"hello","z":1}')
    expect(dec.decode(encodeRow(rowB))).toBe('{"a":"world","z":2}')
    expect(dec.decode(encodeRow(rowC))).toBe('{"a":null,"b":true}')
    expect(rowA._id).toBe('drop-me')
  })

  it('clears cycle detection state after throwing CODEC_CYCLE so later calls succeed', () => {
    const cyclic: Record<string, unknown> = { a: 1 }
    cyclic['self'] = cyclic

    expect(codeOf(() => canonicalJson(cyclic))).toBe(PUBSUB_ERROR_CODES.CODEC_CYCLE)
    expect(canonicalJson({ ok: true })).toBe('{"ok":true}')
  })

  it('detects a cycle when a getter encodes another value during the traversal', () => {
    const row: Record<string, unknown> = {
      get a() {
        return canonicalJson(1)
      },
    }
    row['self'] = row

    expect(codeOf(() => canonicalJson(row))).toBe(PUBSUB_ERROR_CODES.CODEC_CYCLE)
  })

  it('escapes a Date whose toISOString returns JSON-special characters', () => {
    const date = new Date(0)
    date.toISOString = () => 'x"y\\z'
    const payload = encodeRow({ d: date })

    const message = JSON.parse(new TextDecoder().decode(encodeCdcMessage({ op: 'upsert', id: 'r', seq: 1, payload })))

    expect(message.d).toBe('x"y\\z')
  })

  it('computes exact canonicalCdcMessageBytes across empty rows, escaped Unicode ids, and max seq', () => {
    const cases = [
      { row: {}, op: 'upsert' as const, id: 'simple', seq: 0 },
      { row: { slot: 1, x: 'y' }, op: 'delete' as const, id: 'id:"quote\\slash\né🚀', seq: Number.MAX_SAFE_INTEGER },
      { row: { A: 1, _x: 2 }, op: 'upsert' as const, id: 'mixed', seq: 42 },
    ]
    for (const c of cases) {
      const payload = encodeRow(c.row)
      const op = { op: c.op, id: c.id, seq: c.seq, payload }
      const expectedBytes = Buffer.byteLength(canonicalJson(buildCdcMessage(op)), 'utf8')
      expect(canonicalCdcMessageBytes(op)).toBe(expectedBytes)
    }
  })

  it('bounds the canonical wire size from above for every id and the largest sequence', () => {
    const ids = ['a', 'id:"quote\\slash\né🚀', '\u0000\u001f', '\ud800', '\uffff'.repeat(50), '🚀'.repeat(50)]
    const rows = [{}, { slot: 1 }, { Amount: 1, slot: 2 }]

    for (const id of ids) {
      for (const row of rows) {
        const operation = { op: 'delete' as const, id, seq: Number.MAX_SAFE_INTEGER, payload: encodeRow(row) }

        expect(maxCanonicalCdcMessageBytes(operation)).toBeGreaterThanOrEqual(canonicalCdcMessageBytes(operation))
      }
    }
  })
})

describe('payloadBytesThatAlwaysFit', () => {
  /** The largest attributes and ordering key that pass the target's checks. */
  function largestEnvelope(topic: string) {
    const attributes = Object.fromEntries(
      Array.from({ length: PUBSUB_LIMITS.maxAttributes }, (_, i) => [
        String(i).padStart(PUBSUB_LIMITS.maxAttributeKeyBytes, 'k'),
        'v'.repeat(PUBSUB_LIMITS.maxAttributeValueBytes),
      ]),
    )

    return { topic, attributes, orderingKey: 'o'.repeat(PUBSUB_LIMITS.maxOrderingKeyBytes) }
  }

  it.each([
    ['a short topic id', 'blocks'],
    ['a topic name longer than any valid resource name', `projects/p/topics/${'t'.repeat(400)}`],
  ])('is the largest payload that fits beside the largest attributes and ordering key on %s', (_name, topic) => {
    const envelope = largestEnvelope(topic)
    const payloadBytes = payloadBytesThatAlwaysFit(topic)

    expect(() => assertPublishRequestSize({ ...envelope, payloadBytes }, { route: 'blocks' })).not.toThrow()
    expect(
      codeOf(() => assertPublishRequestSize({ ...envelope, payloadBytes: payloadBytes + 1 }, { route: 'blocks' })),
    ).toBe(PUBSUB_ERROR_CODES.MESSAGE_TOO_LARGE)
  })

  it('accepts the largest attributes it assumes', () => {
    const { attributes } = largestEnvelope('blocks')

    expect(() =>
      validateUserAttributes(attributes, { topic: 'blocks', route: 'blocks', protocolAttributes: 0 }),
    ).not.toThrow()
  })
})

describe('encodeCdcMessage canonical splice parity', () => {
  const cases: { name: string; row: Record<string, unknown>; op: 'upsert' | 'delete'; id: string; seq: number }[] = [
    { name: 'empty row {}', row: {}, op: 'upsert', id: 'row-empty', seq: 1 },
    {
      name: 'snake_case keys (fast splice path)',
      row: { slot: 42, accounts: ['A', 'B'], data: '0x01' },
      op: 'upsert',
      id: 'row-1',
      seq: 255,
    },
    {
      name: 'delete op with special chars in id',
      row: { amount: 10n, z_col: true },
      op: 'delete',
      id: 'id:"quote\\slash\n',
      seq: 4096,
    },
    {
      name: 'non-ASCII id and the largest sequence',
      row: { slot: 1 },
      op: 'delete',
      id: 'строка-🚀',
      seq: Number.MAX_SAFE_INTEGER,
    },
    { name: 'backtick key (0x60 > 0x5F fast path)', row: { '`key': 1, zeta: 2 }, op: 'upsert', id: 'row-bt', seq: 7 },
    {
      name: 'non-ASCII UTF-8 key (code point >= 0x80 > 0x5F fast path)',
      row: { é: 1, Ω: 2, '🚀': 3 },
      op: 'upsert',
      id: 'row-u',
      seq: 8,
    },
    { name: 'uppercase key (<= 0x5F fallback)', row: { Amount: 1, slot: 2 }, op: 'upsert', id: 'row-upper', seq: 9 },
    { name: 'digit key (<= 0x5F fallback)', row: { '0a': 1, b: 2 }, op: 'upsert', id: 'row-digit', seq: 10 },
    {
      name: 'underscore key sorting before _id (<= 0x5F fallback)',
      row: { _a: 1, _Z: 2, slot: 3 },
      op: 'upsert',
      id: 'row-under',
      seq: 11,
    },
    { name: 'dollar key (<= 0x5F fallback)', row: { $ref: 'x', slot: 1 }, op: 'upsert', id: 'row-dollar', seq: 12 },
    { name: 'empty key "" (<= 0x5F fallback)', row: { '': 'empty', a: 1 }, op: 'upsert', id: 'row-emptykey', seq: 13 },
    {
      name: 'escaped control-char key (<= 0x5F fallback)',
      row: { '\u0001a': 1, z: 2 },
      op: 'upsert',
      id: 'row-ctrl',
      seq: 14,
    },
  ]

  it.each(cases)('$name matches canonicalJson(buildCdcMessage(...)) byte-for-byte', ({ row, op, id, seq }) => {
    const payload = encodeRow(row)
    const operation = { op, id, seq, payload }
    const actual = encodeCdcMessage(operation)
    const expected = new TextEncoder().encode(canonicalJson(buildCdcMessage(operation)))

    expect(Buffer.compare(Buffer.from(actual), Buffer.from(expected))).toBe(0)
    expect(actual.byteLength).toBe(canonicalCdcMessageBytes(operation))
    expect(encodeCdcMessage({ ...operation, seq: String(seq) })).toEqual(actual)
  })
})
