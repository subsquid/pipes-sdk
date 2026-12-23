import { PUBSUB_ERROR_CODES, PubsubTargetError } from './errors.js'

/**
 * PubSub hard limits, checked before an operation is committed rather than at publish time
 * (IB-28): a message the service will reject must never reach the durable outbox, where it
 * would block that partition on every restart.
 */
export const PUBSUB_LIMITS = {
  maxMessageBytes: 10 * 1024 * 1024,
  maxPublishRequestBytes: 10 * 1024 * 1024,
  maxAttributes: 100,
  maxAttributeKeyBytes: 256,
  maxAttributeValueBytes: 1024,
  maxOrderingKeyBytes: 1024,
} as const

/** Largest sequence this implementation can increment without precision loss. */
export const MAX_SEQUENCE_VALUE = Number.MAX_SAFE_INTEGER

/**
 * A short topic id is expanded by the client to `projects/{project}/topics/{topic}`. Use the
 * longest valid resource name when checking the request before the client and project id exist.
 */
const MAX_TOPIC_RESOURCE_BYTES = 'projects/'.length + 30 + '/topics/'.length + 255

export type PubsubOp = 'upsert' | 'delete'

/** Protocol-owned PubSub attributes; row metadata lives in `data`. */
export const PROTOCOL_ATTRIBUTES = ['_finalized', '_uid'] as const

export const CDC_FIELDS = {
  id: '_id',
  changeType: '_CHANGE_TYPE',
  changeSequenceNumber: '_CHANGE_SEQUENCE_NUMBER',
} as const

const RESERVED_ROW_FIELDS = [CDC_FIELDS.changeType, CDC_FIELDS.changeSequenceNumber] as const

type BigQueryCdcMetadata = {
  [CDC_FIELDS.id]: string
  [CDC_FIELDS.changeType]: 'UPSERT' | 'DELETE'
  /**
   * Producer ordering key, encoded as uppercase hexadecimal because BigQuery compares matching
   * primary-key changes as unsigned hexadecimal numbers.
   * @see https://cloud.google.com/bigquery/docs/change-data-capture#manage_custom_ordering
   */
  [CDC_FIELDS.changeSequenceNumber]: string
}

export type BigQueryCdcMessage = Record<string, unknown> & BigQueryCdcMetadata

export type CdcEncoder = (message: BigQueryCdcMessage) => Uint8Array | string

type CdcOperation = {
  route?: string
  topic?: string
  op: PubsubOp
  id: string
  seq: number | string
  payload: Uint8Array
}

// ─── Canonical payload codec (RP-24) ──────────────────────────────────────────

const HEX = '0123456789abcdef'

function hex(bytes: Uint8Array): string {
  let out = '0x'
  for (const byte of bytes) {
    out += HEX[byte >> 4] + HEX[byte & 0x0f]
  }

  return out
}

function reject(code: string, path: string, message: string): never {
  throw new PubsubTargetError(code, [
    `Canonical codec cannot encode the value at ${path}: ${message}`,
    'Convert it to a supported value before returning the draft.',
  ])
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (value === null || typeof value !== 'object') {
    return false
  }

  const proto = Object.getPrototypeOf(value)

  return proto === Object.prototype || proto === null
}

function assertPlainRow(data: unknown): asserts data is Record<string, unknown> {
  if (!isPlainObject(data)) {
    throw new PubsubTargetError(PUBSUB_ERROR_CODES.INVALID_CDC_ROW, [
      'A PubSub row must be a plain object so the target can add the BigQuery CDC fields.',
      'Wrap primitive, array, or binary values in an object field before returning the draft.',
    ])
  }
}

function readPlainRowId(data: Record<string, unknown>): string | undefined {
  if (!Object.hasOwn(data, CDC_FIELDS.id)) {
    return undefined
  }

  const value = data[CDC_FIELDS.id]
  if (value === undefined || value === null) {
    return undefined
  }

  if (typeof value !== 'string' || value.length === 0) {
    const description = typeof value === 'string' ? 'an empty string' : typeof value
    throw new PubsubTargetError(PUBSUB_ERROR_CODES.INVALID_CDC_ROW, [
      `A PubSub row set "${CDC_FIELDS.id}" to ${description}; a row id must be a non-empty string.`,
      `Use a non-empty string "${CDC_FIELDS.id}", or omit it to let the target derive one.`,
    ])
  }

  return value
}

// Single-slot cache for homogeneous plain objects (e.g. 16k rows sharing identical key order).
let cachedRawKeys: string[] | undefined
let cachedSortedKeys: string[] = []
let cachedQuotedKeys: string[] = []

function resolveSortedKeys(rawKeys: string[]): { sorted: string[]; quoted: string[] } {
  const prev = cachedRawKeys
  if (prev && prev.length === rawKeys.length) {
    let same = true
    for (let i = 0; i < rawKeys.length; i++) {
      if (rawKeys[i] !== prev[i]) {
        same = false
        break
      }
    }
    if (same) {
      return { sorted: cachedSortedKeys, quoted: cachedQuotedKeys }
    }
  }

  const sorted = [...rawKeys].sort()
  const quoted = sorted.map((k) => `${JSON.stringify(k)}:`)
  cachedRawKeys = rawKeys
  cachedSortedKeys = sorted
  cachedQuotedKeys = quoted
  return { sorted, quoted }
}

function encodeObject(object: Record<string, unknown>, path: string, seen: Set<object>, omitKey?: string): string {
  const { sorted, quoted } = resolveSortedKeys(Object.keys(object))
  let out = '{'
  let written = 0
  for (let i = 0; i < sorted.length; i++) {
    const key = sorted[i]!
    if (key === omitKey) continue
    const item = object[key]
    if (item === undefined) continue

    if (written > 0) out += ','
    out += quoted[i]!
    out += encodeValue(item, `${path}.${key}`, seen)
    written++
  }
  return `${out}}`
}

function encodeArray(items: unknown[], path: string, seen: Set<object>): string {
  let out = '['
  for (let i = 0; i < items.length; i++) {
    if (i > 0) out += ','

    const item = items[i]
    // JSON.stringify turns these into `null` inside arrays, which is indistinguishable
    // from a real null — and an ambiguous payload breaks "same operation ⇒ same meaning".
    if (item === undefined || typeof item === 'function' || typeof item === 'symbol') {
      reject(
        PUBSUB_ERROR_CODES.CODEC_UNSUPPORTED_VALUE,
        `${path}[${i}]`,
        `${item === undefined ? 'undefined' : typeof item} in an array would silently become null`,
      )
    }

    out += encodeValue(item, `${path}[${i}]`, seen)
  }
  return `${out}]`
}

function encodeValue(value: unknown, path: string, seen: Set<object>, omitKey?: string): string {
  switch (typeof value) {
    case 'bigint':
      // Decimal string: no precision loss, no float rounding, and JSON-portable.
      return `"${value.toString(10)}"`

    case 'number':
      if (!Number.isFinite(value)) {
        reject(
          PUBSUB_ERROR_CODES.CODEC_UNSUPPORTED_VALUE,
          path,
          `${String(value)} has no JSON spelling; encoding it as null would be indistinguishable from a real null`,
        )
      }
      if (Number.isInteger(value) && !Number.isSafeInteger(value)) {
        reject(
          PUBSUB_ERROR_CODES.CODEC_UNSUPPORTED_VALUE,
          path,
          `${String(value)} is an integer beyond Number.MAX_SAFE_INTEGER and is already imprecise — pass a bigint or a string`,
        )
      }
      // `String` gives the shortest round-trip decimal, and turns -0 into "0".
      return String(value === 0 ? 0 : value)

    case 'string':
      return JSON.stringify(value)

    case 'boolean':
      return value ? 'true' : 'false'

    case 'undefined':
      reject(PUBSUB_ERROR_CODES.CODEC_UNSUPPORTED_VALUE, path, 'undefined is not a JSON value')

    case 'function':
      reject(PUBSUB_ERROR_CODES.CODEC_UNSUPPORTED_VALUE, path, 'functions are not part of the protocol')

    case 'symbol':
      reject(PUBSUB_ERROR_CODES.CODEC_UNSUPPORTED_VALUE, path, 'symbols are not part of the protocol')
  }

  if (value === null) {
    return 'null'
  }

  const object = value as object

  if (seen.has(object)) {
    throw new PubsubTargetError(PUBSUB_ERROR_CODES.CODEC_CYCLE, [
      `Canonical codec met a cycle at ${path}.`,
      'Cyclic values cannot be encoded — break the cycle before returning the draft.',
    ])
  }

  if (object instanceof Date) {
    if (!Number.isFinite(object.getTime())) {
      reject(PUBSUB_ERROR_CODES.CODEC_UNSUPPORTED_VALUE, path, 'Invalid Date has no representation')
    }
    // RFC 3339, not unix seconds: BigQuery reads a JSON number in a TIMESTAMP column as
    // microseconds, so the former seconds encoding silently landed timestamps near 1970.
    return JSON.stringify(object.toISOString())
  }

  if (object instanceof ArrayBuffer) {
    return `"${hex(new Uint8Array(object))}"`
  }

  if (ArrayBuffer.isView(object)) {
    const view = object as ArrayBufferView
    return `"${hex(new Uint8Array(view.buffer, view.byteOffset, view.byteLength))}"`
  }

  seen.add(object)
  try {
    if (Array.isArray(object)) {
      return encodeArray(object, path, seen)
    }

    if (!isPlainObject(object)) {
      reject(
        PUBSUB_ERROR_CODES.CODEC_UNSUPPORTED_VALUE,
        path,
        `${object.constructor?.name ?? 'this value'} is not a plain object; only plain objects, arrays, byte views and Date are part of the protocol`,
      )
    }

    return encodeObject(object as Record<string, unknown>, path, seen, omitKey)
  } finally {
    seen.delete(object)
  }
}

/**
 * The normative payload encoding for object drafts (RP-24).
 *
 * Decoded chain data is not plain-JSON-safe — ABI integers decode to `bigint`, byte fields to
 * `Uint8Array` — and "same operation ⇒ same bytes" is a protocol guarantee, not an
 * implementation detail: it is what lets a consumer recognise a republished operation. So the
 * mapping is total — every input either encodes to one specific minified JSON document or
 * raises a coded error naming its path.
 */
export function canonicalJson(value: unknown): string {
  return encodeCanonical(value)
}

function encodeCanonical(value: unknown, omitKey?: string): string {
  return encodeValueFast(value, 0, omitKey) ?? encodeValue(value, '$', new Set(), omitKey)
}

/** Deeper values, which include every cycle, are left to `encodeValue`. */
const FAST_ENCODE_MAX_DEPTH = 32

/**
 * `encodeValue` without the error path and the cycle set, which cost an allocation per field.
 * Returns `undefined` for anything `encodeValue` rejects or that is nested too deep, so that
 * `encodeValue` then reports the error with its path.
 */
function encodeValueFast(value: unknown, depth: number, omitKey?: string): string | undefined {
  switch (typeof value) {
    case 'string':
      return JSON.stringify(value)

    case 'number':
      if (!Number.isFinite(value) || (Number.isInteger(value) && !Number.isSafeInteger(value))) return undefined

      return String(value === 0 ? 0 : value)

    case 'boolean':
      return value ? 'true' : 'false'

    case 'bigint':
      return `"${value.toString(10)}"`

    case 'object':
      break

    default:
      return undefined
  }

  if (value === null) return 'null'
  if (depth >= FAST_ENCODE_MAX_DEPTH) return undefined

  if (Array.isArray(value)) {
    let out = '['
    for (let i = 0; i < value.length; i++) {
      const item = encodeValueFast(value[i], depth + 1)
      if (item === undefined) return undefined

      if (i > 0) out += ','
      out += item
    }

    return `${out}]`
  }

  if (value instanceof Date) {
    return Number.isFinite(value.getTime()) ? JSON.stringify(value.toISOString()) : undefined
  }

  if (value instanceof ArrayBuffer) {
    return `"${hex(new Uint8Array(value))}"`
  }

  if (ArrayBuffer.isView(value)) {
    return `"${hex(new Uint8Array(value.buffer, value.byteOffset, value.byteLength))}"`
  }

  if (!isPlainObject(value)) return undefined

  const { sorted, quoted } = resolveSortedKeys(Object.keys(value))
  let out = '{'
  let written = 0
  for (let i = 0; i < sorted.length; i++) {
    const key = sorted[i]!
    if (key === omitKey) continue

    const raw = value[key]
    if (raw === undefined) continue

    const item = encodeValueFast(raw, depth + 1)
    if (item === undefined) return undefined

    if (written > 0) out += ','
    out += quoted[i]!
    out += item
    written++
  }

  return `${out}}`
}

const encoder = new TextEncoder()

export function toBytes(value: Uint8Array | string): Uint8Array {
  return typeof value === 'string' ? encoder.encode(value) : value
}

/** Read an optional user-supplied row id before the row is stored without CDC metadata. */
export function readRowId(data: unknown): string | undefined {
  assertPlainRow(data)

  return readPlainRowId(data)
}

/**
 * Store a route row in a transport-neutral canonical form. The durable state keeps these
 * bytes without CDC metadata so a fork can rebuild an operation with a fresh sequence number.
 */
export function encodeRow(data: unknown): Uint8Array {
  assertPlainRow(data)
  readPlainRowId(data)

  for (const field of RESERVED_ROW_FIELDS) {
    if (Object.hasOwn(data, field)) {
      throw new PubsubTargetError(PUBSUB_ERROR_CODES.INVALID_CDC_ROW, [
        `A PubSub row set reserved field "${field}".`,
        'The target owns the change type and change sequence number.',
      ])
    }
  }

  return toBytes(encodeCanonical(data, CDC_FIELDS.id))
}

const decoder = new TextDecoder()

function decodeRow(data: Uint8Array): Record<string, unknown> {
  return JSON.parse(decoder.decode(data)) as Record<string, unknown>
}

export function changeSequenceNumber(seq: number | string, context: { route?: string; topic?: string } = {}): string {
  if (typeof seq === 'number' && Number.isSafeInteger(seq) && seq >= 0) {
    return seq.toString(16).toUpperCase()
  }

  const value = BigInt(seq)
  if (value < 0n || value > BigInt(MAX_SEQUENCE_VALUE)) {
    const where = context.route && context.topic ? ` for route "${context.route}" (topic "${context.topic}")` : ''
    throw new PubsubTargetError(PUBSUB_ERROR_CODES.SEQUENCE_EXHAUSTED, [
      `Sequence ${String(seq)}${where} is outside the supported range 0…${MAX_SEQUENCE_VALUE}.`,
      'Start a new feed with a fresh namespace and state before publishing more operations.',
    ])
  }

  // BigQuery compares this CDC ordering key as an unsigned hexadecimal number:
  // https://cloud.google.com/bigquery/docs/change-data-capture#manage_custom_ordering
  return value.toString(16).toUpperCase()
}

function buildCdcMetadata(operation: CdcOperation): BigQueryCdcMetadata {
  return {
    [CDC_FIELDS.id]: operation.id,
    [CDC_FIELDS.changeType]: operation.op === 'upsert' ? 'UPSERT' : 'DELETE',
    [CDC_FIELDS.changeSequenceNumber]: changeSequenceNumber(operation.seq, operation),
  }
}

export function buildCdcMessage(operation: CdcOperation): BigQueryCdcMessage {
  const row = decodeRow(operation.payload)

  return {
    ...row,
    ...buildCdcMetadata(operation),
  }
}

// The metadata without its two variable values: `""` for the id and `0` for the sequence.
// UPSERT and DELETE have the same length.
const BASE_CDC_METADATA_BYTES =
  canonicalJson(buildCdcMetadata({ op: 'upsert', id: '', seq: 0, payload: new Uint8Array() })).length - 3

/** Exact canonical JSON byte length without decoding and re-encoding the stored row. */
export function canonicalCdcMessageBytes(operation: CdcOperation): number {
  const seqHexLen = changeSequenceNumber(operation.seq, operation).length
  const idBytes = utf8Length(JSON.stringify(operation.id))
  const metadataBytes = BASE_CDC_METADATA_BYTES + seqHexLen + idBytes
  const separatorBytes = operation.payload.byteLength > 2 ? 1 : 0

  return operation.payload.byteLength + metadataBytes - 2 + separatorBytes
}

const MAX_SEQUENCE_HEX_LENGTH = MAX_SEQUENCE_VALUE.toString(16).length

/** At most six bytes per UTF-16 code unit (a `\uXXXX` escape), plus the two quotes. */
const maxJsonStringBytes = (value: string) => 6 * value.length + 2

/**
 * An upper bound of `canonicalCdcMessageBytes` for every sequence number, from lengths alone.
 * Cheaper than the exact size, and enough to prove that a small row fits.
 */
export function maxCanonicalCdcMessageBytes(operation: { id: string; payload: Uint8Array }): number {
  const metadataBytes = BASE_CDC_METADATA_BYTES + MAX_SEQUENCE_HEX_LENGTH + maxJsonStringBytes(operation.id)

  return operation.payload.byteLength + metadataBytes - 1
}

const OPEN_BRACE = 0x7b // '{'
const CLOSE_BRACE = 0x7d // '}'
const DOUBLE_QUOTE = 0x22 // '"'
const COMMA = 0x2c // ','
const UNDERSCORE = 0x5f // '_'

/**
 * Puts the CDC fields in front of the stored canonical row without a decode. Valid only when all
 * keys sort after the CDC fields, that is, when the first byte of the first key is above `_`.
 */
function spliceCanonicalCdcMessage(operation: CdcOperation): Uint8Array | undefined {
  const payload = operation.payload
  const isEmptyRow = payload.byteLength === 2 && payload[0] === OPEN_BRACE && payload[1] === CLOSE_BRACE
  const firstKeySortsAfterMetadata =
    payload.byteLength > 2 && payload[0] === OPEN_BRACE && payload[1] === DOUBLE_QUOTE && payload[2]! > UNDERSCORE

  if (!isEmptyRow && !firstKeySortsAfterMetadata) {
    return undefined
  }

  const head = cdcMetadataHead(operation)
  if (isEmptyRow) {
    return toBytes(`${head}}`)
  }

  const headBytes = utf8Length(head)
  const message = new Uint8Array(headBytes + payload.byteLength)
  encoder.encodeInto(head, message)
  message[headBytes] = COMMA
  message.set(payload.subarray(1), headBytes + 1)

  return message
}

/** The canonical JSON of the CDC fields, which sort in this order, without the closing brace. */
function cdcMetadataHead(operation: CdcOperation): string {
  const sequence = changeSequenceNumber(operation.seq, operation)
  const changeType = operation.op === 'upsert' ? 'UPSERT' : 'DELETE'

  return (
    `{"${CDC_FIELDS.changeSequenceNumber}":"${sequence}","${CDC_FIELDS.changeType}":"${changeType}",` +
    `"${CDC_FIELDS.id}":${JSON.stringify(operation.id)}`
  )
}

export function encodeCdcMessage(operation: CdcOperation, encode?: CdcEncoder): Uint8Array {
  if (!encode) {
    const spliced = spliceCanonicalCdcMessage(operation)
    if (spliced) {
      return spliced
    }
  }

  const message = buildCdcMessage(operation)

  return toBytes(encode ? encode(message) : canonicalJson(message))
}

// ─── Wire attributes ──────────────────────────────────────────────────────────

export type WireOperation = {
  topic: string
  op: PubsubOp
  id: string
  seq: number
  /** Empty when PubSub message ordering is disabled. */
  orderingKey: string
  attributes: Record<string, string>
  payload: Uint8Array
}

/**
 * Build business filter attributes plus the source's finalized head and the optional Dataflow
 * deduplication id. Row identity, operation, and version are fields in the BigQuery CDC payload.
 *
 * `constant` is the producer's topic-wide attribute set.
 */
export function buildAttributes(
  operation: Omit<WireOperation, 'seq'> & { seq: number | string },
  options: {
    namespace: string
    uidAttribute?: boolean
    constant?: Record<string, string>
    /** The source's finalized head, or `undefined` on a dataset that reports none. */
    finalized?: number
  },
): Record<string, string> {
  const attributes: Record<string, string> = { ...options.constant, ...operation.attributes }

  // The one input a stateful consumer cannot derive from the rows. It rides an attribute
  // because the body is the table's row, and every message because it is read by taking the
  // maximum — which makes a duplicate, a reordering and a skipped value all cost nothing.
  if (options.finalized !== undefined) {
    attributes['_finalized'] = String(options.finalized)
  }

  if (options.uidAttribute) {
    // Fully qualified so independently configured producers cannot collide even if they reuse
    // a sequence number under different topics or keys.
    attributes['_uid'] = uidValue(operation, options.namespace)
  }

  return attributes
}

const utf8Length = (value: string) =>
  typeof Buffer === 'function' ? Buffer.byteLength(value, 'utf8') : encoder.encode(value).length

// The last `_uid` tuple without its sequence. Consecutive operations usually share all three values.
let uidPrefixNamespace: string | undefined
let uidPrefixTopic: string | undefined
let uidPrefixOrderingKey: string | undefined
let uidPrefix = ''

/** The `_uid` value for an operation: a canonical tuple that cannot collide at field boundaries. */
export function uidValue(
  operation: { topic: string; orderingKey: string; seq: number | string },
  namespace: string,
): string {
  if (
    namespace !== uidPrefixNamespace ||
    operation.topic !== uidPrefixTopic ||
    operation.orderingKey !== uidPrefixOrderingKey
  ) {
    uidPrefix = JSON.stringify([namespace, operation.topic, operation.orderingKey]).slice(0, -1)
    uidPrefixNamespace = namespace
    uidPrefixTopic = operation.topic
    uidPrefixOrderingKey = operation.orderingKey
  }

  // The decimal form of a number needs no JSON escaping.
  const sequence = typeof operation.seq === 'number' ? `"${operation.seq}"` : JSON.stringify(operation.seq)

  return `${uidPrefix},${sequence}]`
}

/**
 * Everything the service checks that the user-attribute pass does not: `_uid` and the ordering
 * key. Run BEFORE the batch commits — PubSub rejects an oversized value at publish time, and
 * by then the operation is durable, so its
 * partition would fail identically on every restart with no way to make progress.
 */
export function assertWireLimits(
  message: { orderingKey: string; uidNamespace?: string },
  context: { topic: string; route: string },
): void {
  const where = `route "${context.route}" (topic "${context.topic}")`

  if (message.orderingKey) {
    const bytes = utf8Length(message.orderingKey)
    if (bytes > PUBSUB_LIMITS.maxOrderingKeyBytes) {
      throw new PubsubTargetError(PUBSUB_ERROR_CODES.ATTRIBUTE_BUDGET, [
        `The ordering key produced by ${where} is ${bytes} bytes; PubSub allows ${PUBSUB_LIMITS.maxOrderingKeyBytes}.`,
      ])
    }
  }

  if (message.uidNamespace !== undefined) {
    // The sequence is assigned in the commit transaction, so bound it by its widest decimal form.
    const bytes = utf8Length(
      uidValue(
        { topic: context.topic, orderingKey: message.orderingKey, seq: MAX_SEQUENCE_VALUE },
        message.uidNamespace,
      ),
    )
    if (bytes > PUBSUB_LIMITS.maxAttributeValueBytes) {
      throw new PubsubTargetError(PUBSUB_ERROR_CODES.ATTRIBUTE_BUDGET, [
        `The \`_uid\` attribute for ${where} would be up to ${bytes} bytes; PubSub allows ` +
          `${PUBSUB_LIMITS.maxAttributeValueBytes}.`,
        'Shorten the namespace, the topic name, or the ordering key — `_uid` identifies all three.',
      ])
    }
  }
}

/**
 * Reject user attributes that collide with the protocol's namespace or blow PubSub's
 * per-message budget, with a coded error naming the attribute — the client's own reject is
 * a generic INVALID_ARGUMENT far from the route that caused it.
 */
export function validateUserAttributes(
  attributes: Record<string, string> | undefined,
  context: { topic: string; route: string; protocolAttributes: number },
): void {
  if (!attributes) return

  const budget = PUBSUB_LIMITS.maxAttributes - context.protocolAttributes
  const names = Object.keys(attributes)

  if (names.length > budget) {
    throw new PubsubTargetError(PUBSUB_ERROR_CODES.ATTRIBUTE_BUDGET, [
      `Route "${context.route}" produced ${names.length} user attributes for topic "${context.topic}", ` +
        `but only ${budget} fit beside ${context.protocolAttributes} protocol attribute(s) ` +
        `(PubSub allows ${PUBSUB_LIMITS.maxAttributes} per message).`,
    ])
  }

  for (const name of names) {
    if (name.startsWith('_')) {
      throw new PubsubTargetError(PUBSUB_ERROR_CODES.RESERVED_ATTRIBUTE, [
        `Attribute "${name}" on route "${context.route}" starts with "_", which is the protocol's ` +
          `reserved namespace (${PROTOCOL_ATTRIBUTES.join(', ')}).`,
        'Business names without the underscore — including `id` and `op` — are free to use.',
      ])
    }

    if (name.toLowerCase().startsWith('goog')) {
      throw new PubsubTargetError(PUBSUB_ERROR_CODES.RESERVED_ATTRIBUTE, [
        `Attribute "${name}" on route "${context.route}" starts with "goog", which Google Cloud reserves.`,
      ])
    }

    const keyBytes = utf8Length(name)
    if (keyBytes > PUBSUB_LIMITS.maxAttributeKeyBytes) {
      throw new PubsubTargetError(PUBSUB_ERROR_CODES.ATTRIBUTE_BUDGET, [
        `Attribute key "${name.slice(0, 32)}…" on route "${context.route}" is ${keyBytes} bytes; ` +
          `PubSub allows ${PUBSUB_LIMITS.maxAttributeKeyBytes}.`,
      ])
    }

    const value = attributes[name]
    if (typeof value !== 'string') {
      throw new PubsubTargetError(PUBSUB_ERROR_CODES.ATTRIBUTE_BUDGET, [
        `Attribute "${name}" on route "${context.route}" is ${typeof value}; PubSub attributes are strings. ` +
          'Format the value in `map` — filters compare strings, not numbers.',
      ])
    }

    const valueBytes = utf8Length(value)
    if (valueBytes > PUBSUB_LIMITS.maxAttributeValueBytes) {
      throw new PubsubTargetError(PUBSUB_ERROR_CODES.ATTRIBUTE_BUDGET, [
        `Attribute "${name}" on route "${context.route}" carries a ${valueBytes}-byte value; ` +
          `PubSub allows ${PUBSUB_LIMITS.maxAttributeValueBytes}.`,
      ])
    }
  }
}

function varintBytes(value: number): number {
  let bytes = 1
  let remaining = value

  while (remaining >= 128) {
    bytes++
    remaining = Math.floor(remaining / 128)
  }

  return bytes
}

/** One protobuf length-delimited field; every PublishRequest field used here has a one-byte tag. */
const lengthDelimitedFieldBytes = (valueBytes: number) => 1 + varintBytes(valueBytes) + valueBytes

function serializedMessageBytes(message: {
  payloadBytes: number
  attributes: Record<string, string>
  orderingKey: string
}): number {
  let bytes = lengthDelimitedFieldBytes(message.payloadBytes)

  for (const [key, value] of Object.entries(message.attributes)) {
    const entryBytes = lengthDelimitedFieldBytes(utf8Length(key)) + lengthDelimitedFieldBytes(utf8Length(value))
    bytes += lengthDelimitedFieldBytes(entryBytes)
  }

  if (message.orderingKey) {
    bytes += lengthDelimitedFieldBytes(utf8Length(message.orderingKey))
  }

  return bytes
}

/**
 * Bound both PubSub size limits before commit: the data field and the complete single-message
 * PublishRequest, including filter attributes and protobuf framing. The Node client keeps
 * multi-message batches below the service request limit separately.
 */
export function assertPublishRequestSize(
  message: { topic: string; orderingKey: string; attributes: Record<string, string>; payloadBytes: number },
  context: { route: string },
): void {
  if (message.payloadBytes > PUBSUB_LIMITS.maxMessageBytes) {
    throw new PubsubTargetError(PUBSUB_ERROR_CODES.MESSAGE_TOO_LARGE, [
      `Route "${context.route}" produced a ${message.payloadBytes}-byte payload for topic ` +
        `"${message.topic}"; PubSub allows ${PUBSUB_LIMITS.maxMessageBytes} bytes in the data field.`,
      'Split the row, or compress it with a custom `encode`.',
    ])
  }

  const messageBytes = serializedMessageBytes(message)
  const topicBytes = Math.max(utf8Length(message.topic), MAX_TOPIC_RESOURCE_BYTES)
  const requestBytes = lengthDelimitedFieldBytes(topicBytes) + lengthDelimitedFieldBytes(messageBytes)

  if (requestBytes <= PUBSUB_LIMITS.maxPublishRequestBytes) return

  throw new PubsubTargetError(PUBSUB_ERROR_CODES.MESSAGE_TOO_LARGE, [
    `Route "${context.route}" could produce a ${requestBytes}-byte single-message publish request for topic ` +
      `"${message.topic}"; PubSub allows ${PUBSUB_LIMITS.maxPublishRequestBytes} bytes in the complete request.`,
    'Split the row, shorten its attributes, or compress it with a custom `encode`.',
  ])
}

const MAX_ATTRIBUTE_ENTRY_BYTES = lengthDelimitedFieldBytes(
  lengthDelimitedFieldBytes(PUBSUB_LIMITS.maxAttributeKeyBytes) +
    lengthDelimitedFieldBytes(PUBSUB_LIMITS.maxAttributeValueBytes),
)

const MAX_ATTRIBUTES_AND_ORDERING_KEY_BYTES =
  PUBSUB_LIMITS.maxAttributes * MAX_ATTRIBUTE_ENTRY_BYTES + lengthDelimitedFieldBytes(PUBSUB_LIMITS.maxOrderingKeyBytes)

/** The tag and length prefix of a field whose value is shorter than 2^28 bytes. */
const MAX_FIELD_PREFIX_BYTES = 5

/**
 * The largest payload, in bytes, that `assertPublishRequestSize` accepts on `topic` with any
 * attributes and ordering key that pass `validateUserAttributes` and `assertWireLimits`. A caller
 * can skip the full check, and the attributes it needs, for a payload of at most this size.
 */
export function payloadBytesThatAlwaysFit(topic: string): number {
  const topicFieldBytes = lengthDelimitedFieldBytes(Math.max(utf8Length(topic), MAX_TOPIC_RESOURCE_BYTES))
  const messageAndDataPrefixBytes = 2 * MAX_FIELD_PREFIX_BYTES

  return (
    PUBSUB_LIMITS.maxPublishRequestBytes -
    topicFieldBytes -
    messageAndDataPrefixBytes -
    MAX_ATTRIBUTES_AND_ORDERING_KEY_BYTES
  )
}
