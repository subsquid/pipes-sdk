import { PubsubOp } from './protocol.js'
import { OutboxRow, PendingOperation } from './pubsub-state.js'
import { asBlob } from './sqlite-state-file.js'

/** Compresses the chunks that `ChunkedSqlitePubsubState` stores. */
export type PayloadCodec = {
  /**
   * Stored with every chunk and used to find the codec that reads the chunk back. Keep it the
   * same for as long as a state file holds chunks written under it. `raw` is reserved for
   * `rawPayloadCodec` (E2432).
   */
  readonly name: string
  /** Compresses one complete encoded chunk, which holds many rows. */
  compress(data: Uint8Array): Uint8Array
  /** Restores the exact bytes of a chunk. The state can keep views into the result, so do not reuse its buffer. */
  decompress(data: Uint8Array): Uint8Array
}

/** Stores chunks as they are, without compression. The default codec. */
export const rawPayloadCodec: PayloadCodec = {
  name: 'raw',
  compress: (data) => data,
  decompress: (data) => data,
}

/**
 * One operation in a chunk: the row to publish and the block it belongs to. In a manifest chunk
 * it also carries the route's inverse, which a fork publishes in place of a delete.
 */
export type ChunkRow = OutboxRow & {
  blockNumber: number
  inverse?: PendingOperation['inverse']
}

type RowFields = [
  route: string,
  topic: string,
  orderingKey: string,
  seq: number,
  blockNumber: number,
  op: PubsubOp,
  id: string,
  attributes: Record<string, string>,
  inverseOp: 'upsert' | 'delete' | null,
]

const LENGTH_BYTES = 4
const FRAMES_PER_ROW = 3
const NO_BYTES = new Uint8Array()

function encodeFields(row: ChunkRow): Buffer {
  const tuple: RowFields = [
    row.route,
    row.topic,
    row.orderingKey,
    row.seq,
    row.blockNumber,
    row.op,
    row.id,
    row.attributes,
    row.inverse?.op ?? null,
  ]

  return Buffer.from(JSON.stringify(tuple), 'utf8')
}

function encodedSize(row: ChunkRow, fields: Buffer): number {
  const framing = FRAMES_PER_ROW * LENGTH_BYTES

  return framing + fields.byteLength + row.payload.byteLength + (row.inverse?.payload.byteLength ?? 0)
}

/**
 * Packs rows into chunks of at most `maxBytes` each, in order. A row that is larger than that by
 * itself gets its own chunk.
 */
export function* encodeChunks(
  rows: readonly ChunkRow[],
  maxBytes: number,
): Generator<{ rows: readonly ChunkRow[]; bytes: Buffer }> {
  let start = 0
  let size = 0
  let fields: Buffer[] = []

  for (let i = 0; i < rows.length; i++) {
    const rowFields = encodeFields(rows[i])
    const rowSize = encodedSize(rows[i], rowFields)

    if (i > start && size + rowSize > maxBytes) {
      const part = rows.slice(start, i)
      yield { rows: part, bytes: packRows(part, fields, size) }

      start = i
      size = 0
      fields = []
    }

    fields.push(rowFields)
    size += rowSize
  }

  if (start < rows.length) {
    const part = rows.slice(start)
    yield { rows: part, bytes: packRows(part, fields, size) }
  }
}

/**
 * Packs rows into one buffer. The buffer is a list of frames, each a 4-byte little-endian length
 * followed by that many bytes. A row takes three frames: its fields as JSON, its payload, and
 * the payload of its inverse (empty when it has none). Payloads are stored as raw bytes.
 */
function packRows(rows: readonly ChunkRow[], fields: readonly Buffer[], size: number): Buffer {
  const chunk = Buffer.alloc(size)
  let offset = 0
  const writeFrame = (bytes: Uint8Array) => {
    offset = chunk.writeUInt32LE(bytes.byteLength, offset)
    chunk.set(bytes, offset)
    offset += bytes.byteLength
  }

  for (let i = 0; i < rows.length; i++) {
    writeFrame(fields[i])
    writeFrame(rows[i].payload)
    writeFrame(rows[i].inverse?.payload ?? NO_BYTES)
  }

  return chunk
}

/** Reads the rows of a chunk. The payloads are views into `chunk`, not copies. */
export function decodeChunk(chunk: Uint8Array): ChunkRow[] {
  const view = asBlob(chunk)
  let offset = 0
  const readFrame = (): Buffer => {
    const end = offset + LENGTH_BYTES + view.readUInt32LE(offset)
    if (end > view.byteLength) {
      throw new RangeError(`A state chunk of ${view.byteLength} bytes ends inside a frame that runs to byte ${end}.`)
    }

    const frame = view.subarray(offset + LENGTH_BYTES, end)
    offset = end

    return frame
  }

  const rows: ChunkRow[] = []
  while (offset < view.byteLength) {
    const [route, topic, orderingKey, seq, blockNumber, op, id, attributes, inverseOp] = JSON.parse(
      readFrame().toString('utf8'),
    ) as RowFields
    const payload = readFrame()
    const inversePayload = readFrame()

    const row: ChunkRow = { rowId: seq, route, topic, op, id, orderingKey, seq, attributes, payload, blockNumber }
    if (inverseOp !== null) {
      row.inverse = { op: inverseOp, payload: inversePayload }
    }
    rows.push(row)
  }

  return rows
}
