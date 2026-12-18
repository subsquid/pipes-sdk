import {
  BlockCursor,
  CursorKey,
  Logger,
  RollbackRecord,
  TargetState,
  normalizeFinalized,
  resolveForkCursor,
} from '~/core/index.js'
import { SqliteOptions, SqliteSync, isStorageFailure, loadSqlite, rollbackQuietly } from '~/drivers/sqlite/sqlite.js'

import { PUBSUB_ERROR_CODES, PubsubTargetError } from './errors.js'
import { MAX_SEQUENCE_VALUE, PubsubOp } from './protocol.js'
import {
  CommitInput,
  INTERNAL_DRIVER,
  OutboxRow,
  PendingOperation,
  PubsubState,
  SqlitePubsubTuning,
} from './pubsub-state.js'

export const CHUNKED_SCHEMA_VERSION = 'chunked-1'

const META_SEQUENCE = 'sequence'
const META_CURSOR_KEY = 'cursor_key'
const META_FOLDED_THROUGH = 'folded_through'
const META_SCHEMA_VERSION = 'schema_version'
const META_CODEC = 'codec'

const DEFAULT_PAGE_SIZE = 32_768
const DEFAULT_CACHE_SIZE_KIB = 65_536
const DEFAULT_WAL_AUTOCHECKPOINT = 2000

const ROLLED_BACK = {
  schema: 'The state file is unchanged.',
  commit: 'The batch was rolled back and nothing was published.',
  confirm:
    'The batch was already published — only its outbox acknowledgement was rolled back, so those ' +
    'rows stay queued and will be delivered again.',
  fork: 'The fork compensation was rolled back, so the state still describes the pre-fork chain.',
} as const

/** Pluggable chunk compression codec for `ChunkedSqlitePubsubState`. */
export type PayloadCodec = {
  readonly name: string
  compress(data: Uint8Array): Uint8Array
  decompress(data: Uint8Array): Uint8Array
}

/** Uncompressed pass-through codec (zero runtime requirements; default when no codec is passed). */
export const rawPayloadCodec: PayloadCodec = {
  name: 'raw',
  compress: (data) => data,
  decompress: (data) => data,
}

export type ChunkedSqlitePubsubStateOptions = {
  path: string
  /** Cursor key override; defaults to the pipe id once `open` binds it (ADR-2). */
  id?: string
  /**
   * Optional compression codec for outbox and event-manifest chunks (e.g. Node 22 `zlib.zstdCompressSync`,
   * `lz4`, or `deflate`). Defaults to `rawPayloadCodec` so the SDK stays runtime- and dependency-agnostic.
   */
  codec?: PayloadCodec
  /** Optional SQLite PRAGMA overrides (WAL, synchronous=FULL, locking_mode=EXCLUSIVE stay invariants). */
  sqlite?: SqlitePubsubTuning
  /** @internal */
  [INTERNAL_DRIVER]?: (options: SqliteOptions) => Promise<SqliteSync>
}

type OutboxChunkRow = {
  chunk_id: number
  first_row_id: number
  last_row_id: number
  row_count: number
  confirmed_to: number
  codec: string
  payload: Uint8Array | Buffer
}

type ManifestChunkRow = {
  chunk_id: number
  min_block: number
  max_block: number
  row_count: number
  codec: string
  payload: Uint8Array | Buffer
}

type EventManifestEntry = {
  route: string
  topic: string
  orderingKey: string
  seq: number
  blockNumber: number
  op: PubsubOp
  id: string
  attributes: Record<string, string>
  payload: Uint8Array
  inverse?: { op: 'upsert' | 'delete'; payload: Uint8Array }
}

function canonicalAttributes(attributes: Record<string, string>): Record<string, string> {
  const sorted: Record<string, string> = {}
  for (const key of Object.keys(attributes).sort()) {
    const val = attributes[key]
    if (val !== undefined) sorted[key] = val
  }
  return sorted
}

function asBlob(value: Uint8Array): Buffer {
  return Buffer.from(value.buffer, value.byteOffset, value.byteLength)
}

function isLockError(e: unknown): boolean {
  const message = e instanceof Error ? e.message : String(e)
  return /database is locked|SQLITE_BUSY/i.test(message)
}

function lockedError(path: string, cause: unknown): PubsubTargetError {
  return new PubsubTargetError(PUBSUB_ERROR_CODES.STATE_LOCKED, [
    `Another process holds the PubSub state file "${path}".`,
    'Exactly one producer may own a state file: it is the authoritative sequencer for every id it ' +
      'publishes, and a second writer would hand consumers sequence numbers they have already seen.',
    cause instanceof Error ? cause.message : String(cause),
  ])
}

const identityKey = (topic: string, orderingKey: string, id: string) => JSON.stringify([topic, orderingKey, id])

// ─── Binary chunk framing (lossless Uint8Array payloads, zero base64 overhead) ──

function encodeOutboxChunk(rows: OutboxRow[]): Buffer {
  const metaBuffers = new Array<Buffer>(rows.length)
  let totalBytes = 4
  for (let i = 0; i < rows.length; i++) {
    const r = rows[i]!
    const meta = Buffer.from(
      JSON.stringify([r.rowId, r.route, r.topic, r.op, r.id, r.orderingKey, r.seq, r.attributes]),
      'utf8',
    )
    metaBuffers[i] = meta
    totalBytes += 8 + meta.byteLength + r.payload.byteLength
  }

  const out = Buffer.allocUnsafe(totalBytes)
  out.writeUInt32LE(rows.length, 0)
  let offset = 4
  for (let i = 0; i < rows.length; i++) {
    const meta = metaBuffers[i]!
    const payload = rows[i]!.payload
    out.writeUInt32LE(meta.byteLength, offset)
    offset += 4
    meta.copy(out, offset)
    offset += meta.byteLength
    out.writeUInt32LE(payload.byteLength, offset)
    offset += 4
    out.set(payload, offset)
    offset += payload.byteLength
  }
  return out
}

function decodeOutboxChunk(buf: Uint8Array): OutboxRow[] {
  const view = Buffer.from(buf.buffer, buf.byteOffset, buf.byteLength)
  const count = view.readUInt32LE(0)
  const rows = new Array<OutboxRow>(count)
  let offset = 4
  for (let i = 0; i < count; i++) {
    const metaLen = view.readUInt32LE(offset)
    offset += 4
    const [rowId, route, topic, op, id, orderingKey, seq, attributes] = JSON.parse(
      view.toString('utf8', offset, offset + metaLen),
    ) as [number, string, string, PubsubOp, string, string, number, Record<string, string>]
    offset += metaLen
    const payloadLen = view.readUInt32LE(offset)
    offset += 4
    const payload = Uint8Array.from(view.subarray(offset, offset + payloadLen))
    offset += payloadLen
    rows[i] = { rowId, route, topic, op, id, orderingKey, seq, attributes, payload }
  }
  return rows
}

function encodeManifestChunk(entries: EventManifestEntry[]): Buffer {
  const metaBuffers = new Array<Buffer>(entries.length)
  let totalBytes = 4
  for (let i = 0; i < entries.length; i++) {
    const e = entries[i]!
    const meta = Buffer.from(
      JSON.stringify([
        e.route,
        e.topic,
        e.orderingKey,
        e.seq,
        e.blockNumber,
        e.op,
        e.id,
        e.attributes,
        e.inverse?.op ?? null,
      ]),
      'utf8',
    )
    metaBuffers[i] = meta
    totalBytes += 12 + meta.byteLength + e.payload.byteLength + (e.inverse?.payload.byteLength ?? 0)
  }

  const out = Buffer.allocUnsafe(totalBytes)
  out.writeUInt32LE(entries.length, 0)
  let offset = 4
  for (let i = 0; i < entries.length; i++) {
    const meta = metaBuffers[i]!
    const e = entries[i]!
    out.writeUInt32LE(meta.byteLength, offset)
    offset += 4
    meta.copy(out, offset)
    offset += meta.byteLength
    out.writeUInt32LE(e.payload.byteLength, offset)
    offset += 4
    out.set(e.payload, offset)
    offset += e.payload.byteLength
    const invPayload = e.inverse?.payload
    const invLen = invPayload?.byteLength ?? 0
    out.writeUInt32LE(invLen, offset)
    offset += 4
    if (invPayload && invLen > 0) {
      out.set(invPayload, offset)
      offset += invLen
    }
  }
  return out
}

function decodeManifestChunk(buf: Uint8Array): EventManifestEntry[] {
  const view = Buffer.from(buf.buffer, buf.byteOffset, buf.byteLength)
  const count = view.readUInt32LE(0)
  const entries = new Array<EventManifestEntry>(count)
  let offset = 4
  for (let i = 0; i < count; i++) {
    const metaLen = view.readUInt32LE(offset)
    offset += 4
    const [route, topic, orderingKey, seq, blockNumber, op, id, attributes, inverseOp] = JSON.parse(
      view.toString('utf8', offset, offset + metaLen),
    ) as [string, string, string, number, number, PubsubOp, string, Record<string, string>, 'upsert' | 'delete' | null]
    offset += metaLen
    const payloadLen = view.readUInt32LE(offset)
    offset += 4
    const payload = Uint8Array.from(view.subarray(offset, offset + payloadLen))
    offset += payloadLen
    const invLen = view.readUInt32LE(offset)
    offset += 4
    const inverse =
      inverseOp !== null
        ? { op: inverseOp, payload: Uint8Array.from(view.subarray(offset, offset + invLen)) }
        : undefined
    offset += invLen
    entries[i] = { route, topic, orderingKey, seq, blockNumber, op, id, attributes, payload, inverse }
  }
  return entries
}

/**
 * High-throughput `PubsubState` implementation for `mode: 'event'` PubSub producers.
 *
 * Stores each batch's outbox and rollbackable event manifest as single binary-framed (and
 * optionally compressed via a user-supplied `PayloadCodec`) chunk rows, slashing SQLite WAL
 * frame counts and disk IOPS by an order of magnitude on dense event feeds while preserving
 * `PRAGMA synchronous = FULL`, `PRAGMA locking_mode = EXCLUSIVE`, partial-confirm recovery,
 * and fork compensation.
 */
export class ChunkedSqlitePubsubState implements PubsubState {
  readonly #options: ChunkedSqlitePubsubStateOptions
  readonly #key: CursorKey
  readonly #codec: PayloadCodec
  readonly #codecsByName: Map<string, PayloadCodec>
  #db?: SqliteSync
  #logger?: Logger
  #unwound = true
  #foldedThrough = -1
  #hasPendingOnDisk = false
  #hotOutbox?: { chunkId: number; firstRowId: number; lastRowId: number; rows: OutboxRow[] }

  constructor(options: ChunkedSqlitePubsubStateOptions) {
    this.#options = options
    this.#key = new CursorKey(options.id)
    this.#codec = options.codec ?? rawPayloadCodec
    this.#codecsByName = new Map<string, PayloadCodec>([
      [rawPayloadCodec.name, rawPayloadCodec],
      [this.#codec.name, this.#codec],
    ])
  }

  get cursorKey(): string {
    return this.#key.value
  }

  async open({
    cursorKey,
    logger,
    allowColdStart = true,
  }: {
    cursorKey: string
    logger: Logger
    allowColdStart?: boolean
  }): Promise<{ coldStart: boolean }> {
    this.#key.bind(cursorKey)
    this.#logger = logger

    let db: SqliteSync
    try {
      // Disable the driver's default WAL setup so page_size can be set before WAL mode on new files.
      db = await (this.#options[INTERNAL_DRIVER] ?? loadSqlite)({ path: this.#options.path, enableWAL: false })
    } catch (e) {
      if (isLockError(e)) throw lockedError(this.#options.path, e)
      throw new PubsubTargetError(PUBSUB_ERROR_CODES.STATE_UNAVAILABLE, [
        `Cannot open the PubSub state file at "${this.#options.path}": ${e instanceof Error ? e.message : String(e)}`,
        'The state is the producer’s sequencer — it must live on a persistent volume, not ephemeral container storage.',
      ])
    }

    this.#db = db

    try {
      this.#configurePragmas(db)
      this.#lock(db)
      this.#initializeSchema(db)

      const version = this.#getMetaSync(META_SCHEMA_VERSION)
      if (version && version !== CHUNKED_SCHEMA_VERSION) {
        throw new PubsubTargetError(PUBSUB_ERROR_CODES.STATE_SCHEMA_VERSION, [
          `The PubSub state at "${this.#options.path}" was written with schema version ${version}, ` +
            `this chunked state speaks ${CHUNKED_SCHEMA_VERSION}.`,
        ])
      }

      const coldStart = !version
      if (coldStart && !allowColdStart) {
        return { coldStart }
      }

      if (coldStart) {
        this.#setMetaSync(META_SCHEMA_VERSION, CHUNKED_SCHEMA_VERSION)
        this.#setMetaSync(META_SEQUENCE, '0')
        this.#setMetaSync(META_CURSOR_KEY, this.#key.value)
        this.#setMetaSync(META_CODEC, this.#codec.name)
      } else {
        this.#assertSameProducer()
        this.#foldedThrough = Number(this.#getMetaSync(META_FOLDED_THROUGH) ?? '-1')
      }

      this.#hasPendingOnDisk = Boolean(db.get('SELECT 1 FROM outbox_chunks LIMIT 1'))
      this.#hotOutbox = undefined
      return { coldStart }
    } catch (e) {
      await this.close()
      throw e
    }
  }

  #configurePragmas(db: SqliteSync): void {
    const pageSize = Math.trunc(this.#options.sqlite?.pageSize ?? DEFAULT_PAGE_SIZE)
    const cacheSizeKiB = Math.trunc(this.#options.sqlite?.cacheSizeKiB ?? DEFAULT_CACHE_SIZE_KIB)
    const walAutoCheckpoint = Math.trunc(this.#options.sqlite?.walAutoCheckpoint ?? DEFAULT_WAL_AUTOCHECKPOINT)

    try {
      db.exec(`PRAGMA page_size = ${pageSize};`)
      db.exec('PRAGMA journal_mode = WAL;')
      db.exec('PRAGMA synchronous = FULL;')
      db.exec(`PRAGMA cache_size = -${cacheSizeKiB};`)
      db.exec(`PRAGMA wal_autocheckpoint = ${walAutoCheckpoint};`)
    } catch (e) {
      if (isLockError(e)) throw lockedError(this.#options.path, e)
      throw e
    }
  }

  #lock(db: SqliteSync): void {
    try {
      db.exec('PRAGMA locking_mode = EXCLUSIVE;')
      db.exec('BEGIN IMMEDIATE')
      db.exec('COMMIT')
    } catch (e) {
      throw lockedError(this.#options.path, e)
    }
  }

  #initializeSchema(db: SqliteSync): void {
    this.#transaction('BEGIN', ROLLED_BACK.schema, () => {
      db.exec('CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT)')
      db.exec(`
        CREATE TABLE IF NOT EXISTS cursor (
          id          TEXT PRIMARY KEY,
          latest      TEXT,
          finalized   TEXT,
          updated_at  INTEGER
        )`)
      db.exec(`
        CREATE TABLE IF NOT EXISTS ledger_blocks (
          number     INTEGER PRIMARY KEY,
          hash       TEXT,
          timestamp  INTEGER
        )`)
      db.exec(`
        CREATE TABLE IF NOT EXISTS outbox_chunks (
          chunk_id     INTEGER PRIMARY KEY AUTOINCREMENT,
          first_row_id INTEGER NOT NULL,
          last_row_id  INTEGER NOT NULL,
          row_count    INTEGER NOT NULL,
          confirmed_to INTEGER NOT NULL DEFAULT 0,
          codec        TEXT    NOT NULL,
          payload      BLOB    NOT NULL
        )`)
      db.exec(`
        CREATE TABLE IF NOT EXISTS event_manifest_chunks (
          chunk_id     INTEGER PRIMARY KEY AUTOINCREMENT,
          min_block    INTEGER NOT NULL,
          max_block    INTEGER NOT NULL,
          row_count    INTEGER NOT NULL,
          codec        TEXT    NOT NULL,
          payload      BLOB    NOT NULL
        )`)
      db.exec('CREATE INDEX IF NOT EXISTS event_manifest_max_block_idx ON event_manifest_chunks (max_block)')
      db.exec('CREATE INDEX IF NOT EXISTS event_manifest_min_block_idx ON event_manifest_chunks (min_block)')
    })
  }

  #assertSameProducer(): void {
    const storedKey = this.#getMetaSync(META_CURSOR_KEY)
    if (storedKey !== undefined && storedKey !== this.#key.value) {
      throw new PubsubTargetError(PUBSUB_ERROR_CODES.STATE_IDENTITY_MISMATCH, [
        `The PubSub state at "${this.#options.path}" belongs to producer "${storedKey}", but this pipe ` +
          `binds "${this.#key.value}".`,
        'One state file per producer: its outbox, manifest and sequence counters are producer-wide, so ' +
          'adopting this one would publish another producer’s pending operations under this pipe’s identity.',
      ])
    }
    if (storedKey === undefined) this.#setMetaSync(META_CURSOR_KEY, this.#key.value)
  }

  #transaction<T>(begin: 'BEGIN' | 'BEGIN IMMEDIATE', rolledBack: string, body: () => T): T {
    const db = this.#db!
    if (!this.#unwound) {
      this.#unwound = rollbackQuietly(db)
    }

    try {
      db.exec(begin)
      const result = body()
      db.exec('COMMIT')
      return result
    } catch (e) {
      this.#unwound = rollbackQuietly(db)
      throw this.#storageError(e, rolledBack)
    }
  }

  #storageError(e: unknown, rolledBack: string): unknown {
    if (!isStorageFailure(e)) return e
    const error = new PubsubTargetError(PUBSUB_ERROR_CODES.STATE_WRITE_FAILED, [
      `The PubSub state at "${this.#options.path}" could not be written: ` +
        (e instanceof Error ? e.message : String(e)),
      `${rolledBack} The state is the producer’s sequencer — check the free space and the ` +
        'health of the volume that holds it.',
    ])
    error.cause = e
    return error
  }

  #getMetaSync(key: string): string | undefined {
    return this.#db!.get<{ value: string }>('SELECT value FROM meta WHERE key = ?', [key])?.value
  }

  #setMetaSync(key: string, value: string): void {
    this.#db!.exec(
      'INSERT INTO meta (key, value) VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value',
      [key, value],
    )
  }

  #readSeq(): number {
    return Number(this.#getMetaSync(META_SEQUENCE) ?? '0')
  }

  #nextSeq(current: number, context: { route: string; topic: string }): number {
    if (!Number.isSafeInteger(current) || current < 0 || current >= MAX_SEQUENCE_VALUE) {
      throw new PubsubTargetError(PUBSUB_ERROR_CODES.SEQUENCE_EXHAUSTED, [
        `The PubSub change sequence cannot advance past ${String(current)} for route "${context.route}" ` +
          `(topic "${context.topic}").`,
        'Start a new feed with a fresh namespace and state before publishing more operations.',
      ])
    }
    return current + 1
  }

  #compress(raw: Uint8Array): Buffer {
    return asBlob(this.#codec.compress(raw))
  }

  #decompress(codecName: string, blob: Uint8Array | Buffer): Uint8Array {
    const codec = this.#codecsByName.get(codecName)
    if (!codec) {
      throw new PubsubTargetError(PUBSUB_ERROR_CODES.STATE_SCHEMA_VERSION, [
        `The PubSub state contains a chunk compressed with unknown codec "${codecName}".`,
      ])
    }
    return codec.decompress(blob instanceof Uint8Array ? blob : new Uint8Array(blob))
  }

  async getMeta(key: string): Promise<string | undefined> {
    return this.#getMetaSync(key)
  }

  async setMeta(key: string, value: string): Promise<void> {
    this.#setMetaSync(key, value)
  }

  async getCursor(): Promise<TargetState | undefined> {
    const row = this.#db!.get<{ latest: string; finalized: string | null }>(
      'SELECT latest, finalized FROM cursor WHERE id = ?',
      [this.#key.value],
    )
    if (!row?.latest) return
    return {
      latest: JSON.parse(row.latest) as BlockCursor,
      finalized: normalizeFinalized(row.finalized ? (JSON.parse(row.finalized) as BlockCursor) : undefined) ?? null,
    }
  }

  #saveCursor(cursor: BlockCursor, finalized: BlockCursor | null): void {
    this.#db!.exec(
      `INSERT INTO cursor (id, latest, finalized, updated_at) VALUES (?, ?, ?, ?)
       ON CONFLICT (id) DO UPDATE SET latest = excluded.latest, finalized = excluded.finalized, updated_at = excluded.updated_at`,
      [this.#key.value, JSON.stringify(cursor), finalized ? JSON.stringify(finalized) : null, Date.now()],
    )
  }

  #prepareCommitPayloads(operations: PendingOperation[]) {
    let seq = this.#readSeq()
    const outboxRows = new Array<OutboxRow>(operations.length)
    const manifestEntries: EventManifestEntry[] = []
    let minBlock = Number.POSITIVE_INFINITY
    let maxBlock = Number.NEGATIVE_INFINITY
    let lastRawAttr: Record<string, string> | undefined
    let lastSortedAttr: Record<string, string> = {}

    for (let i = 0; i < operations.length; i++) {
      const op = operations[i]!
      if (op.mode !== 'event') {
        throw new Error(
          `ChunkedSqlitePubsubState supports only mode="event" routes (got mode="${op.mode}" on route "${op.route}")`,
        )
      }
      seq = this.#nextSeq(seq, op)
      if (op.attributes !== lastRawAttr) {
        lastRawAttr = op.attributes
        lastSortedAttr = canonicalAttributes(op.attributes)
      }
      outboxRows[i] = {
        rowId: seq,
        route: op.route,
        topic: op.topic,
        op: op.op,
        id: op.id,
        orderingKey: op.orderingKey,
        seq,
        attributes: lastSortedAttr,
        payload: op.payload,
      }
      if (op.rollbackable) {
        if (op.blockNumber < minBlock) minBlock = op.blockNumber
        if (op.blockNumber > maxBlock) maxBlock = op.blockNumber
        manifestEntries.push({
          route: op.route,
          topic: op.topic,
          orderingKey: op.orderingKey,
          seq,
          blockNumber: op.blockNumber,
          op: op.op,
          id: op.id,
          attributes: lastSortedAttr,
          payload: op.payload,
          inverse: op.inverse,
        })
      }
    }

    const outboxBlob = outboxRows.length > 0 ? this.#compress(encodeOutboxChunk(outboxRows)) : undefined
    const manifestBlob = manifestEntries.length > 0 ? this.#compress(encodeManifestChunk(manifestEntries)) : undefined

    return {
      outboxRows,
      outboxBlob,
      manifestBlob,
      manifestBounds: manifestEntries.length > 0 ? { minBlock, maxBlock, count: manifestEntries.length } : undefined,
      finalSeq: seq,
    }
  }

  async commit({ operations, ledger, cursor, finalized }: CommitInput): Promise<void> {
    const db = this.#db!
    const prepared = this.#prepareCommitPayloads(operations)
    const foldTo = finalized && finalized.number > this.#foldedThrough ? finalized.number : undefined
    let insertedChunkId: number | undefined

    this.#transaction('BEGIN IMMEDIATE', ROLLED_BACK.commit, () => {
      const firstRow = prepared.outboxRows[0]
      const lastRow = prepared.outboxRows[prepared.outboxRows.length - 1]
      if (prepared.outboxBlob && firstRow && lastRow) {
        const inserted = db.get<{ chunk_id: number }>(
          'INSERT INTO outbox_chunks (first_row_id, last_row_id, row_count, confirmed_to, codec, payload) VALUES (?, ?, ?, 0, ?, ?) RETURNING chunk_id',
          [firstRow.rowId, lastRow.rowId, prepared.outboxRows.length, this.#codec.name, prepared.outboxBlob],
        )
        insertedChunkId = inserted?.chunk_id
      }

      if (prepared.manifestBlob && prepared.manifestBounds) {
        db.exec(
          'INSERT INTO event_manifest_chunks (min_block, max_block, row_count, codec, payload) VALUES (?, ?, ?, ?, ?)',
          [
            prepared.manifestBounds.minBlock,
            prepared.manifestBounds.maxBlock,
            prepared.manifestBounds.count,
            this.#codec.name,
            prepared.manifestBlob,
          ],
        )
      }

      for (const block of ledger) {
        db.exec(
          `INSERT INTO ledger_blocks (number, hash, timestamp) VALUES (?, ?, ?)
           ON CONFLICT (number) DO UPDATE SET hash = excluded.hash, timestamp = excluded.timestamp`,
          [block.number, block.hash ?? null, block.timestamp ?? null],
        )
      }

      this.#saveCursor(cursor, finalized)

      if (foldTo !== undefined) {
        db.exec('DELETE FROM event_manifest_chunks WHERE max_block <= ?', [foldTo])
        db.exec('DELETE FROM ledger_blocks WHERE number <= ?', [foldTo])
        this.#setMetaSync(META_FOLDED_THROUGH, String(foldTo))
      }

      if (operations.length > 0) {
        this.#setMetaSync(META_SEQUENCE, String(prepared.finalSeq))
      }
    })

    if (foldTo !== undefined) {
      this.#foldedThrough = foldTo
    }

    const firstRow = prepared.outboxRows[0]
    const lastRow = prepared.outboxRows[prepared.outboxRows.length - 1]
    if (!this.#hasPendingOnDisk && insertedChunkId !== undefined && firstRow && lastRow) {
      this.#hotOutbox = {
        chunkId: insertedChunkId,
        firstRowId: firstRow.rowId,
        lastRowId: lastRow.rowId,
        rows: prepared.outboxRows,
      }
      this.#hasPendingOnDisk = true
    } else if (insertedChunkId !== undefined) {
      this.#hotOutbox = undefined
      this.#hasPendingOnDisk = true
    }
  }

  async pending(): Promise<OutboxRow[]> {
    if (this.#hotOutbox !== undefined) {
      return [...this.#hotOutbox.rows]
    }

    const chunks = this.#db!.all<OutboxChunkRow>(
      'SELECT chunk_id, first_row_id, last_row_id, row_count, confirmed_to, codec, payload FROM outbox_chunks ORDER BY chunk_id ASC',
    )
    if (chunks.length === 0) return []

    const result: OutboxRow[] = []
    for (const chunk of chunks) {
      const decoded = decodeOutboxChunk(this.#decompress(chunk.codec, chunk.payload))
      for (const row of decoded) {
        if (row.rowId > chunk.confirmed_to) {
          result.push(row)
        }
      }
    }
    return result
  }

  async confirm(rowIds: number[]): Promise<void> {
    if (!rowIds.length) return

    const db = this.#db!
    const hot = this.#hotOutbox
    this.#hotOutbox = undefined

    if (hot && this.#isFullContiguousChunk(rowIds, hot.firstRowId, hot.lastRowId)) {
      this.#transaction('BEGIN IMMEDIATE', ROLLED_BACK.confirm, () => {
        db.exec('DELETE FROM outbox_chunks WHERE chunk_id = ?', [hot.chunkId])
      })
      this.#hasPendingOnDisk = false
      return
    }

    const confirmed = new Set<number>(rowIds)
    this.#transaction('BEGIN IMMEDIATE', ROLLED_BACK.confirm, () => {
      const chunks = db.all<OutboxChunkRow>(
        'SELECT chunk_id, first_row_id, last_row_id, row_count, confirmed_to, codec, payload FROM outbox_chunks ORDER BY chunk_id ASC',
      )
      for (const chunk of chunks) {
        this.#confirmInChunk(chunk, confirmed)
      }
    })
    this.#hasPendingOnDisk = Boolean(db.get('SELECT 1 FROM outbox_chunks LIMIT 1'))
  }

  #isFullContiguousChunk(rowIds: number[], firstRowId: number, lastRowId: number): boolean {
    if (rowIds.length !== lastRowId - firstRowId + 1) return false
    for (let i = 0; i < rowIds.length; i++) {
      if (rowIds[i] !== firstRowId + i) return false
    }
    return true
  }

  #confirmInChunk(chunk: OutboxChunkRow, confirmed: Set<number>): void {
    const db = this.#db!
    const startId = Math.max(chunk.first_row_id, chunk.confirmed_to + 1)
    let prefixEnd = chunk.confirmed_to
    let confirmedInPrefix = 0
    let sawGap = false
    let confirmedAfterGap = false

    for (let id = startId; id <= chunk.last_row_id; id++) {
      if (confirmed.has(id)) {
        if (!sawGap) {
          prefixEnd = id
          confirmedInPrefix++
        } else {
          confirmedAfterGap = true
        }
      } else {
        sawGap = true
      }
    }

    if (!sawGap) {
      db.exec('DELETE FROM outbox_chunks WHERE chunk_id = ?', [chunk.chunk_id])
      return
    }
    if (!confirmedAfterGap) {
      if (prefixEnd > chunk.confirmed_to) {
        db.exec('UPDATE outbox_chunks SET confirmed_to = ?, row_count = ? WHERE chunk_id = ?', [
          prefixEnd,
          Math.max(0, chunk.row_count - confirmedInPrefix),
          chunk.chunk_id,
        ])
      }
      return
    }

    const remaining = decodeOutboxChunk(this.#decompress(chunk.codec, chunk.payload)).filter(
      (r) => r.rowId > chunk.confirmed_to && !confirmed.has(r.rowId),
    )
    const first = remaining[0]
    const last = remaining[remaining.length - 1]
    if (!first || !last) {
      db.exec('DELETE FROM outbox_chunks WHERE chunk_id = ?', [chunk.chunk_id])
      return
    }
    const blob = this.#compress(encodeOutboxChunk(remaining))
    db.exec(
      'UPDATE outbox_chunks SET first_row_id = ?, last_row_id = ?, row_count = ?, confirmed_to = 0, codec = ?, payload = ? WHERE chunk_id = ?',
      [first.rowId, last.rowId, remaining.length, this.#codec.name, blob, chunk.chunk_id],
    )
  }

  async stats(): Promise<{ outbox: number; manifest: number }> {
    const db = this.#db!
    const outbox = db.get<{ n: number }>('SELECT COALESCE(SUM(row_count), 0) AS n FROM outbox_chunks')?.n ?? 0
    const manifest =
      db.get<{ n: number }>('SELECT COALESCE(SUM(row_count), 0) AS n FROM event_manifest_chunks WHERE max_block > ?', [
        this.#foldedThrough,
      ])?.n ?? 0
    return { outbox, manifest }
  }

  async fork(canonicalBlocks: BlockCursor[]): Promise<BlockCursor | null> {
    const db = this.#db!
    this.#hotOutbox = undefined

    const persisted = await this.getCursor()
    const finalized = persisted?.finalized ?? undefined
    const safe = await resolveForkCursor(this.#records(finalized), canonicalBlocks)

    const rollbackTo = safe ?? finalized ?? null
    const floor = rollbackTo?.number ?? -1
    const folded = this.#foldedThrough

    this.#transaction('BEGIN IMMEDIATE', ROLLED_BACK.fork, () => {
      const compensations = this.#compensateEvents(floor, folded)
      this.#logger?.debug(
        `fork at block ${floor}: ${compensations} compensating operation(s) enqueued${safe ? '' : ' (dead-end fork)'}`,
      )

      db.exec('DELETE FROM ledger_blocks WHERE number > ?', [floor])
      if (rollbackTo) {
        this.#saveCursor(rollbackTo, finalized ?? null)
      }
    })

    this.#hasPendingOnDisk = Boolean(db.get('SELECT 1 FROM outbox_chunks LIMIT 1'))
    return safe
  }

  #collectForkCandidates(floor: number, folded: number) {
    const chunks = this.#db!.all<ManifestChunkRow>(
      'SELECT chunk_id, min_block, max_block, row_count, codec, payload FROM event_manifest_chunks WHERE max_block > ? ORDER BY chunk_id ASC',
      [folded],
    )
    const survivingIds = new Set<string>()
    const orphanedByKey = new Map<string, EventManifestEntry>()
    const straddlingChunks: { chunkId: number; survivors: EventManifestEntry[] }[] = []

    for (const chunk of chunks) {
      const entries = decodeManifestChunk(this.#decompress(chunk.codec, chunk.payload))
      const isStraddling = chunk.min_block <= floor && chunk.max_block > floor
      const chunkSurvivors: EventManifestEntry[] = []

      for (const entry of entries) {
        if (entry.blockNumber <= folded) continue
        if (entry.blockNumber <= floor) {
          survivingIds.add(identityKey(entry.topic, entry.orderingKey, entry.id))
          if (isStraddling) chunkSurvivors.push(entry)
        } else {
          orphanedByKey.set(identityKey(entry.topic, entry.orderingKey, entry.id), entry)
        }
      }

      if (isStraddling) {
        straddlingChunks.push({ chunkId: chunk.chunk_id, survivors: chunkSurvivors })
      }
    }

    return { survivingIds, orphanedByKey, straddlingChunks }
  }

  #pruneManifestChunks(floor: number, straddlingChunks: { chunkId: number; survivors: EventManifestEntry[] }[]): void {
    const db = this.#db!
    db.exec('DELETE FROM event_manifest_chunks WHERE min_block > ?', [floor])

    for (const { chunkId, survivors } of straddlingChunks) {
      if (survivors.length === 0) {
        db.exec('DELETE FROM event_manifest_chunks WHERE chunk_id = ?', [chunkId])
        continue
      }
      let minB = Number.POSITIVE_INFINITY
      let maxB = Number.NEGATIVE_INFINITY
      for (const s of survivors) {
        if (s.blockNumber < minB) minB = s.blockNumber
        if (s.blockNumber > maxB) maxB = s.blockNumber
      }
      const blob = this.#compress(encodeManifestChunk(survivors))
      db.exec(
        'UPDATE event_manifest_chunks SET min_block = ?, max_block = ?, row_count = ?, codec = ?, payload = ? WHERE chunk_id = ?',
        [minB, maxB, survivors.length, this.#codec.name, blob, chunkId],
      )
    }
  }

  #compensateEvents(floor: number, folded: number): number {
    const { survivingIds, orphanedByKey, straddlingChunks } = this.#collectForkCandidates(floor, folded)
    if (orphanedByKey.size === 0 && straddlingChunks.length === 0) return 0

    let seq = this.#readSeq()
    const compRows: OutboxRow[] = []
    for (const [key, newest] of orphanedByKey) {
      if (survivingIds.has(key)) continue
      seq = this.#nextSeq(seq, newest)
      compRows.push({
        rowId: seq,
        route: newest.route,
        topic: newest.topic,
        op: newest.inverse?.op ?? 'delete',
        id: newest.id,
        orderingKey: newest.orderingKey,
        seq,
        attributes: newest.attributes,
        payload: newest.inverse ? newest.inverse.payload : newest.payload,
      })
    }

    const firstComp = compRows[0]
    const lastComp = compRows[compRows.length - 1]
    if (firstComp && lastComp) {
      const blob = this.#compress(encodeOutboxChunk(compRows))
      this.#db!.exec(
        'INSERT INTO outbox_chunks (first_row_id, last_row_id, row_count, confirmed_to, codec, payload) VALUES (?, ?, ?, 0, ?, ?)',
        [firstComp.rowId, lastComp.rowId, compRows.length, this.#codec.name, blob],
      )
      this.#setMetaSync(META_SEQUENCE, String(seq))
    }

    this.#pruneManifestChunks(floor, straddlingChunks)
    return compRows.length
  }

  async *#records(finalized?: BlockCursor): AsyncIterable<RollbackRecord> {
    const blocks = this.#db!.all<{ number: number; hash: string | null; timestamp: number | null }>(
      'SELECT number, hash, timestamp FROM ledger_blocks WHERE number > ? ORDER BY number DESC',
      [this.#foldedThrough],
    )
    yield {
      rollbackChain: blocks.map((b) => ({
        number: b.number,
        hash: b.hash ?? undefined,
        timestamp: b.timestamp ?? undefined,
      })) as BlockCursor[],
      finalized,
    }
  }

  async close(): Promise<void> {
    this.#hotOutbox = undefined
    this.#hasPendingOnDisk = false
    this.#db?.close()
    this.#db = undefined
    this.#logger = undefined
  }
}
