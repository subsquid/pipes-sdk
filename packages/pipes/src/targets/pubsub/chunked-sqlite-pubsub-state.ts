import { BlockCursor, CursorKey, Logger, TargetState } from '~/core/index.js'
import { SqliteOptions, SqliteSync } from '~/drivers/sqlite/sqlite.js'

import { type ChunkRow, type PayloadCodec, decodeChunk, encodeChunks, rawPayloadCodec } from './chunk-format.js'
import { PUBSUB_ERROR_CODES, PubsubTargetError } from './errors.js'
import { CommitInput, INTERNAL_DRIVER, OutboxRow, PendingOperation, PubsubState } from './pubsub-state.js'
import { META_FOLDED_THROUGH, ROLLED_BACK, SqliteStateFile, asBlob, identityKey } from './sqlite-state-file.js'

export const CHUNKED_SCHEMA_VERSION = 'chunked-1'

/** Takes effect only in a state file that this open creates. */
const PAGE_SIZE_BYTES = 32_768
const CACHE_SIZE_KIB = 65_536
const WAL_AUTOCHECKPOINT_PAGES = 2000

/** SQLite refuses a table row above 1,000,000,000 bytes. The margin leaves room for a codec that expands its input. */
const MAX_CHUNK_BYTES = 64 * 1024 * 1024

/** Lets a test split chunks without writing `MAX_CHUNK_BYTES` of data. */
export const INTERNAL_MAX_CHUNK_BYTES = Symbol('pubsub.maxChunkBytes')

/** Configures the state file, the cursor key and the optional compression of a `ChunkedSqlitePubsubState`. */
export type ChunkedSqlitePubsubStateOptions = {
  /** Path of the SQLite state file. Keep it on a persistent volume: it holds the producer's sequence. */
  path: string
  /** The key of the cursor row. Default: the id of the pipe. */
  id?: string
  /**
   * Compresses the stored chunks, for example with zstd from `node:zlib`. Default: `rawPayloadCodec`,
   * which stores them uncompressed. A state file can be reopened with another codec once it holds no
   * chunk written by the earlier one; uncompressed chunks can always be read (E2431).
   */
  codec?: PayloadCodec
  /** @internal */
  [INTERNAL_DRIVER]?: (options: SqliteOptions) => Promise<SqliteSync>
  /** @internal */
  [INTERNAL_MAX_CHUNK_BYTES]?: number
}

type StoredChunk = { codec: string; payload: Uint8Array }
type OutboxChunkRange = { first_row_id: number; last_row_id: number }

/**
 * A `PubsubState` for producers whose routes are all `mode: 'event'` and whose batches hold many
 * rows. It stores the outbox rows of a batch as one row of `outbox_chunks`, and the operations a
 * fork can still roll back as one row of `event_manifest_chunks`, where `SqlitePubsubState` stores
 * one table row for each operation. A batch therefore writes fewer SQLite pages. Each of the two
 * is split at 64 MiB of encoded data, measured before compression. A single operation above that
 * size gets a row of its own.
 *
 * It keeps the guarantees of `SqlitePubsubState`: `synchronous = FULL`, the exclusive lock on the
 * file, recovery of the outbox after a crash, and fork compensation. It cannot store `materialized`
 * routes (E2430), and its file cannot be opened by `SqlitePubsubState` or the other way round (E2411).
 *
 * The state keeps the committed attributes and payloads in memory until they are confirmed, and
 * `pending()` returns the same objects. Do not change them after `commit` or `pending`.
 */
export class ChunkedSqlitePubsubState implements PubsubState {
  readonly supportedModes = ['event'] as const
  readonly #options: ChunkedSqlitePubsubStateOptions
  readonly #key: CursorKey
  readonly #codec: PayloadCodec
  readonly #codecs: Map<string, PayloadCodec>
  #file?: SqliteStateFile
  #logger?: Logger
  /** In-memory copy of META_FOLDED_THROUGH; -1 until the first fold. No chunk at or below it is kept. */
  #foldedThrough = -1
  /**
   * The rows `pending()` returns, when they are known without reading the file. It saves decoding
   * the chunk that `commit` has just written. Unknown after `open`, a fork, and a partial confirm.
   */
  #pending?: ChunkRow[]

  constructor(options: ChunkedSqlitePubsubStateOptions) {
    this.#options = options
    this.#key = new CursorKey(options.id)
    this.#codec = options.codec ?? rawPayloadCodec
    if (this.#codec.name === rawPayloadCodec.name && this.#codec !== rawPayloadCodec) {
      throw new PubsubTargetError(PUBSUB_ERROR_CODES.STATE_CODEC_NAME_RESERVED, [
        `The codec name "${rawPayloadCodec.name}" is reserved for \`rawPayloadCodec\`, which stores chunks uncompressed.`,
        'Give the custom codec another name.',
      ])
    }

    this.#codecs = new Map([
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

    // The driver must not turn on WAL mode: the page size can only be set before that.
    const file = await SqliteStateFile.open({
      path: this.#options.path,
      load: this.#options[INTERNAL_DRIVER],
      enableWAL: false,
    })
    this.#file = file

    try {
      file.pragmas([
        `PRAGMA page_size = ${PAGE_SIZE_BYTES};`,
        'PRAGMA journal_mode = WAL;',
        'PRAGMA synchronous = FULL;',
        `PRAGMA cache_size = -${CACHE_SIZE_KIB};`,
        `PRAGMA wal_autocheckpoint = ${WAL_AUTOCHECKPOINT_PAGES};`,
      ])
      file.lock()

      // Checked before any table is created, so a file of another state is refused unchanged.
      const version = file.schemaVersion()
      if (version && version !== CHUNKED_SCHEMA_VERSION) {
        throw new PubsubTargetError(PUBSUB_ERROR_CODES.STATE_SCHEMA_VERSION, [
          `The PubSub state at "${this.#options.path}" was written with schema version ${version}, ` +
            `ChunkedSqlitePubsubState reads only ${CHUNKED_SCHEMA_VERSION}.`,
        ])
      }

      this.#createTables(file)

      const coldStart = !version
      if (coldStart && !allowColdStart) {
        return { coldStart }
      }

      if (coldStart) {
        file.stamp(CHUNKED_SCHEMA_VERSION, this.#key.value)
      } else {
        file.assertSameProducer(this.#key.value)
        this.#assertStoredCodecsKnown(file)
        this.#foldedThrough = Number(file.getMeta(META_FOLDED_THROUGH) ?? '-1')
      }

      return { coldStart }
    } catch (e) {
      await this.close()

      throw e
    }
  }

  #createTables(file: SqliteStateFile): void {
    file.transaction('BEGIN', ROLLED_BACK.schema, () => {
      file.createSharedTables()
      file.db.exec(`
        CREATE TABLE IF NOT EXISTS outbox_chunks (
          first_row_id INTEGER PRIMARY KEY,
          last_row_id  INTEGER NOT NULL,
          row_count    INTEGER NOT NULL,
          codec        TEXT    NOT NULL,
          payload      BLOB    NOT NULL
        )`)
      file.db.exec(`
        CREATE TABLE IF NOT EXISTS event_manifest_chunks (
          first_seq    INTEGER PRIMARY KEY,
          max_block    INTEGER NOT NULL,
          row_count    INTEGER NOT NULL,
          codec        TEXT    NOT NULL,
          payload      BLOB    NOT NULL
        )`)
      file.db.exec('CREATE INDEX IF NOT EXISTS event_manifest_max_block_idx ON event_manifest_chunks (max_block)')
    })
  }

  /** A chunk whose codec is missing fails here, at startup, and not at the first fork that reads it. */
  #assertStoredCodecsKnown(file: SqliteStateFile): void {
    const stored = file.db.all<{ codec: string }>(
      'SELECT codec FROM outbox_chunks UNION SELECT codec FROM event_manifest_chunks',
    )
    for (const { codec } of stored) {
      this.#codecNamed(codec)
    }
  }

  #codecNamed(name: string): PayloadCodec {
    const codec = this.#codecs.get(name)
    if (!codec) {
      throw new PubsubTargetError(PUBSUB_ERROR_CODES.STATE_CODEC_UNKNOWN, [
        `The PubSub state at "${this.#options.path}" holds chunks written with the codec "${name}", ` +
          `but this state is configured with "${this.#codec.name}".`,
        'Pass the codec that wrote the chunks until none of them is left.',
      ])
    }

    return codec
  }

  /** Each chunk is encoded only when the caller asks for it, so one compressed chunk is in memory at a time. */
  *#encode(rows: ChunkRow[]): Generator<{ rows: readonly ChunkRow[]; payload: Buffer }> {
    const maxBytes = this.#options[INTERNAL_MAX_CHUNK_BYTES] ?? MAX_CHUNK_BYTES

    for (const chunk of encodeChunks(rows, maxBytes)) {
      yield { rows: chunk.rows, payload: asBlob(this.#codec.compress(chunk.bytes)) }
    }
  }

  #decode(chunk: StoredChunk): ChunkRow[] {
    return decodeChunk(this.#codecNamed(chunk.codec).decompress(chunk.payload))
  }

  async getMeta(key: string): Promise<string | undefined> {
    return this.#file!.getMeta(key)
  }

  async setMeta(key: string, value: string): Promise<void> {
    this.#file!.setMeta(key, value)
  }

  async getCursor(): Promise<TargetState | undefined> {
    return this.#file!.getCursor(this.#key.value)
  }

  /** `forkCapable` needs no handling here: `rollbackable` already says which operations to keep for a fork. */
  async commit({ operations, ledger, cursor, finalized }: CommitInput): Promise<void> {
    const file = this.#file!
    const foldTo = finalized && finalized.number > this.#foldedThrough ? finalized.number : undefined

    const outbox = file.transaction('BEGIN IMMEDIATE', ROLLED_BACK.commit, () => {
      const rows = this.#sequence(operations)

      this.#insertOutboxChunks(rows.outbox)
      this.#insertManifestChunks(rows.manifest)
      file.saveLedger(ledger)
      file.saveCursor(this.#key.value, cursor, finalized)

      if (foldTo !== undefined) {
        file.db.exec('DELETE FROM event_manifest_chunks WHERE max_block <= ?', [foldTo])
        file.db.exec('DELETE FROM ledger_blocks WHERE number <= ?', [foldTo])
        file.setMeta(META_FOLDED_THROUGH, String(foldTo))
      }

      return rows.outbox
    })

    if (foldTo !== undefined) {
      this.#foldedThrough = foldTo
    }

    this.#pending = this.#pending?.concat(outbox)
  }

  #sequence(operations: PendingOperation[]): { outbox: ChunkRow[]; manifest: ChunkRow[] } {
    const outbox: ChunkRow[] = []
    const manifest: ChunkRow[] = []

    for (const operation of operations) {
      if (operation.mode !== 'event') {
        throw new PubsubTargetError(PUBSUB_ERROR_CODES.UNSUPPORTED_ROUTE_MODE, [
          `ChunkedSqlitePubsubState stores only "event" routes, but route "${operation.route}" has mode "${operation.mode}".`,
          'Use the default SQLite state (`state: { path }`) for this route, or change its mode.',
        ])
      }

      const seq = this.#file!.nextSeq(operation)
      const row: ChunkRow = {
        rowId: seq,
        seq,
        route: operation.route,
        topic: operation.topic,
        orderingKey: operation.orderingKey,
        op: operation.op,
        id: operation.id,
        attributes: operation.attributes,
        payload: operation.payload,
        blockNumber: operation.blockNumber,
      }
      outbox.push(row)

      if (operation.rollbackable) {
        manifest.push(operation.inverse ? { ...row, inverse: operation.inverse } : row)
      }
    }

    return { outbox, manifest }
  }

  #insertOutboxChunks(rows: ChunkRow[]): void {
    for (const { rows: part, payload } of this.#encode(rows)) {
      this.#file!.db.exec(
        'INSERT INTO outbox_chunks (first_row_id, last_row_id, row_count, codec, payload) VALUES (?, ?, ?, ?, ?)',
        [part[0].rowId, part[part.length - 1].rowId, part.length, this.#codec.name, payload],
      )
    }
  }

  #insertManifestChunks(rows: ChunkRow[]): void {
    for (const { rows: part, payload } of this.#encode(rows)) {
      let maxBlock = part[0].blockNumber
      for (const row of part) {
        if (row.blockNumber > maxBlock) maxBlock = row.blockNumber
      }

      this.#file!.db.exec(
        'INSERT INTO event_manifest_chunks (first_seq, max_block, row_count, codec, payload) VALUES (?, ?, ?, ?, ?)',
        [part[0].seq, maxBlock, part.length, this.#codec.name, payload],
      )
    }
  }

  async pending(): Promise<OutboxRow[]> {
    this.#pending ??= this.#file!.db.all<StoredChunk>(
      'SELECT codec, payload FROM outbox_chunks ORDER BY first_row_id',
    ).flatMap((chunk) => this.#decode(chunk))

    return [...this.#pending]
  }

  async confirm(rowIds: number[]): Promise<void> {
    if (!rowIds.length) return

    const file = this.#file!
    const confirmed = new Set(rowIds)

    const emptied = file.transaction('BEGIN IMMEDIATE', ROLLED_BACK.confirm, () => {
      const chunks = file.db.all<OutboxChunkRange>(
        'SELECT first_row_id, last_row_id FROM outbox_chunks ORDER BY first_row_id',
      )
      let emptied = true
      for (const chunk of chunks) {
        emptied = this.#confirmInChunk(chunk, confirmed) && emptied
      }

      return emptied
    })

    this.#pending = emptied ? [] : undefined
  }

  /** Returns whether the chunk is gone. */
  #confirmInChunk({ first_row_id: first, last_row_id: last }: OutboxChunkRange, confirmed: Set<number>): boolean {
    const db = this.#file!.db

    let confirmedIds = 0
    for (let id = first; id <= last; id++) {
      if (confirmed.has(id)) confirmedIds++
    }

    if (confirmedIds === 0) return false

    const wholeRange = confirmedIds === last - first + 1
    const left = wholeRange
      ? []
      : this.#decode(
          db.get<StoredChunk>('SELECT codec, payload FROM outbox_chunks WHERE first_row_id = ?', [first])!,
        ).filter((row) => !confirmed.has(row.rowId))

    db.exec('DELETE FROM outbox_chunks WHERE first_row_id = ?', [first])
    this.#insertOutboxChunks(left)

    return left.length === 0
  }

  /**
   * The manifest count covers every row of each stored chunk. A chunk is deleted once all its
   * rows are final, so until then the count includes its rows that are final already.
   */
  async stats(): Promise<{ outbox: number; manifest: number }> {
    const count = (table: string) =>
      this.#file!.db.get<{ n: number }>(`SELECT COALESCE(SUM(row_count), 0) AS n FROM ${table}`)?.n ?? 0

    return { outbox: count('outbox_chunks'), manifest: count('event_manifest_chunks') }
  }

  async fork(canonicalBlocks: BlockCursor[]): Promise<BlockCursor | null> {
    const file = this.#file!
    const { safe, finalized, rollbackTo, floor } = await file.resolveFork({
      cursorKey: this.#key.value,
      foldedThrough: this.#foldedThrough,
      canonicalBlocks,
    })

    this.#pending = undefined

    file.transaction('BEGIN IMMEDIATE', ROLLED_BACK.fork, () => {
      const compensations = this.#compensate(floor)
      this.#logger?.debug(
        `fork at block ${floor}: ${compensations} compensating operation(s) enqueued${safe ? '' : ' (dead-end fork)'}`,
      )

      file.db.exec('DELETE FROM ledger_blocks WHERE number > ?', [floor])
      if (rollbackTo) {
        file.saveCursor(this.#key.value, rollbackTo, finalized ?? null)
      }
    })

    return safe
  }

  /**
   * Removes every operation above `floor` from the manifest, and enqueues one compensation for
   * each id that has such an operation and none that survives at or below `floor`. The
   * compensation is the first inverse stored with an orphaned operation of the id, or else a
   * delete that carries the newest one's row.
   */
  #compensate(floor: number): number {
    const file = this.#file!
    // Rows at or below the folded mark are final: consumers keep them whatever the fork does.
    const folded = this.#foldedThrough
    const hasOrphans = file.db.get('SELECT 1 FROM event_manifest_chunks WHERE max_block > ? LIMIT 1', [
      Math.max(floor, folded),
    ])
    if (!hasOrphans) return 0

    const orphaned = new Map<string, { newest: ChunkRow; inverse?: { route: string } & ChunkRow['inverse'] }>()
    const surviving = new Set<string>()

    // Every chunk is read, one at a time. The chunks at or below `floor` hold no orphaned
    // operation, but an id that has an operation there must not be compensated (CN-35).
    const chunks = file.db.all<{ first_seq: number }>('SELECT first_seq FROM event_manifest_chunks ORDER BY first_seq')
    for (const { first_seq: firstSeq } of chunks) {
      const rows = this.#decode(
        file.db.get<StoredChunk>('SELECT codec, payload FROM event_manifest_chunks WHERE first_seq = ?', [firstSeq])!,
      )
      const kept: ChunkRow[] = []
      let holdsOrphans = false

      for (const row of rows) {
        if (row.blockNumber <= folded) continue

        const key = identityKey(row.topic, row.orderingKey, row.id)

        if (row.blockNumber > floor) {
          const inverse = orphaned.get(key)?.inverse ?? (row.inverse && { route: row.route, ...row.inverse })
          orphaned.set(key, { newest: row, inverse })
          holdsOrphans = true
          continue
        }

        kept.push(row)
        surviving.add(key)
      }

      if (holdsOrphans) {
        file.db.exec('DELETE FROM event_manifest_chunks WHERE first_seq = ?', [firstSeq])
        this.#insertManifestChunks(kept)
      }
    }

    const compensations: ChunkRow[] = []
    for (const [key, { newest, inverse }] of orphaned) {
      // An event that also exists at or below the fork point is still canonical there.
      if (surviving.has(key)) continue

      // The producer's next number, never a reused one: a repair always dominates what it repairs.
      const seq = file.nextSeq(newest)
      compensations.push({
        rowId: seq,
        seq,
        route: inverse?.route ?? newest.route,
        topic: newest.topic,
        orderingKey: newest.orderingKey,
        op: inverse?.op ?? 'delete',
        id: newest.id,
        // The attributes of the orphaned operation, so the compensation passes the same subscription filters.
        attributes: newest.attributes,
        payload: inverse?.payload ?? newest.payload,
        blockNumber: Math.max(floor, 0),
      })
    }
    this.#insertOutboxChunks(compensations)

    return compensations.length
  }

  async close(): Promise<void> {
    this.#pending = undefined
    this.#file?.close()
    this.#file = undefined
    this.#logger = undefined
  }
}
