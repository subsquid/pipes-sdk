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

export const STATE_SCHEMA_VERSION = '4'

export type RouteMode = 'event' | 'materialized'
export type RowIdSource = 'row' | 'draft' | 'derived' | 'generated'

/**
 * One wire operation on its way out: everything the state needs to sequence it, publish it,
 * and — when it sits above the finalized watermark — compensate it after a fork.
 */
export type PendingOperation = {
  /** Route name selects the encoder after recovery. */
  route: string
  topic: string
  /** Empty when PubSub message ordering is disabled. */
  orderingKey: string
  mode: RouteMode
  op: PubsubOp
  id: string
  /** How the target resolved `id`; fixed per materialized route. */
  idSource: RowIdSource
  attributes: Record<string, string>
  payload: Uint8Array
  blockNumber: number
  /**
   * Whether a fork could still orphan this operation. False below the finalized watermark,
   * on the finalized stream, and under `assumeNoForks` — those never enter the manifest.
   */
  rollbackable: boolean
  /**
   * The route's `rollbackWhenMissing` inverse, already encoded. Stored on the id's first
   * rollbackable publish, because at fork time the draft that produced it is long gone.
   */
  inverse?: { op: 'upsert' | 'delete'; payload: Uint8Array }
}

export type OutboxRow = {
  rowId: number
  route: string
  topic: string
  op: PubsubOp
  id: string
  orderingKey: string
  seq: number
  attributes: Record<string, string>
  payload: Uint8Array
}

export type CommitInput = {
  operations: PendingOperation[]
  /** The source's unfinalized rollback chain — the fork-resolution ledger. */
  ledger: BlockCursor[]
  cursor: BlockCursor
  finalized: BlockCursor | null
  /**
   * Whether a fork can still arrive on this pipe. False on the finalized stream and under
   * `assumeNoForks`, where manifests and baselines would only be write amplification.
   */
  forkCapable: boolean
}

/**
 * The combined local state: resume cursor, rollback manifest, finalized baselines, publish
 * outbox and sequence counters, all committed in one transaction per batch (CN-17).
 *
 * Kept an interface so a remote backend (GCS/Firestore/Postgres) can replace the default
 * SQLite implementation for stateless deploys — the transactional contract is its core
 * requirement, not the storage engine.
 */
export interface PubsubState {
  /**
   * Opens the backing store, validates its schema, and reports whether it started empty (CN-46).
   *
   * `allowColdStart: false` opens an empty store read-only: the bootstrap markers are what make
   * the next open look warm, so a caller that is about to refuse the run must not leave them
   * behind — otherwise the refusal is a one-time speed bump and the retry restarts the sequence.
   */
  open(ctx: { cursorKey: string; logger: Logger; allowColdStart?: boolean }): Promise<{ coldStart: boolean }>
  getCursor(): Promise<TargetState | undefined>
  getMeta(key: string): Promise<string | undefined>
  setMeta(key: string, value: string): Promise<void>
  /**
   * The per-batch transaction of 7.3 step 2: sequence, enqueue, record, advance, prune. Pruning
   * may finish after it returns, but pruned rows are invisible from the moment it commits.
   */
  commit(input: CommitInput): Promise<void>
  /** Everything enqueued but not yet confirmed published, in publish order. */
  pending(): Promise<OutboxRow[]>
  confirm(rowIds: number[]): Promise<void>
  /**
   * Resolve a fork: fold every orphaned id back to the state that survives at the safe
   * cursor, enqueue the compensations, and rewind. Returns the safe cursor, or `null` on a
   * dead-end fork (the whole rollbackable manifest is compensated first).
   */
  fork(canonicalBlocks: BlockCursor[]): Promise<BlockCursor | null>
  stats(): Promise<{ outbox: number; manifest: number }>
  close(): Promise<void>
}

type MetaRow = { value: string }
type CursorRow = { latest: string; finalized: string | null }
type OutboxDbRow = {
  row_id: number
  route: string
  topic: string
  op: string
  id: string
  ordering_key: string
  seq: number
  attributes: string
  payload: Uint8Array | Buffer | null
}
type ManifestDbRow = {
  route: string
  topic: string
  ordering_key: string
  seq: number
  block_number: number
  mode: string
  op: string
  id: string
  attributes: string
  payload: Uint8Array | Buffer | null
}

const META_SEQUENCE = 'sequence'
const META_CURSOR_KEY = 'cursor_key'
const META_MATERIALIZED_ID_SOURCE = 'materialized_id_source:'
/** The target owns this value; it is declared here so a schema migration can rewrite it. */
export const META_WIRE_CONFIG = 'wire_config'
/**
 * The highest finalized block whose manifest rows are already folded into baselines. Rows at or
 * below it are dead: every read skips them, and compaction deletes them in small chunks.
 */
const META_FOLDED_THROUGH = 'folded_through'

/**
 * Rows one compaction transaction deletes. A bigger chunk makes compaction finish sooner in
 * total, because each commit has a fixed cost. But a batch or a health check that waits behind
 * one chunk then waits longer.
 */
export const COMPACTION_CHUNK_ROWS = 1000

/**
 * An unambiguous key for a composite identity. A separator-joined string is not one:
 * `("a", "b c")` and `("a b", "c")` collide, and for a fork that means two orphaned rows
 * folding into one group — one compensation published where two are owed.
 */
const identityKey = (...parts: string[]) => JSON.stringify(parts)

/**
 * Attributes are stored and compared in one canonical form, so an id whose route emits the
 * same attributes in a different insertion order is not read as having moved.
 */
export function stableAttributes(attributes: Record<string, string>): string {
  return JSON.stringify(
    Object.fromEntries(
      Object.keys(attributes)
        .sort()
        .map((key) => [key, attributes[key]]),
    ),
  )
}

function asBytes(value: Uint8Array | Buffer | null): Uint8Array {
  if (!value) return new Uint8Array()

  return value instanceof Uint8Array ? value : new Uint8Array(value)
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

/**
 * The seam the storage-fault suites inject a driver through — a full or failing volume cannot
 * be staged against a real file. Symbol-keyed so it stays out of the option surface consumers
 * see, and absent from the public entrypoint.
 *
 * @internal
 */
export const INTERNAL_DRIVER: unique symbol = Symbol.for('@subsquid/pipes:pubsub-state:driver')

const OUTBOX_INSERT_BATCH_SIZE = 100
const OUTBOX_INSERT_SQL =
  'INSERT INTO outbox (route, topic, op, id, ordering_key, seq, attributes, payload, block_number) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)'
const OUTBOX_BATCH_INSERT_SQL =
  'INSERT INTO outbox (route, topic, op, id, ordering_key, seq, attributes, payload, block_number) VALUES ' +
  Array.from({ length: OUTBOX_INSERT_BATCH_SIZE }, () => '(?, ?, ?, ?, ?, ?, ?, ?, ?)').join(', ')
const MANIFEST_INSERT_SQL =
  'INSERT INTO manifest (route, topic, ordering_key, seq, block_number, mode, op, id, attributes, payload) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)'
const MANIFEST_BATCH_INSERT_SQL =
  'INSERT INTO manifest (route, topic, ordering_key, seq, block_number, mode, op, id, attributes, payload) VALUES ' +
  Array.from({ length: OUTBOX_INSERT_BATCH_SIZE }, () => '(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)').join(', ')

function coalesceRowIdRanges(rowIds: number[]): [lo: number, hi: number][] {
  const sorted = [...rowIds].sort((a, b) => a - b)
  const ranges: [number, number][] = []
  let lo = sorted[0]!
  let hi = lo

  for (let i = 1; i < sorted.length; i++) {
    const next = sorted[i]!
    if (next <= hi + 1) {
      if (next > hi) hi = next
    } else {
      ranges.push([lo, hi])
      lo = next
      hi = next
    }
  }
  ranges.push([lo, hi])

  return ranges
}

/**
 * Optional SQLite tuning overrides for high-throughput PubSub producers.
 * Durability and single-writer invariants (`WAL`, `synchronous = FULL`, `locking_mode = EXCLUSIVE`)
 * remain enforced regardless of these settings.
 */
export type SqlitePubsubTuning = {
  /** SQLite page size in bytes for newly created DB files (must be a power of 2 in 512..65536). */
  pageSize?: number
  /** SQLite page cache budget in KiB (e.g. `65536` for 64 MiB). */
  cacheSizeKiB?: number
  /** WAL auto-checkpoint threshold in pages (`0` disables automatic checkpoints). */
  walAutoCheckpoint?: number
}

export type SqlitePubsubStateOptions = {
  path: string
  /** Cursor key override; defaults to the pipe id once `open` binds it (ADR-2). */
  id?: string
  /** Optional SQLite PRAGMA tuning for high-throughput feeds. */
  sqlite?: SqlitePubsubTuning
  /** @internal */
  [INTERNAL_DRIVER]?: (options: SqliteOptions) => Promise<SqliteSync>
}

/**
 * What a rolled-back transaction means for whoever reads E2426. `confirm` runs after the
 * batch is on the wire, so the one message that fits every site would tell an operator the
 * opposite of what happened and invite a replay.
 */
const ROLLED_BACK = {
  schema: 'The state file is unchanged.',
  commit: 'The batch was rolled back and nothing was published.',
  confirm:
    'The batch was already published — only its outbox acknowledgement was rolled back, so those ' +
    'rows stay queued and will be delivered again.',
  fork: 'The fork compensation was rolled back, so the state still describes the pre-fork chain.',
  compact:
    'Only the cleanup of already finalized rows was rolled back; it runs again when the finalized head next moves.',
} as const

/**
 * Schema 3 stored `[namespace, uidAttribute, messageOrdering, encoders]`, keying each encoder by
 * route kind (`cdc:`, `signal:`). Schema 4 keys CDC routes by bare stream and adds producer-wide
 * attributes, which schema 3 had none of.
 */
function wireConfigV4(stored: string): string {
  const [namespace, uidAttribute, messageOrdering, encoders = []] = JSON.parse(stored) as [
    string,
    boolean,
    boolean,
    [string, string][]?,
  ]

  const cdcEncoders = encoders
    .filter(([key]) => !key.startsWith('signal:'))
    .map(([key, kind]) => [key.replace(/^cdc:/, ''), kind])

  return JSON.stringify([namespace, uidAttribute, messageOrdering, stableAttributes({}), cdcEncoders])
}

export class SqlitePubsubState implements PubsubState {
  readonly #options: SqlitePubsubStateOptions
  readonly #key: CursorKey
  #db?: SqliteSync
  #logger?: Logger
  /** False once a rollback could not run: the connection may still hold an open transaction. */
  #unwound = true
  /** In-memory copy of META_FOLDED_THROUGH; -1 until the first fold. */
  #foldedThrough = -1
  #compaction?: NodeJS.Immediate
  /** The last sequence number handed out in the open write transaction, not yet stored. */
  #stagedSeq?: number
  /** Whether any `materialized` manifest row may exist above `#foldedThrough`. */
  #hasMaterializedManifest = false
  /** Whether any `rollback_inverse` row may exist on disk. */
  #hasInverseRows = false

  constructor(options: SqlitePubsubStateOptions) {
    this.#options = options
    this.#key = new CursorKey(options.id)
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
      db = await (this.#options[INTERNAL_DRIVER] ?? loadSqlite)({ path: this.#options.path })
    } catch (e) {
      // A live producer holds the file in exclusive locking mode, so the second one fails
      // right here — on the driver's own WAL pragma, before any target code runs.
      if (isLockError(e)) throw lockedError(this.#options.path, e)

      throw new PubsubTargetError(PUBSUB_ERROR_CODES.STATE_UNAVAILABLE, [
        `Cannot open the PubSub state file at "${this.#options.path}": ${e instanceof Error ? e.message : String(e)}`,
        'The state is the producer’s sequencer — it must live on a persistent volume, not ephemeral container storage.',
      ])
    }

    this.#db = db

    // Every refusal below happens with the exclusive lock already held, so it releases the
    // file on the way out: otherwise a caller that retries in the same process meets its own
    // dead connection and reads the mismatch as a second producer.
    try {
      this.#applyTuningPragmas(db)

      // WAL is the shared driver's own default, re-asserted here because an injected one may
      // never have been through it, and rollback-journal mode would change the durability the
      // pragma below is buying.
      db.exec('PRAGMA journal_mode = WAL;')

      // The shared driver defaults to synchronous = NORMAL, under which an OS crash can roll
      // back the most recent commits. Here a rolled-back commit is a published operation the
      // state has no record of, so the target pays for FULL.
      db.exec('PRAGMA synchronous = FULL;')

      this.#lock()
      this.#initializeSchema()

      let version = this.getMetaSync('schema_version')
      if (version === '3') {
        this.#migrateV3ToV4()
        version = STATE_SCHEMA_VERSION
      }

      if (version && version !== STATE_SCHEMA_VERSION) {
        throw new PubsubTargetError(PUBSUB_ERROR_CODES.STATE_SCHEMA_VERSION, [
          `The PubSub state at "${this.#options.path}" was written with schema version ${version}, ` +
            `this build speaks ${STATE_SCHEMA_VERSION}.`,
        ])
      }

      const coldStart = !version

      // Stamping is the bootstrap. A caller that will not permit one gets the report and an
      // untouched file, so its refusal still holds on the next open.
      if (coldStart && !allowColdStart) {
        return { coldStart }
      }

      if (coldStart) {
        this.setMetaSync('schema_version', STATE_SCHEMA_VERSION)
        this.setMetaSync(META_SEQUENCE, '0')
        this.setMetaSync(META_CURSOR_KEY, this.#key.value)
      } else {
        this.#assertSameProducer()

        // A previous run may have stopped before compaction caught up.
        this.#foldedThrough = Number(this.getMetaSync(META_FOLDED_THROUGH) ?? '-1')
        this.#hasMaterializedManifest = Boolean(
          db.get("SELECT 1 FROM manifest WHERE mode = 'materialized' AND block_number > ? LIMIT 1", [
            this.#foldedThrough,
          ]),
        )
        this.#hasInverseRows = Boolean(db.get('SELECT 1 FROM rollback_inverse LIMIT 1'))
        this.#scheduleCompaction()
      }

      return { coldStart }
    } catch (e) {
      await this.close()

      throw e
    }
  }

  #applyTuningPragmas(db: SqliteSync): void {
    const tuning = this.#options.sqlite
    if (!tuning) return

    if (tuning.pageSize !== undefined) {
      db.exec(`PRAGMA page_size = ${Math.trunc(tuning.pageSize)};`)
    }
    if (tuning.cacheSizeKiB !== undefined) {
      db.exec(`PRAGMA cache_size = -${Math.trunc(tuning.cacheSizeKiB)};`)
    }
    if (tuning.walAutoCheckpoint !== undefined) {
      db.exec(`PRAGMA wal_autocheckpoint = ${Math.trunc(tuning.walAutoCheckpoint)};`)
    }
  }

  /**
   * A state file is one producer's sequencer, not a shared cache. The outbox, the manifest
   * and the counter are producer-wide — only the cursor row is keyed — so opening another
   * pipe's file would report a clean warm start while inheriting its unpublished operations.
   */
  #assertSameProducer(): void {
    const storedKey = this.getMetaSync(META_CURSOR_KEY)
    if (storedKey !== undefined && storedKey !== this.#key.value) {
      throw new PubsubTargetError(PUBSUB_ERROR_CODES.STATE_IDENTITY_MISMATCH, [
        `The PubSub state at "${this.#options.path}" belongs to producer "${storedKey}", but this pipe ` +
          `binds "${this.#key.value}".`,
        'One state file per producer: its outbox, manifest and sequence counters are producer-wide, so ' +
          'adopting this one would publish another producer’s pending operations under this pipe’s identity.',
      ])
    }

    // Written on first open of a file that predates these keys, so the checks bind from now on.
    if (storedKey === undefined) this.setMetaSync(META_CURSOR_KEY, this.#key.value)
  }

  /**
   * Exclusive locking mode makes the invariant an OS-level fact rather than a convention:
   * a second producer on the same file fails here, instead of silently double-assigning
   * sequence numbers that a conforming consumer would discard as duplicates.
   */
  #lock(): void {
    const db = this.#db!
    try {
      db.exec('PRAGMA locking_mode = EXCLUSIVE;')
      db.exec('BEGIN IMMEDIATE')
      db.exec('COMMIT')
    } catch (e) {
      throw lockedError(this.#options.path, e)
    }
  }

  /**
   * The single write path. On failure the transaction is unwound and the caller sees the
   * failure that caused it: SQLite has already aborted the transaction itself for a full or
   * failing volume, and a bare `ROLLBACK` would throw over the top of the real error.
   */
  #transaction<T>(begin: 'BEGIN' | 'BEGIN IMMEDIATE', rolledBack: string, body: () => T): T {
    const db = this.#db!

    // A rollback that could not run at all left the transaction open. Clearing it here keeps
    // the next BEGIN from failing over the top of that error, one call late.
    if (!this.#unwound) {
      this.#unwound = rollbackQuietly(db)
    }

    try {
      db.exec(begin)
      const result = body()
      if (this.#stagedSeq !== undefined) {
        this.setMetaSync(META_SEQUENCE, String(this.#stagedSeq))
      }
      db.exec('COMMIT')

      return result
    } catch (e) {
      this.#unwound = rollbackQuietly(db)

      throw this.#storageError(e, rolledBack)
    } finally {
      this.#stagedSeq = undefined
    }
  }

  /** A full or unreadable volume is the store failing, not the batch — say so by that name. */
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

  #initializeSchema(): void {
    const db = this.#db!

    this.#transaction('BEGIN', ROLLED_BACK.schema, () => {
      db.exec(`CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT)`)
      db.exec(`
        CREATE TABLE IF NOT EXISTS cursor (
          id          TEXT PRIMARY KEY,
          latest      TEXT,
          finalized   TEXT,
          updated_at  INTEGER
        )`)
      db.exec(`
        CREATE TABLE IF NOT EXISTS outbox (
          row_id        INTEGER PRIMARY KEY AUTOINCREMENT,
          route         TEXT,
          topic         TEXT,
          op            TEXT,
          id            TEXT,
          ordering_key  TEXT,
          seq           INTEGER,
          attributes    TEXT,
          payload       BLOB,
          block_number  INTEGER
        )`)
      db.exec(`
        CREATE TABLE IF NOT EXISTS ledger_blocks (
          number     INTEGER PRIMARY KEY,
          hash       TEXT,
          timestamp  INTEGER
        )`)
      db.exec(`
        CREATE TABLE IF NOT EXISTS manifest (
          route          TEXT,
          topic         TEXT,
          ordering_key  TEXT,
          seq           INTEGER,
          block_number  INTEGER,
          mode          TEXT,
          op            TEXT,
          id            TEXT,
          attributes    TEXT,
          payload       BLOB,
          PRIMARY KEY (topic, ordering_key, seq)
        )`)
      db.exec(`CREATE INDEX IF NOT EXISTS manifest_block_idx ON manifest (block_number)`)
      db.exec(`CREATE INDEX IF NOT EXISTS manifest_row_idx ON manifest (topic, ordering_key, id, seq)`)
      // Identity is global to a producer, so the stability check looks an id up across partitions.
      db.exec(`CREATE INDEX IF NOT EXISTS manifest_id_idx ON manifest (id, seq)`)
      db.exec(`
        CREATE TABLE IF NOT EXISTS materialized_baseline (
          route          TEXT,
          topic         TEXT,
          ordering_key  TEXT,
          id            TEXT,
          op            TEXT,
          attributes    TEXT,
          payload       BLOB,
          block_number  INTEGER,
          PRIMARY KEY (topic, ordering_key, id)
        )`)
      db.exec(`CREATE INDEX IF NOT EXISTS baseline_id_idx ON materialized_baseline (id)`)
      db.exec(`
        CREATE TABLE IF NOT EXISTS materialized_identity (
          id            TEXT PRIMARY KEY,
          route         TEXT,
          topic         TEXT,
          ordering_key  TEXT,
          attributes    TEXT
        )`)
      db.exec(`
        CREATE TABLE IF NOT EXISTS rollback_inverse (
          route         TEXT,
          topic         TEXT,
          ordering_key  TEXT,
          id            TEXT,
          op            TEXT,
          payload       BLOB,
          PRIMARY KEY (topic, ordering_key, id)
        )`)
    })
  }

  /**
   * Schema 4 differs only in what signal routes stored, so a CDC producer's file migrates in
   * place and keeps its change sequence. Fresh state would restart that sequence under a
   * namespace consumers already read.
   */
  #migrateV3ToV4(): void {
    const db = this.#db!

    this.#transaction('BEGIN IMMEDIATE', ROLLED_BACK.schema, () => {
      const signals = db.get<{ n: number }>("SELECT COUNT(*) AS n FROM outbox WHERE kind = 'signal'")?.n ?? 0
      if (signals > 0) {
        throw new PubsubTargetError(PUBSUB_ERROR_CODES.STATE_SCHEMA_VERSION, [
          `The PubSub state at "${this.#options.path}" was written with schema version 3 and still holds ` +
            `${signals} unpublished signal operation(s). Schema ${STATE_SCHEMA_VERSION} has no signal routes to publish them.`,
          'Drain the outbox with the SDK version that wrote the state, then upgrade.',
        ])
      }

      db.exec('ALTER TABLE outbox DROP COLUMN kind')
      db.exec("DELETE FROM meta WHERE key = 'fork_epoch'")

      const wireConfig = this.getMetaSync(META_WIRE_CONFIG)
      if (wireConfig !== undefined) {
        this.setMetaSync(META_WIRE_CONFIG, wireConfigV4(wireConfig))
      }

      this.setMetaSync('schema_version', STATE_SCHEMA_VERSION)
    })
  }

  // ─── meta ───────────────────────────────────────────────────────────────────

  getMetaSync(key: string): string | undefined {
    return this.#db!.get<MetaRow>('SELECT value FROM meta WHERE key = ?', [key])?.value
  }

  setMetaSync(key: string, value: string): void {
    this.#db!.exec(
      'INSERT INTO meta (key, value) VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value',
      [key, value],
    )
  }

  async getMeta(key: string): Promise<string | undefined> {
    return this.getMetaSync(key)
  }

  async setMeta(key: string, value: string): Promise<void> {
    this.setMetaSync(key, value)
  }

  // ─── cursor ─────────────────────────────────────────────────────────────────

  async getCursor(): Promise<TargetState | undefined> {
    const row = this.#db!.get<CursorRow>('SELECT latest, finalized FROM cursor WHERE id = ?', [this.#key.value])
    if (!row?.latest) return

    // The finalized floor is handed back explicitly — the source seeds its monotonic
    // watermark from it, and `null` has to state the absence rather than omit it (RP-3).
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

  // ─── sequencing ─────────────────────────────────────────────────────────────

  /**
   * One producer-wide version counter, independent of topics and ordering keys. Counted in
   * memory and stored once, just before the transaction commits, so a rollback discards it.
   * Call only inside a #transaction body: only #transaction stores the counter.
   */
  #nextSeq(context: { route: string; topic: string }): number {
    const current = this.#stagedSeq ?? Number(this.getMetaSync(META_SEQUENCE) ?? '0')
    if (!Number.isSafeInteger(current) || current < 0 || current >= MAX_SEQUENCE_VALUE) {
      throw new PubsubTargetError(PUBSUB_ERROR_CODES.SEQUENCE_EXHAUSTED, [
        `The PubSub change sequence cannot advance past ${String(current)} for route "${context.route}" ` +
          `(topic "${context.topic}").`,
        'Start a new feed with a fresh namespace and state before publishing more operations.',
      ])
    }

    this.#stagedSeq = current + 1

    return this.#stagedSeq
  }

  #flushOutboxBatch(batch: unknown[]): void {
    if (batch.length === 0) return

    const db = this.#db!
    if (batch.length === OUTBOX_INSERT_BATCH_SIZE * 9) {
      db.exec(OUTBOX_BATCH_INSERT_SQL, batch)
      batch.length = 0
      return
    }

    for (let i = 0; i < batch.length; i += 9) {
      db.exec(OUTBOX_INSERT_SQL, batch.slice(i, i + 9))
    }
    batch.length = 0
  }

  #flushManifestBatch(batch: unknown[]): void {
    if (batch.length === 0) return

    const db = this.#db!
    if (batch.length === OUTBOX_INSERT_BATCH_SIZE * 10) {
      db.exec(MANIFEST_BATCH_INSERT_SQL, batch)
      batch.length = 0
      return
    }

    for (let i = 0; i < batch.length; i += 10) {
      db.exec(MANIFEST_INSERT_SQL, batch.slice(i, i + 10))
    }
    batch.length = 0
  }

  // ─── per-batch transaction (CN-17) ──────────────────────────────────────────

  async commit({ operations, ledger, cursor, finalized, forkCapable }: CommitInput): Promise<void> {
    const db = this.#db!

    // Only a finalized head that moved forward has anything new to fold.
    const foldTo = finalized && finalized.number > this.#foldedThrough ? finalized.number : undefined
    let sawMaterialized = false
    let sawInverse = false

    this.#transaction('BEGIN IMMEDIATE', ROLLED_BACK.commit, () => {
      const outboxBatch: unknown[] = []
      const manifestBatch: unknown[] = []
      let lastAttrObj: Record<string, string> | undefined
      let lastAttrJson = '{}'

      for (const operation of operations) {
        const seq = this.#nextSeq(operation)
        if (operation.attributes !== lastAttrObj) {
          lastAttrObj = operation.attributes
          lastAttrJson = stableAttributes(operation.attributes)
        }
        const payloadBlob = asBlob(operation.payload)

        outboxBatch.push(
          operation.route,
          operation.topic,
          operation.op,
          operation.id,
          operation.orderingKey,
          seq,
          lastAttrJson,
          payloadBlob,
          operation.blockNumber,
        )
        if (outboxBatch.length === OUTBOX_INSERT_BATCH_SIZE * 9) {
          this.#flushOutboxBatch(outboxBatch)
        }

        if (operation.mode === 'materialized') {
          // Materialized stability checks query `manifest`, so flush any staged manifest rows first.
          this.#flushManifestBatch(manifestBatch)
          this.#assertIdentitySourceStable(operation)
          this.#assertIdentityStable(operation)
          if (!forkCapable) this.#updateMaterializedIdentity(operation)
        }

        if (!operation.rollbackable) {
          // A materialized row that arrives already finalized never passes through the
          // manifest, but a fork rewinding to it still has to restore its value — so it
          // becomes a baseline directly.
          if (forkCapable && operation.mode === 'materialized') {
            this.#saveBaseline({
              route: operation.route,
              topic: operation.topic,
              ordering_key: operation.orderingKey,
              id: operation.id,
              op: operation.op,
              attributes: lastAttrJson,
              payload: payloadBlob,
              block_number: operation.blockNumber,
            })
          }

          continue
        }

        if (operation.mode === 'materialized') sawMaterialized = true

        if (operation.inverse) {
          // `#saveInverse` checks `NOT EXISTS (... FROM manifest ...)`, so flush staged rows first.
          this.#flushManifestBatch(manifestBatch)
          this.#saveInverse(operation, operation.inverse)
          sawInverse = true
        }

        manifestBatch.push(
          operation.route,
          operation.topic,
          operation.orderingKey,
          seq,
          operation.blockNumber,
          operation.mode,
          operation.op,
          operation.id,
          lastAttrJson,
          // DELETE compensations must retain the original row's primary-key columns.
          payloadBlob,
        )
        if (manifestBatch.length === OUTBOX_INSERT_BATCH_SIZE * 10) {
          this.#flushManifestBatch(manifestBatch)
        }
      }

      this.#flushOutboxBatch(outboxBatch)
      this.#flushManifestBatch(manifestBatch)

      for (const block of ledger) {
        db.exec(
          `INSERT INTO ledger_blocks (number, hash, timestamp) VALUES (?, ?, ?)
           ON CONFLICT (number) DO UPDATE SET hash = excluded.hash, timestamp = excluded.timestamp`,
          [block.number, block.hash ?? null, block.timestamp ?? null],
        )
      }

      this.#saveCursor(cursor, finalized)

      if (foldTo !== undefined) {
        this.#foldFinalized(foldTo, this.#hasMaterializedManifest || sawMaterialized)
      }
    })

    if (sawMaterialized) this.#hasMaterializedManifest = true
    if (sawInverse) this.#hasInverseRows = true

    if (foldTo !== undefined) {
      this.#foldedThrough = foldTo
      this.#scheduleCompaction()
    }
  }

  /**
   * Stores the inverse of an id: the message a fork sends when it removes every message ever
   * published for that id.
   *
   * While the id still has a manifest row above `#foldedThrough`, the first stored inverse is
   * kept: the inverse is pure, so a later revision would only rewrite the same bytes, and the id
   * must keep the identity it was first published under.
   *
   * When the id has no such row, no fork can use the stored inverse any more. It is dead and
   * only waits for compaction to delete it. A new publish of the id starts again, so its inverse
   * replaces the dead one, as if compaction had already run.
   *
   * Call this before writing the operation's own manifest row. Otherwise the check above always
   * finds that new row and never replaces a dead inverse.
   */
  #saveInverse(operation: PendingOperation, inverse: NonNullable<PendingOperation['inverse']>): void {
    this.#db!.exec(
      `INSERT INTO rollback_inverse (route, topic, ordering_key, id, op, payload)
       VALUES (?, ?, ?, ?, ?, ?)
       ON CONFLICT (topic, ordering_key, id) DO UPDATE SET
         route = excluded.route, op = excluded.op, payload = excluded.payload
       WHERE NOT EXISTS (
         SELECT 1 FROM manifest m
         WHERE m.topic = excluded.topic
           AND m.ordering_key = excluded.ordering_key
           AND m.id = excluded.id
           AND m.block_number > ?
       )`,
      [
        operation.route,
        operation.topic,
        operation.orderingKey,
        operation.id,
        inverse.op,
        asBlob(inverse.payload),
        this.#foldedThrough,
      ],
    )
  }

  /**
   * A route emits one homogeneous materialized row family. Switching between `_id`, draft `id`,
   * `deriveId`, and generated ids would make one revision unreachable under the next one's key.
   */
  #assertIdentitySourceStable(operation: PendingOperation): void {
    const key = `${META_MATERIALIZED_ID_SOURCE}${operation.route}`
    const known = this.getMetaSync(key) as RowIdSource | undefined

    if (known === undefined) {
      this.setMetaSync(key, operation.idSource)
      return
    }

    if (known === operation.idSource) {
      return
    }

    throw new PubsubTargetError(PUBSUB_ERROR_CODES.MATERIALIZED_ID_MOVED, [
      `Materialized route "${operation.route}" changed its id source from "${known}" to "${operation.idSource}".`,
      'Use one identity source consistently for every revision and row on a materialized route.',
    ])
  }

  /**
   * A materialized row outlives the block that last touched it, so its topic, ordering key and
   * filter attributes are fixed for its lifetime. A subscription filtered on the old attributes
   * never receives a revision carrying new ones; if a fork is possible, its repair also uses the
   * identity the row was first published under.
   */
  #assertIdentityStable(operation: PendingOperation): void {
    const db = this.#db!
    const id = operation.id

    const known =
      db.get<{ route: string; topic: string; ordering_key: string; attributes: string }>(
        'SELECT route, topic, ordering_key, attributes FROM materialized_identity WHERE id = ?',
        [id],
      ) ??
      db.get<{ route: string; topic: string; ordering_key: string; attributes: string }>(
        'SELECT route, topic, ordering_key, attributes FROM manifest WHERE id = ? AND block_number > ? ORDER BY seq DESC LIMIT 1',
        [id, this.#foldedThrough],
      ) ??
      db.get<{ route: string; topic: string; ordering_key: string; attributes: string }>(
        'SELECT route, topic, ordering_key, attributes FROM materialized_baseline WHERE id = ? LIMIT 1',
        [id],
      )

    if (!known) return

    const attributes = stableAttributes(operation.attributes)
    if (
      known.route === operation.route &&
      known.topic === operation.topic &&
      known.ordering_key === operation.orderingKey &&
      known.attributes === attributes
    ) {
      return
    }

    const moved =
      known.route !== operation.route
        ? `route "${known.route}" → "${operation.route}"`
        : known.topic !== operation.topic
          ? `topic "${known.topic}" → "${operation.topic}"`
          : known.ordering_key !== operation.orderingKey
            ? `ordering key "${known.ordering_key}" → "${operation.orderingKey}"`
            : `attributes ${known.attributes} → ${attributes}`

    throw new PubsubTargetError(PUBSUB_ERROR_CODES.MATERIALIZED_ID_MOVED, [
      `Materialized row "${id}" changed its ${moved} between revisions.`,
      'A subscription filtered on the old attributes never receives a revision carrying the new ones, ' +
        'and a fork repair also uses the identity the row was first published with. Keep a materialized ' +
        'row’s topic, ordering key and attributes stable, or give the new shape a new id.',
    ])
  }

  /**
   * Without forks there is no manifest or payload baseline, but filter safety still needs one
   * durable identity per live materialized id. A delete ends that lifetime and frees the id.
   */
  #updateMaterializedIdentity(operation: PendingOperation): void {
    const db = this.#db!
    const id = operation.id

    if (operation.op === 'delete') {
      db.exec('DELETE FROM materialized_identity WHERE id = ?', [id])
      return
    }

    db.exec(
      `INSERT OR IGNORE INTO materialized_identity (id, route, topic, ordering_key, attributes)
       VALUES (?, ?, ?, ?, ?)`,
      [id, operation.route, operation.topic, operation.orderingKey, stableAttributes(operation.attributes)],
    )
  }

  /**
   * Finality advance: collapse newly-finalized materialized revisions into their baselines and
   * move META_FOLDED_THROUGH up. From then on the rows at or below it are dead to every read, and
   * so is the inverse of an id with no row above it. Deleting them is the expensive part, so
   * compaction does it later in small chunks instead of in this batch's transaction.
   *
   * Only rows above the previous mark are scanned: the target marks an operation rollbackable
   * only above the finalized head, and that head never moves back, so no live row is below it.
   */
  #foldFinalized(finalizedNumber: number, scanMaterialized: boolean): void {
    const db = this.#db!
    const previous = this.#foldedThrough

    if (scanMaterialized) {
      const latest = db.all<ManifestDbRow>(
        `SELECT m.* FROM manifest m
         WHERE m.mode = 'materialized' AND m.block_number > ? AND m.block_number <= ?
           AND m.seq = (
             SELECT MAX(seq) FROM manifest x
             WHERE x.topic = m.topic AND x.ordering_key = m.ordering_key AND x.id = m.id AND x.block_number <= ?
           )`,
        [previous, finalizedNumber, finalizedNumber],
      )

      for (const row of latest) {
        this.#saveBaseline(row)
      }
    }

    this.setMetaSync(META_FOLDED_THROUGH, String(finalizedNumber))
  }

  // ─── compaction ─────────────────────────────────────────────────────────────

  /**
   * Runs compaction one chunk per event loop turn, so batches and health checks get the
   * process between chunks. Every transaction here runs to its end without yielding, so a chunk
   * never lands inside another write.
   */
  #scheduleCompaction(): void {
    if (this.#compaction || !this.#db) return

    this.#compaction = setImmediate(() => {
      this.#compaction = undefined
      if (!this.#db) return

      try {
        if (this.#compactChunk()) this.#scheduleCompaction()
      } catch (error) {
        // The dead rows are invisible, so leaving them for the next fold to retry is safe.
        this.#logger?.warn({ error }, 'Failed to delete finalized rows from the PubSub state; will retry')
      }
    })
    // Leftover rows are also removed on the next open, so they must not keep the process alive.
    this.#compaction.unref()
  }

  /** Deletes up to one chunk of dead rows. Returns true when more may remain. */
  #compactChunk(): boolean {
    const db = this.#db!
    const through = this.#foldedThrough
    let deleted = 0

    this.#transaction('BEGIN IMMEDIATE', ROLLED_BACK.compact, () => {
      const rows = db.all<{ row_id: number; topic: string; ordering_key: string; id: string }>(
        'SELECT rowid AS row_id, topic, ordering_key, id FROM manifest WHERE block_number <= ? LIMIT ?',
        [through, COMPACTION_CHUNK_ROWS],
      )
      deleted = rows.length

      if (deleted > 0) {
        db.exec('DELETE FROM manifest WHERE rowid IN (SELECT value FROM json_each(?))', [
          JSON.stringify(rows.map((row) => row.row_id)),
        ])

        // Delete the inverses that no fork can use any more: those whose id has no manifest row
        // above `through`. Skip the join completely when this producer has never stored an inverse.
        if (this.#hasInverseRows) {
          db.exec(
            `DELETE FROM rollback_inverse
             WHERE (topic, ordering_key, id) IN (
               SELECT json_extract(value, '$[0]'), json_extract(value, '$[1]'), json_extract(value, '$[2]')
               FROM json_each(?)
             )
             AND NOT EXISTS (
               SELECT 1 FROM manifest m
               WHERE m.topic = rollback_inverse.topic
                 AND m.ordering_key = rollback_inverse.ordering_key
                 AND m.id = rollback_inverse.id
                 AND m.block_number > ?
             )`,
            [JSON.stringify(rows.map((row) => [row.topic, row.ordering_key, row.id])), through],
          )
        }
      }

      db.exec('DELETE FROM ledger_blocks WHERE number <= ?', [through])
    })

    return deleted === COMPACTION_CHUNK_ROWS
  }

  /**
   * Deletes every dead row now instead of chunk by chunk in the background.
   *
   * @internal
   */
  async compact(): Promise<void> {
    while (this.#db && this.#compactChunk()) {
      await new Promise((resolve) => setImmediate(resolve))
    }
  }

  /** The last finalized value of a materialized id — what a fork restores when no revision survives. */
  #saveBaseline(row: {
    route: string
    topic: string
    ordering_key: string
    id: string
    op: string
    attributes: string
    payload: Uint8Array | Buffer | null
    block_number: number
  }): void {
    const db = this.#db!

    if (row.op === 'delete') {
      // A deleted id is not live: dropping its baseline keeps the table bounded, and a later
      // fork that finds neither revision nor baseline compensates with a delete anyway.
      db.exec('DELETE FROM materialized_baseline WHERE topic = ? AND ordering_key = ? AND id = ?', [
        row.topic,
        row.ordering_key,
        row.id,
      ])

      return
    }

    db.exec(
      `INSERT INTO materialized_baseline (route, topic, ordering_key, id, op, attributes, payload, block_number)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?)
       ON CONFLICT (topic, ordering_key, id) DO UPDATE SET
         route = excluded.route, op = excluded.op, attributes = excluded.attributes,
         payload = excluded.payload, block_number = excluded.block_number
       WHERE excluded.block_number >= materialized_baseline.block_number`,
      [row.route, row.topic, row.ordering_key, row.id, row.op, row.attributes, row.payload, row.block_number],
    )
  }

  // ─── outbox ─────────────────────────────────────────────────────────────────

  async pending(): Promise<OutboxRow[]> {
    const rows = this.#db!.all<OutboxDbRow>('SELECT * FROM outbox ORDER BY row_id ASC')

    return rows.map((row) => ({
      rowId: row.row_id,
      route: row.route,
      topic: row.topic,
      op: row.op as PubsubOp,
      id: row.id,
      orderingKey: row.ordering_key,
      seq: row.seq,
      attributes: JSON.parse(row.attributes) as Record<string, string>,
      payload: asBytes(row.payload),
    }))
  }

  async confirm(rowIds: number[]): Promise<void> {
    if (!rowIds.length) return

    const db = this.#db!
    const ranges = coalesceRowIdRanges(rowIds)

    this.#transaction('BEGIN IMMEDIATE', ROLLED_BACK.confirm, () => {
      for (const [lo, hi] of ranges) {
        if (lo === hi) {
          db.exec('DELETE FROM outbox WHERE row_id = ?', [lo])
        } else {
          db.exec('DELETE FROM outbox WHERE row_id BETWEEN ? AND ?', [lo, hi])
        }
      }
    })
  }

  async stats(): Promise<{ outbox: number; manifest: number }> {
    const db = this.#db!

    const manifest = db.get<{ n: number }>('SELECT COUNT(*) AS n FROM manifest WHERE block_number > ?', [
      this.#foldedThrough,
    ])

    return {
      outbox: db.get<{ n: number }>('SELECT COUNT(*) AS n FROM outbox')?.n ?? 0,
      manifest: manifest?.n ?? 0,
    }
  }

  // ─── fork (CN-35) ───────────────────────────────────────────────────────────

  async fork(canonicalBlocks: BlockCursor[]): Promise<BlockCursor | null> {
    const db = this.#db!

    const persisted = await this.getCursor()
    const finalized = persisted?.finalized ?? undefined
    const safe = await resolveForkCursor(this.#records(finalized), canonicalBlocks)

    // Dead end: nothing local proves which published operations are canonical, so fold the
    // ENTIRE rollbackable manifest back to the finalized baselines and stop. Fail-closed —
    // if the fork invalidated the finalized floor itself, the consumer needs a rebuild.
    const rollbackTo = safe ?? finalized ?? null
    const floor = rollbackTo?.number ?? -1

    this.#transaction('BEGIN IMMEDIATE', ROLLED_BACK.fork, () => {
      const compensations = this.#compensate(floor)
      this.#logger?.debug(
        `fork at block ${floor}: ${compensations} compensating operation(s) enqueued${safe ? '' : ' (dead-end fork)'}`,
      )

      db.exec('DELETE FROM manifest WHERE block_number > ?', [floor])
      db.exec('DELETE FROM ledger_blocks WHERE number > ?', [floor])
      db.exec(
        `DELETE FROM rollback_inverse
         WHERE NOT EXISTS (
           SELECT 1 FROM manifest m
           WHERE m.topic = rollback_inverse.topic
             AND m.ordering_key = rollback_inverse.ordering_key
             AND m.id = rollback_inverse.id
             AND m.block_number > ?
         )`,
        [this.#foldedThrough],
      )

      if (rollbackTo) {
        this.#saveCursor(rollbackTo, finalized ?? null)
      }
    })

    return safe
  }

  /**
   * One rule per id: fold away the orphaned revision suffix and publish whatever state
   * remains at the safe cursor — the surviving revision, else the finalized baseline, else
   * the route's stored inverse (a delete by default).
   */
  #compensate(floor: number): number {
    const db = this.#db!
    // Rows at or below this mark are already folded and wait for compaction: none is read here.
    const folded = this.#foldedThrough

    const orphaned = db.all<ManifestDbRow>(
      `SELECT * FROM manifest WHERE block_number > ? ORDER BY topic, ordering_key, id, seq ASC`,
      [Math.max(floor, folded)],
    )
    if (!orphaned.length) return 0

    const groups = new Map<string, ManifestDbRow[]>()
    for (const row of orphaned) {
      const key = identityKey(row.topic, row.ordering_key, row.id)
      const group = groups.get(key)
      if (group) {
        group.push(row)
      } else {
        groups.set(key, [row])
      }
    }

    let enqueued = 0

    for (const rows of groups.values()) {
      const newest = rows[rows.length - 1]

      const surviving = db.get<ManifestDbRow>(
        `SELECT * FROM manifest
         WHERE topic = ? AND ordering_key = ? AND id = ? AND block_number <= ? AND block_number > ?
         ORDER BY seq DESC LIMIT 1`,
        [newest.topic, newest.ordering_key, newest.id, floor, folded],
      )

      if (surviving) {
        // A write-once event that also exists below the fork point is still canonical there —
        // consumers hold it and nothing needs repairing.
        if (surviving.mode !== 'materialized') continue

        this.#enqueueCompensation({
          route: surviving.route,
          topic: surviving.topic,
          orderingKey: surviving.ordering_key,
          op: surviving.op as PubsubOp,
          id: surviving.id,
          attributes: surviving.attributes,
          payload: asBytes(surviving.payload),
          blockNumber: surviving.block_number,
        })
        enqueued++
        continue
      }

      const baseline = db.get<{
        route: string
        op: string
        attributes: string
        payload: Uint8Array | Buffer | null
        block_number: number
      }>(
        'SELECT route, op, attributes, payload, block_number FROM materialized_baseline WHERE topic = ? AND ordering_key = ? AND id = ?',
        [newest.topic, newest.ordering_key, newest.id],
      )

      if (baseline) {
        this.#enqueueCompensation({
          route: baseline.route,
          topic: newest.topic,
          orderingKey: newest.ordering_key,
          op: baseline.op as PubsubOp,
          id: newest.id,
          attributes: baseline.attributes,
          payload: asBytes(baseline.payload),
          blockNumber: baseline.block_number,
        })
        enqueued++
        continue
      }

      const inverse = db.get<{ route: string; op: string; payload: Uint8Array | Buffer | null }>(
        'SELECT route, op, payload FROM rollback_inverse WHERE topic = ? AND ordering_key = ? AND id = ?',
        [newest.topic, newest.ordering_key, newest.id],
      )

      // Attributes come from the orphaned operation itself, so the compensation passes the
      // same subscription filters as the operation it repairs (RP-44).
      this.#enqueueCompensation({
        route: inverse?.route ?? newest.route,
        topic: newest.topic,
        orderingKey: newest.ordering_key,
        op: (inverse?.op as PubsubOp) ?? 'delete',
        id: newest.id,
        attributes: newest.attributes,
        payload: inverse ? asBytes(inverse.payload) : asBytes(newest.payload),
        blockNumber: Math.max(floor, 0),
      })
      enqueued++
    }

    return enqueued
  }

  #enqueueCompensation(compensation: {
    route: string
    topic: string
    orderingKey: string
    op: PubsubOp
    id: string
    attributes: string
    payload: Uint8Array
    blockNumber: number
  }): void {
    // Compensations take the producer's next number: never a reused or rewound one, so a
    // repair always dominates the operation it repairs.
    const seq = this.#nextSeq(compensation)

    this.#db!.exec(
      `INSERT INTO outbox (route, topic, op, id, ordering_key, seq, attributes, payload, block_number)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      [
        compensation.route,
        compensation.topic,
        compensation.op,
        compensation.id,
        compensation.orderingKey,
        seq,
        compensation.attributes,
        asBlob(compensation.payload),
        compensation.blockNumber,
      ],
    )
  }

  /**
   * The block ledger IS the rollback chain — one record, newest blocks last, plus the
   * persisted finalized floor `resolveForkCursor` refuses to walk past.
   */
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
    clearImmediate(this.#compaction)
    this.#compaction = undefined

    // Releases the exclusive lock — a restart in the same process must be able to reopen it.
    this.#db?.close()
    this.#db = undefined
    this.#logger = undefined
  }
}
