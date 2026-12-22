import { BlockCursor, RollbackRecord, TargetState, normalizeFinalized, resolveForkCursor } from '~/core/index.js'
import { SqliteOptions, SqliteSync, isStorageFailure, loadSqlite, rollbackQuietly } from '~/drivers/sqlite/sqlite.js'

import { PUBSUB_ERROR_CODES, PubsubTargetError } from './errors.js'
import { MAX_SEQUENCE_VALUE } from './protocol.js'

export const META_SCHEMA_VERSION = 'schema_version'
const META_SEQUENCE = 'sequence'
const META_CURSOR_KEY = 'cursor_key'
/**
 * The highest finalized block whose rollback data no fork can need any more. Every read skips
 * the `ledger_blocks` rows at or below it.
 */
export const META_FOLDED_THROUGH = 'folded_through'

/**
 * What a rolled-back transaction means for whoever reads E2426. `confirm` runs after the
 * batch is on the wire, so the one message that fits every site would tell an operator the
 * opposite of what happened and invite a replay.
 */
export const ROLLED_BACK = {
  schema: 'The state file is unchanged.',
  commit: 'The batch was rolled back and nothing was published.',
  confirm:
    'The batch was already published — only its outbox acknowledgement was rolled back, so those ' +
    'rows stay queued and will be delivered again.',
  fork: 'The fork compensation was rolled back, so the state still describes the pre-fork chain.',
} as const

/**
 * An unambiguous key for a composite identity. A separator-joined string is not one:
 * `("a", "b c")` and `("a b", "c")` collide, and for a fork that means two orphaned rows
 * folding into one group — one compensation published where two are owed.
 */
export const identityKey = (...parts: string[]) => JSON.stringify(parts)

export function asBlob(value: Uint8Array): Buffer {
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

export type ForkTarget = {
  /** The newest stored block that is on the canonical chain, or `null` on a dead-end fork. */
  safe: BlockCursor | null
  finalized: BlockCursor | undefined
  /** The cursor to store: `safe`, or the finalized block on a dead-end fork. */
  rollbackTo: BlockCursor | null
  /** The block number of `rollbackTo`, or -1: every operation above it is orphaned. */
  floor: number
}

/**
 * The SQLite file of a Pub/Sub state, with the parts that every state implementation needs in the
 * same form: the single-writer lock, the write transaction, the sequence counter, and the
 * `meta`, `cursor` and `ledger_blocks` tables. How the outbox and the rollback manifest are
 * stored is up to each implementation.
 */
export class SqliteStateFile {
  readonly db: SqliteSync
  readonly path: string
  /** False once a rollback could not run: the connection may still hold an open transaction. */
  #unwound = true
  /** The last sequence number handed out in the open write transaction, not yet stored. */
  #stagedSeq?: number

  private constructor(db: SqliteSync, path: string) {
    this.db = db
    this.path = path
  }

  /**
   * Opens the connection. A live producer holds the file in exclusive locking mode, so a second
   * one already fails here when the driver sets WAL mode (`enableWAL`, on by default).
   */
  static async open({
    path,
    load = loadSqlite,
    enableWAL,
  }: SqliteOptions & { load?: (options: SqliteOptions) => Promise<SqliteSync> }): Promise<SqliteStateFile> {
    try {
      return new SqliteStateFile(await load({ path, enableWAL }), path)
    } catch (e) {
      if (isLockError(e)) throw lockedError(path, e)

      throw new PubsubTargetError(PUBSUB_ERROR_CODES.STATE_UNAVAILABLE, [
        `Cannot open the PubSub state file at "${path}": ${e instanceof Error ? e.message : String(e)}`,
        'The state is the producer’s sequencer — it must live on a persistent volume, not ephemeral container storage.',
      ])
    }
  }

  /** Runs setup statements that fail with `database is locked` when another producer holds the file. */
  pragmas(statements: string[]): void {
    try {
      for (const statement of statements) {
        this.db.exec(statement)
      }
    } catch (e) {
      if (isLockError(e)) throw lockedError(this.path, e)

      throw e
    }
  }

  /**
   * Exclusive locking mode makes the invariant an OS-level fact rather than a convention:
   * a second producer on the same file fails here, instead of silently double-assigning
   * sequence numbers that a conforming consumer would discard as duplicates.
   */
  lock(): void {
    try {
      this.db.exec('PRAGMA locking_mode = EXCLUSIVE;')
      this.db.exec('BEGIN IMMEDIATE')
      this.db.exec('COMMIT')
    } catch (e) {
      throw lockedError(this.path, e)
    }
  }

  /** Creates the tables every implementation shares. Call inside the schema transaction. */
  createSharedTables(): void {
    this.db.exec('CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT)')
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS cursor (
        id          TEXT PRIMARY KEY,
        latest      TEXT,
        finalized   TEXT,
        updated_at  INTEGER
      )`)
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS ledger_blocks (
        number     INTEGER PRIMARY KEY,
        hash       TEXT,
        timestamp  INTEGER
      )`)
  }

  /**
   * The single write path. On failure the transaction is unwound and the caller sees the
   * failure that caused it: SQLite has already aborted the transaction itself for a full or
   * failing volume, and a bare `ROLLBACK` would throw over the top of the real error.
   */
  transaction<T>(begin: 'BEGIN' | 'BEGIN IMMEDIATE', rolledBack: string, body: () => T): T {
    // A rollback that could not run at all left the transaction open. Clearing it here keeps
    // the next BEGIN from failing over the top of that error, one call late.
    if (!this.#unwound) {
      this.#unwound = rollbackQuietly(this.db)
    }

    try {
      this.db.exec(begin)
      const result = body()
      if (this.#stagedSeq !== undefined) {
        this.setMeta(META_SEQUENCE, String(this.#stagedSeq))
      }
      this.db.exec('COMMIT')

      return result
    } catch (e) {
      this.#unwound = rollbackQuietly(this.db)

      throw this.#storageError(e, rolledBack)
    } finally {
      this.#stagedSeq = undefined
    }
  }

  /** A full or unreadable volume is the store failing, not the batch — say so by that name. */
  #storageError(e: unknown, rolledBack: string): unknown {
    if (!isStorageFailure(e)) return e

    const error = new PubsubTargetError(PUBSUB_ERROR_CODES.STATE_WRITE_FAILED, [
      `The PubSub state at "${this.path}" could not be written: ` + (e instanceof Error ? e.message : String(e)),
      `${rolledBack} The state is the producer’s sequencer — check the free space and the ` +
        'health of the volume that holds it.',
    ])
    error.cause = e

    return error
  }

  /**
   * One producer-wide version counter, independent of topics and ordering keys. Counted in
   * memory and stored once, just before the transaction commits, so a rollback discards it.
   * Call only inside a `transaction` body: only `transaction` stores the counter.
   */
  nextSeq(context: { route: string; topic: string }): number {
    const current = this.#stagedSeq ?? Number(this.getMeta(META_SEQUENCE) ?? '0')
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

  getMeta(key: string): string | undefined {
    return this.db.get<{ value: string }>('SELECT value FROM meta WHERE key = ?', [key])?.value
  }

  setMeta(key: string, value: string): void {
    this.db.exec('INSERT INTO meta (key, value) VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value', [
      key,
      value,
    ])
  }

  /** The schema version stamped on the file, or nothing when the file holds no state yet. */
  schemaVersion(): string | undefined {
    const hasMeta = this.db.get("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'meta'")

    return hasMeta ? this.getMeta(META_SCHEMA_VERSION) : undefined
  }

  /** Marks a file that started empty as this producer's, with its sequence at zero. */
  stamp(schemaVersion: string, cursorKey: string): void {
    this.setMeta(META_SCHEMA_VERSION, schemaVersion)
    this.setMeta(META_SEQUENCE, '0')
    this.setMeta(META_CURSOR_KEY, cursorKey)
  }

  /**
   * A state file is one producer's sequencer, not a shared cache. The outbox, the manifest
   * and the counter are producer-wide — only the cursor row is keyed — so opening another
   * pipe's file would report a clean warm start while inheriting its unpublished operations.
   */
  assertSameProducer(cursorKey: string): void {
    const storedKey = this.getMeta(META_CURSOR_KEY)
    if (storedKey !== undefined && storedKey !== cursorKey) {
      throw new PubsubTargetError(PUBSUB_ERROR_CODES.STATE_IDENTITY_MISMATCH, [
        `The PubSub state at "${this.path}" belongs to producer "${storedKey}", but this pipe ` +
          `binds "${cursorKey}".`,
        'One state file per producer: its outbox, manifest and sequence counters are producer-wide, so ' +
          'adopting this one would publish another producer’s pending operations under this pipe’s identity.',
      ])
    }

    // Written on first open of a file that predates these keys, so the checks bind from now on.
    if (storedKey === undefined) this.setMeta(META_CURSOR_KEY, cursorKey)
  }

  getCursor(cursorKey: string): TargetState | undefined {
    const row = this.db.get<{ latest: string; finalized: string | null }>(
      'SELECT latest, finalized FROM cursor WHERE id = ?',
      [cursorKey],
    )
    if (!row?.latest) return

    // The finalized floor is handed back explicitly — the source seeds its monotonic
    // watermark from it, and `null` has to state the absence rather than omit it (RP-3).
    return {
      latest: JSON.parse(row.latest) as BlockCursor,
      finalized: normalizeFinalized(row.finalized ? (JSON.parse(row.finalized) as BlockCursor) : undefined) ?? null,
    }
  }

  /** Without a `finalized` the stored one stays: a missing report does not make a final block rollbackable again. */
  saveCursor(cursorKey: string, cursor: BlockCursor, finalized: BlockCursor | null): void {
    this.db.exec(
      `INSERT INTO cursor (id, latest, finalized, updated_at) VALUES (?, ?, ?, ?)
       ON CONFLICT (id) DO UPDATE SET
         latest = excluded.latest,
         finalized = COALESCE(excluded.finalized, cursor.finalized),
         updated_at = excluded.updated_at`,
      [cursorKey, JSON.stringify(cursor), finalized ? JSON.stringify(finalized) : null, Date.now()],
    )
  }

  /** Stores the source's unfinalized blocks: the chain a fork is resolved against. */
  saveLedger(blocks: BlockCursor[]): void {
    for (const block of blocks) {
      this.db.exec(
        `INSERT INTO ledger_blocks (number, hash, timestamp) VALUES (?, ?, ?)
         ON CONFLICT (number) DO UPDATE SET hash = excluded.hash, timestamp = excluded.timestamp`,
        [block.number, block.hash ?? null, block.timestamp ?? null],
      )
    }
  }

  /**
   * Finds where a fork rolls back to. On a dead end nothing local proves which published
   * operations are canonical, so the target is the finalized block: every rollbackable operation
   * is compensated. Fail-closed — if the fork invalidated the finalized block itself, the
   * consumer needs a rebuild.
   */
  async resolveFork({
    cursorKey,
    foldedThrough,
    canonicalBlocks,
  }: {
    cursorKey: string
    foldedThrough: number
    canonicalBlocks: BlockCursor[]
  }): Promise<ForkTarget> {
    const finalized = this.getCursor(cursorKey)?.finalized ?? undefined
    const safe = await resolveForkCursor(this.#rollbackRecords(foldedThrough, finalized), canonicalBlocks)
    const rollbackTo = safe ?? finalized ?? null

    return { safe, finalized, rollbackTo, floor: rollbackTo?.number ?? -1 }
  }

  /**
   * The block ledger IS the rollback chain — one record, newest blocks last, plus the
   * persisted finalized floor `resolveForkCursor` refuses to walk past.
   */
  async *#rollbackRecords(foldedThrough: number, finalized?: BlockCursor): AsyncIterable<RollbackRecord> {
    const blocks = this.db.all<{ number: number; hash: string | null; timestamp: number | null }>(
      'SELECT number, hash, timestamp FROM ledger_blocks WHERE number > ? ORDER BY number DESC',
      [foldedThrough],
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

  /** Releases the exclusive lock — a restart in the same process must be able to reopen the file. */
  close(): void {
    this.db.close()
  }
}
