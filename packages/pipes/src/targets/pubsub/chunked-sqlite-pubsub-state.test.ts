import { deflateRawSync, inflateRawSync } from 'node:zlib'

import { describe, expect } from 'vitest'

import { BlockCursor } from '~/core/index.js'
import { SqliteOptions, SqliteSync, loadSqlite } from '~/drivers/sqlite/sqlite.js'
import { testLogger } from '~/testing/index.js'

import { type PayloadCodec, rawPayloadCodec } from './chunk-format.js'
import {
  CHUNKED_SCHEMA_VERSION,
  ChunkedSqlitePubsubState,
  ChunkedSqlitePubsubStateOptions,
  INTERNAL_MAX_CHUNK_BYTES,
} from './chunked-sqlite-pubsub-state.js'
import { PUBSUB_ERROR_CODES } from './errors.js'
import { MAX_SEQUENCE_VALUE, toBytes } from './protocol.js'
import {
  CommitInput,
  INTERNAL_DRIVER,
  OutboxRow,
  PendingOperation,
  PubsubState,
  SqlitePubsubState,
} from './pubsub-state.js'
import { pubsubTarget } from './pubsub-target.js'
import { FakePublisher, FaultyDriver, makeBatchContext, withStatePath } from './test-support.js'

const PIPE = 'pipe-1'

const deflateCodec: PayloadCodec = {
  name: 'deflate-test',
  compress: (data) => deflateRawSync(data, { level: 1 }),
  decompress: (data) => inflateRawSync(data),
}

function block(number: number, hash = `0x${number.toString(16)}`): BlockCursor {
  return { number, hash, timestamp: 1_700_000_000 + number }
}

function op(id: string, blockNumber: number, overrides: Partial<PendingOperation> = {}): PendingOperation {
  return {
    route: 'instructions',
    topic: 'us-solana-instructions',
    orderingKey: '',
    mode: 'event',
    op: 'upsert',
    id,
    idSource: 'generated',
    attributes: { table: 'instructions', chain: 'solana' },
    payload: toBytes(`{"id":"${id}","block":${blockNumber}}`),
    blockNumber,
    rollbackable: true,
    ...overrides,
  }
}

function batch(operations: PendingOperation[], head: number, finalized: number | null = null): CommitInput {
  const first = Math.min(head, ...operations.map((operation) => operation.blockNumber))

  return {
    operations,
    ledger: Array.from({ length: head - first + 1 }, (_, i) => block(first + i)),
    cursor: block(head),
    finalized: finalized === null ? null : block(finalized),
    forkCapable: true,
  }
}

function summary(rows: OutboxRow[]) {
  return rows.map(({ seq, op, id, payload }) => ({ seq, op, id, body: Buffer.from(payload).toString() }))
}

const seqs = (rows: OutboxRow[]) => rows.map((row) => row.seq)

type OpenOptions = Partial<ChunkedSqlitePubsubStateOptions> & { cursorKey?: string; allowColdStart?: boolean }

const it = withStatePath.extend<{
  /** Every statement the states of the test ran, in order. */
  executed: string[]
  /** A state on the test's file, closed when the test ends. `open` is still the caller's to call. */
  create: (options?: Partial<ChunkedSqlitePubsubStateOptions>) => ChunkedSqlitePubsubState
  /** A state that is already open. Close it before opening the file again. */
  open: (options?: OpenOptions) => Promise<ChunkedSqlitePubsubState>
  /** The default state on the same file, closed when the test ends. */
  defaultState: SqlitePubsubState
  /** The names of the tables in the test's file. Call it only while no state holds the file open. */
  tableNames: () => Promise<string[]>
}>({
  executed: async ({}, use) => {
    await use([])
  },
  create: async ({ statePath, executed }, use) => {
    const created: ChunkedSqlitePubsubState[] = []
    const recording = async (options: SqliteOptions): Promise<SqliteSync> => {
      const db = await loadSqlite(options)
      const record = (sql: string) => executed.push(sql.replace(/\s+/g, ' ').trim())

      return {
        get: (sql, params) => (record(sql), db.get(sql, params)),
        all: (sql, params) => (record(sql), db.all(sql, params)),
        exec: (sql, params) => (record(sql), db.exec(sql, params)),
        stream: (sql, params) => db.stream(sql, params),
        close: () => db.close(),
      }
    }

    await use((options = {}) => {
      const state = new ChunkedSqlitePubsubState({ path: statePath, [INTERNAL_DRIVER]: recording, ...options })
      created.push(state)

      return state
    })

    for (const state of created) {
      await state.close()
    }
  },
  open: async ({ create }, use) => {
    await use(async ({ cursorKey = PIPE, allowColdStart = true, ...options } = {}) => {
      const state = create(options)
      await state.open({ cursorKey, logger: testLogger(), allowColdStart })

      return state
    })
  },
  defaultState: async ({ statePath }, use) => {
    const state = new SqlitePubsubState({ path: statePath })

    await use(state)

    await state.close()
  },
  tableNames: async ({ statePath }, use) => {
    // A state cannot open the file while another connection is open, so each read closes its own.
    const stillOpen = new Set<SqliteSync>()

    await use(async () => {
      const db = await loadSqlite({ path: statePath })
      stillOpen.add(db)

      const tables = db.all<{ name: string }>("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
      db.close()
      stillOpen.delete(db)

      return tables.map((table) => table.name)
    })

    for (const db of stillOpen) {
      db.close()
    }
  },
})

describe('ChunkedSqlitePubsubState', () => {
  describe('open', () => {
    it('reports a cold start and stamps the file', async ({ create }) => {
      const state = create()

      const opened = await state.open({ cursorKey: PIPE, logger: testLogger() })

      expect(opened).toEqual({ coldStart: true })
      expect(await state.getMeta('schema_version')).toBe(CHUNKED_SCHEMA_VERSION)
      expect(await state.getCursor()).toBeUndefined()
    })

    it('opens a stamped file warm, with its cursor', async ({ open, create }) => {
      const first = await open()
      await first.commit(batch([], 12, 10))
      await first.close()
      const second = create()

      const opened = await second.open({ cursorKey: PIPE, logger: testLogger(), allowColdStart: false })

      expect(opened).toEqual({ coldStart: false })
      expect(await second.getCursor()).toEqual({ latest: block(12), finalized: block(10) })
    })

    it('leaves a new file unstamped when a cold start is not allowed', async ({ create }) => {
      const refused = create()
      await refused.open({ cursorKey: PIPE, logger: testLogger(), allowColdStart: false })
      await refused.close()
      const again = create()

      const opened = await again.open({ cursorKey: PIPE, logger: testLogger(), allowColdStart: false })

      expect(opened).toEqual({ coldStart: true })
    })

    it('refuses the file of another producer, and releases it', async ({ open }) => {
      await (await open()).close()

      await expect(open({ cursorKey: 'other-pipe' })).rejects.toMatchObject({
        code: PUBSUB_ERROR_CODES.STATE_IDENTITY_MISMATCH,
      })
      await expect(open()).resolves.toBeDefined()
    })

    it('refuses a file that another state holds open', async ({ open }) => {
      await open()

      await expect(open()).rejects.toMatchObject({ code: PUBSUB_ERROR_CODES.STATE_LOCKED })
    })

    it('refuses a file of the default state and adds no table to it', async ({ open, defaultState, tableNames }) => {
      await defaultState.open({ cursorKey: PIPE, logger: testLogger() })
      await defaultState.close()
      const tablesBefore = await tableNames()

      await expect(open()).rejects.toMatchObject({ code: PUBSUB_ERROR_CODES.STATE_SCHEMA_VERSION })

      expect(await tableNames()).toEqual(tablesBefore)
    })

    it('writes a file that the default state refuses and adds no table to', async ({
      open,
      defaultState,
      tableNames,
    }) => {
      await (await open()).close()
      const tablesBefore = await tableNames()

      await expect(defaultState.open({ cursorKey: PIPE, logger: testLogger() })).rejects.toMatchObject({
        code: PUBSUB_ERROR_CODES.STATE_SCHEMA_VERSION,
      })

      expect(await tableNames()).toEqual(tablesBefore)
    })

    it('refuses, at open, a file that holds chunks of a codec it was not given', async ({ open }) => {
      const compressing = await open({ codec: deflateCodec })
      await compressing.commit(batch([op('a', 10)], 10))
      await compressing.close()

      await expect(open()).rejects.toMatchObject({
        code: PUBSUB_ERROR_CODES.STATE_CODEC_UNKNOWN,
        message: expect.stringContaining('"deflate-test"'),
      })
    })

    it('reads uncompressed chunks after a codec is configured', async ({ open }) => {
      const plain = await open({ codec: rawPayloadCodec })
      await plain.commit(batch([op('a', 10)], 10))
      await plain.close()

      const compressing = await open({ codec: deflateCodec })

      expect(seqs(await compressing.pending())).toEqual([1])
    })

    it('refuses a custom codec that takes the name of the uncompressed format', async ({ open, create }) => {
      const plain = await open()
      await plain.commit(batch([op('a', 10)], 10))
      await plain.close()

      const createWithTakenName = () => create({ codec: { ...deflateCodec, name: 'raw' } })

      expect(createWithTakenName).toThrow(
        expect.objectContaining({ code: PUBSUB_ERROR_CODES.STATE_CODEC_NAME_RESERVED }),
      )
      expect(seqs(await (await open()).pending())).toEqual([1])
    })
  })

  describe('commit and pending', () => {
    it('numbers the operations of all batches in one sequence, and returns them in that order', async ({ open }) => {
      const state = await open()
      await state.pending()

      await state.commit(batch([op('a', 10), op('b', 10)], 10))
      await state.commit(batch([op('c', 11)], 11))

      expect(summary(await state.pending())).toEqual([
        { seq: 1, op: 'upsert', id: 'a', body: '{"id":"a","block":10}' },
        { seq: 2, op: 'upsert', id: 'b', body: '{"id":"b","block":10}' },
        { seq: 3, op: 'upsert', id: 'c', body: '{"id":"c","block":11}' },
      ])
      expect(await state.stats()).toEqual({ outbox: 3, manifest: 3 })
    })

    it('returns a committed batch without reading it back from the file', async ({ open, executed }) => {
      const state = await open()
      // What a target does at startup: it reads the outbox a crash may have left.
      await state.pending()
      executed.length = 0

      await state.commit(batch([op('a', 10)], 10))
      const pending = await state.pending()

      expect(seqs(pending)).toEqual([1])
      expect(executed.filter((sql) => sql.startsWith('SELECT') && sql.includes('outbox_chunks'))).toEqual([])
    })

    it.for([
      ['uncompressed', rawPayloadCodec],
      ['compressed', deflateCodec],
    ] as const)('returns the same rows after a restart, %s', async ([, codec], { open }) => {
      const state = await open({ codec })
      await state.commit(
        batch([op('a', 10, { orderingKey: 'key-a' }), op('b', 11, { op: 'delete', attributes: {} })], 11),
      )
      const before = await state.pending()
      await state.close()

      const after = await (await open({ codec })).pending()

      const comparable = (rows: OutboxRow[]) =>
        rows.map(({ rowId, route, topic, op, id, orderingKey, seq, attributes, payload }) => ({
          rowId,
          route,
          topic,
          op,
          id,
          orderingKey,
          seq,
          attributes,
          payload: [...payload],
        }))
      expect(comparable(after)).toEqual(comparable(before))
      expect(seqs(after)).toEqual([1, 2])
    })

    it('keeps only rollbackable operations for a fork', async ({ open }) => {
      const state = await open()

      await state.commit(batch([op('final', 9, { rollbackable: false }), op('open', 10)], 10, 9))

      expect(await state.stats()).toEqual({ outbox: 2, manifest: 1 })
    })

    it('stores nothing of a batch with a materialized operation (E2430)', async ({ open }) => {
      const state = await open()

      const refused = state.commit(batch([op('a', 10), op('b', 10, { mode: 'materialized' })], 10))

      await expect(refused).rejects.toMatchObject({ code: PUBSUB_ERROR_CODES.UNSUPPORTED_ROUTE_MODE })
      expect(await state.stats()).toEqual({ outbox: 0, manifest: 0 })
      expect(await state.getCursor()).toBeUndefined()
      await state.commit(batch([op('c', 11)], 11))
      expect(seqs(await state.pending())).toEqual([1])
    })

    it('refuses to number an operation past the last sequence value', async ({ open }) => {
      const state = await open()
      await state.setMeta('sequence', String(MAX_SEQUENCE_VALUE))

      await expect(state.commit(batch([op('a', 10)], 10))).rejects.toMatchObject({
        code: PUBSUB_ERROR_CODES.SEQUENCE_EXHAUSTED,
      })
    })

    it('rolls the batch back and reports a failed state write when the volume is full', async ({
      create,
      statePath,
    }) => {
      const driver = new FaultyDriver()
      driver.faultOn = (sql) =>
        sql.startsWith('INSERT INTO outbox_chunks')
          ? {
              error: Object.assign(new Error('database or disk is full'), { code: 'SQLITE_FULL' }),
              selfRollback: false,
            }
          : undefined
      const state = create({ [INTERNAL_DRIVER]: driver.load })
      await state.open({ cursorKey: PIPE, logger: testLogger() })

      await expect(state.commit(batch([op('a', 10)], 10))).rejects.toMatchObject({
        code: PUBSUB_ERROR_CODES.STATE_WRITE_FAILED,
        message: expect.stringContaining(statePath),
      })
      expect(await state.getCursor()).toBeUndefined()
      expect(await state.getMeta('sequence')).toBe('0')
    })
  })

  describe('confirm', () => {
    it('deletes a fully confirmed batch without reading its payload', async ({ open, executed }) => {
      const state = await open()
      await state.commit(batch([op('a', 10), op('b', 10), op('c', 10)], 10))
      executed.length = 0

      await state.confirm([1, 2, 3])

      expect(executed.filter((sql) => sql.includes('payload'))).toEqual([])
      expect(await state.pending()).toEqual([])
      expect(await state.stats()).toMatchObject({ outbox: 0 })
    })

    it('takes the ids of a batch in any order, with repeats', async ({ open }) => {
      const state = await open()
      await state.commit(batch([op('a', 10), op('b', 10), op('c', 10)], 10))

      await state.confirm([3, 1, 3, 2, 1])

      expect(await state.stats()).toMatchObject({ outbox: 0 })
    })

    it.for([
      { confirmed: [1, 2], left: [3, 4, 5] },
      { confirmed: [4], left: [1, 2, 3, 5] },
      { confirmed: [5, 1, 1], left: [2, 3, 4] },
      // Row 2 repeats, and 3 is the only other id: counting ids instead of rows would drop the whole chunk.
      { confirmed: [2, 2, 3, 2, 3], left: [1, 4, 5] },
    ])('keeps the rows that were not confirmed: $confirmed', async ({ confirmed, left }, { open }) => {
      const state = await open({ codec: deflateCodec })
      await state.commit(
        batch(
          [1, 2, 3, 4, 5].map((n) => op(`row-${n}`, 10)),
          10,
        ),
      )

      await state.confirm(confirmed)

      expect(seqs(await state.pending())).toEqual(left)
      expect(await state.stats()).toMatchObject({ outbox: left.length })
      await state.close()
      expect(seqs(await (await open({ codec: deflateCodec })).pending())).toEqual(left)
    })

    it('confirms the rest of a batch that was confirmed in part', async ({ open }) => {
      const state = await open()
      await state.commit(
        batch(
          [1, 2, 3, 4, 5].map((n) => op(`row-${n}`, 10)),
          10,
        ),
      )
      await state.confirm([2, 4])

      await state.confirm([1, 3])
      expect(seqs(await state.pending())).toEqual([5])
      await state.confirm([5])

      expect(await state.pending()).toEqual([])
      expect(await state.stats()).toMatchObject({ outbox: 0 })
    })

    it('changes nothing when the ids were confirmed before', async ({ open }) => {
      const state = await open()
      await state.commit(batch([op('a', 10), op('b', 10), op('c', 10)], 10))
      await state.confirm([2])

      await state.confirm([2])

      expect(seqs(await state.pending())).toEqual([1, 3])
    })

    it('removes confirmed rows from every batch that holds one', async ({ open }) => {
      const state = await open()
      await state.commit(batch([op('a', 10), op('b', 10), op('c', 10)], 10))
      await state.commit(batch([op('d', 11), op('e', 11), op('f', 11)], 11))

      await state.confirm([2, 3, 4])

      expect(seqs(await state.pending())).toEqual([1, 5, 6])
      await state.close()
      expect(seqs(await (await open()).pending())).toEqual([1, 5, 6])
    })
  })

  describe('chunk size limit', () => {
    /** Two of the test's rows fit in a chunk, three do not. */
    const limit = { [INTERNAL_MAX_CHUNK_BYTES]: 400 }

    const chunkInserts = (executed: string[], table: string) =>
      executed.filter((sql) => sql.startsWith(`INSERT INTO ${table}`)).length

    it('splits a batch above the limit, and confirms it over several calls', async ({ open, executed }) => {
      const state = await open(limit)
      await state.commit(
        batch(
          [1, 2, 3, 4, 5].map((n) => op(`row-${n}`, 10)),
          10,
        ),
      )
      expect(chunkInserts(executed, 'outbox_chunks')).toBe(3)
      expect(chunkInserts(executed, 'event_manifest_chunks')).toBe(3)

      await state.confirm([1, 2, 4])

      expect(seqs(await state.pending())).toEqual([3, 5])
      await state.close()
      const reopened = await open(limit)
      expect(seqs(await reopened.pending())).toEqual([3, 5])
      await reopened.confirm([3, 5])
      expect(await reopened.stats()).toEqual({ outbox: 0, manifest: 5 })
    })

    it('splits the compensations of a fork that orphans several batches', async ({ open, executed }) => {
      const state = await open(limit)
      for (const number of [10, 11, 12, 13, 14]) {
        await state.commit(batch([op(`b${number}`, number)], number, 9))
      }
      await state.confirm([1, 2, 3, 4, 5])
      executed.length = 0

      await state.fork([block(9)])

      expect(chunkInserts(executed, 'outbox_chunks')).toBe(3)
      await state.close()
      const reopened = await open(limit)
      const compensated = (await reopened.pending()).map((row) => row.id)
      expect(compensated).toEqual(['b10', 'b11', 'b12', 'b13', 'b14'])
      await reopened.confirm([6, 7, 8, 9, 10])
      expect(await reopened.stats()).toEqual({ outbox: 0, manifest: 0 })
    })
  })

  describe('finality', () => {
    it('drops the stored operations and ledger blocks of batches that became final', async ({ open, statePath }) => {
      const state = await open()
      await state.commit(batch([op('a', 10), op('b', 11)], 11, 9))
      await state.commit(batch([op('c', 12)], 12, 9))
      expect(await state.stats()).toMatchObject({ manifest: 3 })

      await state.commit(batch([], 13, 11))

      expect(await state.stats()).toMatchObject({ manifest: 1 })
      await state.close()
      const db = await loadSqlite({ path: statePath })
      const ledger = db.all<{ number: number }>('SELECT number FROM ledger_blocks ORDER BY number')
      db.close()
      expect(ledger).toEqual([{ number: 12 }, { number: 13 }])
    })
  })

  describe('fork', () => {
    it('compensates the operations above the fork point, and only those', async ({ open }) => {
      const state = await open()
      await state.commit(batch([op('b10', 10), op('b11', 11)], 11, 9))
      await state.commit(batch([op('b12', 12)], 12, 9))
      await state.confirm([1, 2, 3])

      const safe = await state.fork([block(10)])

      expect(safe).toEqual(block(10))
      expect(summary(await state.pending())).toEqual([
        { seq: 4, op: 'delete', id: 'b11', body: '{"id":"b11","block":11}' },
        { seq: 5, op: 'delete', id: 'b12', body: '{"id":"b12","block":12}' },
      ])
      expect(await state.stats()).toEqual({ outbox: 2, manifest: 1 })
      expect(await state.getCursor()).toEqual({ latest: block(10), finalized: block(9) })
    })

    it('keeps the compensations and the shortened manifest across a restart', async ({ open }) => {
      const state = await open({ codec: deflateCodec })
      await state.commit(batch([op('b10', 10), op('b11', 11)], 11, 9))
      await state.confirm([1, 2])
      await state.fork([block(10)])
      await state.close()

      const restarted = await open({ codec: deflateCodec })

      expect(summary(await restarted.pending())).toEqual([
        { seq: 3, op: 'delete', id: 'b11', body: '{"id":"b11","block":11}' },
      ])
      await restarted.confirm([3])
      // Block 10 is still rollbackable: a fork below it compensates it too.
      expect(await restarted.fork([block(9)])).toEqual(block(9))
      expect(summary(await restarted.pending())).toMatchObject([{ seq: 4, op: 'delete', id: 'b10' }])
    })

    it('publishes the inverse stored with the first orphaned operation of an id', async ({ open }) => {
      const state = await open()
      const inverse = (text: string) => ({ op: 'upsert' as const, payload: toBytes(text) })
      await state.commit(
        batch(
          [
            op('x', 11, { inverse: inverse('before block 11') }),
            op('x', 12, { inverse: inverse('before block 12'), attributes: { table: 'newest' } }),
          ],
          12,
          9,
        ),
      )
      await state.confirm([1, 2])

      await state.fork([block(10)])

      const [compensation, ...others] = await state.pending()
      expect(summary([compensation])).toEqual([{ seq: 3, op: 'upsert', id: 'x', body: 'before block 11' }])
      expect(compensation.attributes).toEqual({ table: 'newest' })
      expect(others).toEqual([])
    })

    it('does not compensate an id that also has an operation at or below the fork point', async ({ open }) => {
      const state = await open()
      await state.commit(batch([op('x', 10), op('x', 12), op('y', 12)], 12, 9))
      await state.confirm([1, 2, 3])

      await state.fork([block(11)])

      expect(summary(await state.pending())).toMatchObject([{ id: 'y', op: 'delete' }])
    })

    it('compensates an id whose only operation below the fork point is final', async ({ open }) => {
      const state = await open()
      // One chunk holds blocks 10 and 12. Block 10 becomes final, but the chunk stays for block 12.
      await state.commit(batch([op('x', 10), op('x', 12)], 12, 9))
      await state.commit(batch([], 12, 10))
      await state.confirm([1, 2])

      await state.fork([block(11)])

      expect(summary(await state.pending())).toMatchObject([{ id: 'x', op: 'delete', body: '{"id":"x","block":12}' }])
    })

    it('leaves no chunk of final rows only, so the codec that wrote it is no longer needed', async ({ open }) => {
      const state = await open({ codec: deflateCodec })
      await state.commit(batch([op('final', 10), op('orphan', 12)], 12, 9))
      await state.commit(batch([], 12, 10))
      await state.confirm([1, 2])

      await state.fork([block(11)])
      await state.confirm([3])

      expect(await state.stats()).toEqual({ outbox: 0, manifest: 0 })
      await state.close()
      await expect(open()).resolves.toBeDefined()
    })

    it('rewinds to the last finalized block when the source stopped reporting one', async ({ open }) => {
      const state = await open()
      await state.commit(batch([op('final', 10), op('orphan', 12)], 12, 9))
      await state.commit(batch([], 12, 10))
      await state.commit(batch([], 12))
      await state.confirm([1, 2])

      const safe = await state.fork([block(9, '0xother')])

      expect(safe).toBeNull()
      expect(summary(await state.pending())).toMatchObject([{ id: 'orphan', op: 'delete' }])
      await state.close()
      expect(await (await open()).getCursor()).toEqual({ latest: block(10), finalized: block(10) })
    })

    it('enqueues nothing when no stored operation is above the fork point', async ({ open }) => {
      const state = await open()
      await state.commit(batch([op('a', 10)], 12, 9))
      await state.confirm([1])

      const safe = await state.fork([block(11)])

      expect(safe).toEqual(block(11))
      expect(await state.pending()).toEqual([])
      expect(await state.stats()).toEqual({ outbox: 0, manifest: 1 })
    })

    it('on a dead-end fork compensates every operation that is not final, and returns null', async ({ open }) => {
      const state = await open()
      await state.commit(batch([op('a', 10), op('b', 11)], 11, 9))
      await state.confirm([1, 2])

      // The canonical chain has another block 9, so neither a ledger block nor the finalized block is on it.
      const safe = await state.fork([block(9, '0xother')])

      expect(safe).toBeNull()
      expect(summary(await state.pending())).toMatchObject([
        { id: 'a', op: 'delete' },
        { id: 'b', op: 'delete' },
      ])
      expect(await state.stats()).toEqual({ outbox: 2, manifest: 0 })
      expect(await state.getCursor()).toEqual({ latest: block(9), finalized: block(9) })
    })
  })

  describe('through pubsubTarget', () => {
    type Row = { slot: number; block_hash: string; data: string }

    async function publishedWith(state: PubsubState) {
      const publisher = new FakePublisher()
      const target = pubsubTarget<Record<string, Row[]>>({
        pubsub: { projectId: 'test' },
        publisher,
        state,
        settings: { id: 'solana-instructions' },
        namespace: 'solana-instructions',
        topicSetup: 'none',
        publishFrom: 500,
        allowColdStart: true,
        publish: { uidAttribute: true },
        topics: {
          instructions: {
            topic: 'us-solana-instructions',
            mode: 'event',
            map: ({ data }) =>
              data.map((row) => ({
                data: row,
                block: { number: row.slot, hash: row.block_hash },
                attributes: { chain: 'solana', table: 'instructions', block_number: String(row.slot) },
              })),
          },
        },
      })
      const chain = [500, 501, 502].map((slot) => block(slot, `h${slot}`))
      const rows = chain.map(({ number, hash }) => ({ slot: number, block_hash: hash as string, data: `0x${number}` }))
      const ctx = (head: number) =>
        makeBatchContext({
          current: chain[head],
          finalized: block(499, 'h499'),
          rollbackChain: chain.slice(0, head + 1),
        })

      await target.write({
        id: 'solana-instructions',
        logger: testLogger(),
        finalized: false,
        read: async function* () {
          yield { data: { instructions: rows.slice(0, 2) }, ctx: ctx(1) }
          yield { data: { instructions: rows.slice(2) }, ctx: ctx(2) }
          await target.resolveFork!([chain[0]])
        },
      } as never)

      return publisher.published.map(({ topic, orderingKey, attributes, payload }) => ({
        topic,
        orderingKey,
        attributes,
        payload: Buffer.from(payload).toString(),
      }))
    }

    it('publishes the same messages as the default state', async ({ create, defaultState, statePath }) => {
      const expected = await publishedWith(defaultState)

      const published = await publishedWith(create({ path: `${statePath}.chunked`, codec: deflateCodec }))

      expect(published).toHaveLength(5)
      expect(published).toEqual(expected)
    })
  })
})
