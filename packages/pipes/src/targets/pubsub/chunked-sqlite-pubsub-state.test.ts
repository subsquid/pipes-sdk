import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { deflateRawSync, inflateRawSync } from 'node:zlib'

import { describe, expect, test } from 'vitest'

import { BlockCursor } from '~/core/index.js'
import { SqliteOptions, SqliteSync, loadSqlite } from '~/drivers/sqlite/sqlite.js'
import { testLogger } from '~/testing/index.js'

import {
  CHUNKED_SCHEMA_VERSION,
  ChunkedSqlitePubsubState,
  ChunkedSqlitePubsubStateOptions,
  PayloadCodec,
  rawPayloadCodec,
} from './chunked-sqlite-pubsub-state.js'
import { PUBSUB_ERROR_CODES, PubsubTargetError } from './errors.js'
import { CommitInput, INTERNAL_DRIVER, PendingOperation, SqlitePubsubState } from './pubsub-state.js'
import { pubsubTarget } from './pubsub-target.js'
import { FakePublisher } from './test-support.js'

const encoder = new TextEncoder()
const decoder = new TextDecoder()

const deflateCodec: PayloadCodec = {
  name: 'deflate-test',
  compress: (data) => deflateRawSync(data, { level: 1 }),
  decompress: (data) => inflateRawSync(data),
}

function block(number: number, hash = `0x${number.toString(16)}`): BlockCursor {
  return { number, hash, timestamp: 1_700_000_000 + number }
}

function op(overrides: Partial<PendingOperation> = {}): PendingOperation {
  return {
    route: 'instructions',
    topic: 'us-solana-instructions',
    orderingKey: '',
    mode: 'event',
    op: 'upsert',
    id: 'row-1',
    idSource: 'generated',
    attributes: { table: 'instructions', chain: 'solana' },
    payload: encoder.encode('{"slot":100}'),
    blockNumber: 100,
    rollbackable: true,
    ...overrides,
  }
}

const withTempDir = test.extend<{
  dir: string
  openChunked: (
    opts?: Partial<ChunkedSqlitePubsubStateOptions> & { cursorKey?: string; allowColdStart?: boolean },
  ) => Promise<{ state: ChunkedSqlitePubsubState; coldStart: boolean; path: string }>
}>({
  dir: async ({}, use) => {
    const dir = mkdtempSync(join(tmpdir(), 'chunked-pubsub-state-'))
    await use(dir)
    rmSync(dir, { recursive: true, force: true })
  },
  openChunked: async ({ dir }, use) => {
    const opened: ChunkedSqlitePubsubState[] = []
    const defaultPath = join(dir, 'state.chunked.sqlite')

    await use(async (opts = {}) => {
      const filePath = opts.path ?? defaultPath
      const state = new ChunkedSqlitePubsubState({
        path: filePath,
        id: opts.id,
        codec: opts.codec,
        sqlite: opts.sqlite,
        [INTERNAL_DRIVER]: opts[INTERNAL_DRIVER],
      })
      opened.push(state)
      const { coldStart } = await state.open({
        cursorKey: opts.cursorKey ?? 'pipe-1',
        logger: testLogger(),
        allowColdStart: opts.allowColdStart ?? true,
      })
      return { state, coldStart, path: filePath }
    })

    for (const s of opened) {
      await s.close()
    }
  },
})

function commitInput(overrides: Partial<CommitInput> = {}): CommitInput {
  return {
    operations: [],
    ledger: [],
    cursor: block(100),
    finalized: null,
    forkCapable: true,
    ...overrides,
  }
}

describe('ChunkedSqlitePubsubState', () => {
  withTempDir(
    'enforces cold-start refusal without stamping, identity binding, and schema version guard',
    async ({ dir, openChunked }) => {
      const filePath = join(dir, 'cold.sqlite')

      const refused = await openChunked({ path: filePath, allowColdStart: false })
      expect(refused.coldStart).toBe(true)
      await refused.state.close()

      const booted = await openChunked({ path: filePath, allowColdStart: true, codec: deflateCodec })
      expect(booted.coldStart).toBe(true)
      expect(await booted.state.getMeta('schema_version')).toBe(CHUNKED_SCHEMA_VERSION)
      await booted.state.close()

      await expect(
        openChunked({ path: filePath, cursorKey: 'other-pipe', allowColdStart: false }),
      ).rejects.toMatchObject({ code: PUBSUB_ERROR_CODES.STATE_IDENTITY_MISMATCH })

      const warm = await openChunked({ path: filePath, allowColdStart: false, codec: deflateCodec })
      expect(warm.coldStart).toBe(false)

      // Refuses legacy SqlitePubsubState v4 files.
      const legacyPath = join(dir, 'legacy.sqlite')
      const legacy = new SqlitePubsubState({ path: legacyPath })
      await legacy.open({ cursorKey: 'pipe-1', logger: testLogger(), allowColdStart: true })
      await legacy.close()

      await expect(openChunked({ path: legacyPath, allowColdStart: false })).rejects.toMatchObject({
        code: PUBSUB_ERROR_CODES.STATE_SCHEMA_VERSION,
      })
    },
  )

  withTempDir(
    'supports pluggable compression codecs, hot pending handoff, partial prefix, and non-contiguous confirm recovery',
    async ({ dir, openChunked }) => {
      const filePath = join(dir, 'recovery.sqlite')
      const { state } = await openChunked({ path: filePath, codec: deflateCodec })

      const ops = [1, 2, 3, 4, 5].map((n) =>
        op({ id: `row-${n}`, blockNumber: 100, rollbackable: false, payload: encoder.encode(`{"n":${n}}`) }),
      )
      await state.commit(commitInput({ operations: ops, finalized: block(100), forkCapable: false }))

      // Hot cache hit returns canonical attributes and exact payloads without hitting SQLite.
      const hot = await state.pending()
      expect(hot.map((r) => r.seq)).toEqual([1, 2, 3, 4, 5])
      expect(hot[0].attributes).toEqual({ chain: 'solana', table: 'instructions' })
      expect(await state.stats()).toEqual({ outbox: 5, manifest: 0 })

      // Partial prefix confirm [1, 2], then reopen from disk.
      await state.confirm([1, 2])
      expect(await state.stats()).toEqual({ outbox: 3, manifest: 0 })
      await state.close()

      // Reopening with an unknown codec must fail cleanly when decompressing pending rows.
      const wrongCodec = await openChunked({ path: filePath, allowColdStart: false, codec: rawPayloadCodec })
      await expect(wrongCodec.state.pending()).rejects.toMatchObject({
        code: PUBSUB_ERROR_CODES.STATE_SCHEMA_VERSION,
      })
      await wrongCodec.state.close()

      const recovered = await openChunked({ path: filePath, allowColdStart: false, codec: deflateCodec })
      const afterCrash = await recovered.state.pending()
      expect(afterCrash.map((r) => r.seq)).toEqual([3, 4, 5])
      expect(decoder.decode(afterCrash[0].payload)).toBe('{"n":3}')

      // Non-contiguous partial confirm (row 4 succeeds while 3 & 5 fail).
      await recovered.state.confirm([4])
      await recovered.state.close()

      const recovered2 = await openChunked({ path: filePath, allowColdStart: false, codec: deflateCodec })
      expect((await recovered2.state.pending()).map((r) => r.seq)).toEqual([3, 5])
      expect(await recovered2.state.stats()).toEqual({ outbox: 2, manifest: 0 })

      await recovered2.state.confirm([3, 5])
      expect(await recovered2.state.pending()).toEqual([])
      expect(await recovered2.state.stats()).toEqual({ outbox: 0, manifest: 0 })
    },
  )

  withTempDir(
    'prunes finalized event_manifest_chunks and handles mid-chunk straddling forks and dead-end forks',
    async ({ openChunked }) => {
      const { state } = await openChunked({ codec: deflateCodec })

      await state.commit(
        commitInput({
          operations: [
            op({ id: 'b10', blockNumber: 10, payload: encoder.encode('{"b":10}') }),
            op({
              id: 'b11',
              blockNumber: 11,
              payload: encoder.encode('{"b":11}'),
              inverse: { op: 'upsert', payload: encoder.encode('{"b":11,"reverted":true}') },
            }),
          ],
          ledger: [block(10), block(11)],
          cursor: block(11),
          finalized: block(9),
        }),
      )
      await state.confirm([1, 2])

      await state.commit(
        commitInput({
          operations: [op({ id: 'b12', blockNumber: 12, payload: encoder.encode('{"b":12}') })],
          ledger: [block(10), block(11), block(12)],
          cursor: block(12),
          finalized: block(9),
        }),
      )
      await state.confirm([3])
      expect(await state.stats()).toEqual({ outbox: 0, manifest: 3 })

      // Fork straddling chunk 1: block 10 survives, blocks 11 and 12 are orphaned.
      const safe = await state.fork([block(10)])
      expect(safe).toEqual(block(10))

      const comps = await state.pending()
      expect(comps.map((c) => ({ id: c.id, op: c.op, seq: c.seq, body: decoder.decode(c.payload) }))).toEqual([
        { id: 'b11', op: 'upsert', seq: 4, body: '{"b":11,"reverted":true}' },
        { id: 'b12', op: 'delete', seq: 5, body: '{"b":12}' },
      ])
      expect(await state.stats()).toEqual({ outbox: 2, manifest: 1 })
      await state.confirm([4, 5])

      // Advancing finality past block 10 prunes the surviving straddled chunk to 0 rows.
      await state.commit(
        commitInput({
          operations: [op({ id: 'b11-new', blockNumber: 11, payload: encoder.encode('{"b":11}') })],
          ledger: [block(11, '0x11-alt')],
          cursor: block(11, '0x11-alt'),
          finalized: block(10),
        }),
      )
      await state.confirm([6])
      expect(await state.stats()).toEqual({ outbox: 0, manifest: 1 })

      // Dead-end fork (no matching canonical block) compensates remaining manifest and returns null.
      const deadEnd = await state.fork([block(999, '0xunknown')])
      expect(deadEnd).toBeNull()
      expect((await state.pending()).map((r) => ({ id: r.id, op: r.op }))).toEqual([{ id: 'b11-new', op: 'delete' }])
    },
  )

  withTempDir(
    'wraps SQLITE_FULL storage errors as PubsubTargetError STATE_WRITE_FAILED',
    async ({ dir, openChunked }) => {
      let shouldFail = false
      const driver = async (options: SqliteOptions): Promise<SqliteSync> => {
        const inner = await loadSqlite(options)
        return {
          get: (sql, params) => {
            if (shouldFail && sql.startsWith('INSERT INTO outbox_chunks')) {
              const err = Object.assign(new Error('database or disk is full'), { code: 'SQLITE_FULL' })
              throw err
            }
            return inner.get(sql, params)
          },
          all: (sql, params) => inner.all(sql, params),
          exec: (sql, params) => inner.exec(sql, params),
          stream: (sql, params) => inner.stream(sql, params),
          close: () => inner.close(),
        }
      }

      const { state } = await openChunked({ path: join(dir, 'fault.sqlite'), [INTERNAL_DRIVER]: driver })
      shouldFail = true

      const err = await state.commit(commitInput({ operations: [op()] })).catch((e) => e)
      expect(err).toBeInstanceOf(PubsubTargetError)
      expect(err.code).toBe(PUBSUB_ERROR_CODES.STATE_WRITE_FAILED)
    },
  )

  withTempDir('rejects mode="materialized" operations clearly', async ({ openChunked }) => {
    const { state } = await openChunked()
    await expect(state.commit(commitInput({ operations: [op({ mode: 'materialized' })] }))).rejects.toThrow(
      /mode="event"/,
    )
  })

  withTempDir(
    'produces byte-identical PubSub wire messages to SqlitePubsubState through pubsubTarget',
    async ({ dir }) => {
      type Row = { slot: number; block_hash: string; data: string }

      async function run(state: SqlitePubsubState | ChunkedSqlitePubsubState) {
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

        const ctxFor = (current: BlockCursor, finalized: BlockCursor, rollbackChain: BlockCursor[]) =>
          ({
            id: 'solana-instructions',
            logger: testLogger(),
            profiler: { start: () => ({ measure: async (_n: string, fn: () => unknown) => fn(), end: () => {} }) },
            metrics: {
              counter: () => ({ inc: () => {} }),
              gauge: () => ({ set: () => {} }),
              histogram: () => ({ observe: () => {} }),
            },
            batch: { lastBlockReceivedAt: new Date() },
            stream: {
              dataset: { dataset: 'solana-mainnet' },
              head: { latest: current, finalized },
              state: { current, rollbackChain },
            },
          }) as never

        await target.write({
          id: 'solana-instructions',
          logger: testLogger(),
          finalized: false,
          read: async function* () {
            yield {
              data: {
                instructions: [
                  { slot: 500, block_hash: 'h500', data: '0x01' },
                  { slot: 501, block_hash: 'h501', data: '0x02' },
                ],
              },
              ctx: ctxFor(block(501, 'h501'), block(499, 'h499'), [block(500, 'h500'), block(501, 'h501')]),
            }
            yield {
              data: { instructions: [{ slot: 502, block_hash: 'h502', data: '0x03' }] },
              ctx: ctxFor(block(502, 'h502'), block(499, 'h499'), [
                block(500, 'h500'),
                block(501, 'h501'),
                block(502, 'h502'),
              ]),
            }
            await target.resolveFork!([block(500, 'h500')])
          },
        } as never)

        return publisher.published
      }

      const stock = await run(new SqlitePubsubState({ path: join(dir, 'stock.sqlite') }))
      const chunked = await run(
        new ChunkedSqlitePubsubState({ path: join(dir, 'chunked.sqlite'), codec: deflateCodec }),
      )

      expect(chunked).toHaveLength(5)
      expect(chunked).toHaveLength(stock.length)
      for (let i = 0; i < stock.length; i++) {
        expect(chunked[i].topic).toBe(stock[i].topic)
        expect(chunked[i].orderingKey).toBe(stock[i].orderingKey)
        expect(chunked[i].attributes).toEqual(stock[i].attributes)
        expect(Buffer.compare(Buffer.from(chunked[i].payload), Buffer.from(stock[i].payload))).toBe(0)
      }
    },
  )
})
