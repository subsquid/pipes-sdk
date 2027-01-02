import { randomUUID } from 'node:crypto'

import { eq, sql } from 'drizzle-orm'
import { NodePgDatabase, drizzle } from 'drizzle-orm/node-postgres'
import {
  type AnyPgColumn,
  type PgSchema,
  type PgTableWithColumns,
  integer,
  jsonb,
  numeric,
  pgSchema,
  pgTable,
  primaryKey,
  serial,
  timestamp,
  varchar,
} from 'drizzle-orm/pg-core'
import { Pool, PoolClient, QueryResultRow } from 'pg'
import { MockInstance, afterAll, afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import { defaultLogger } from '~/core/logger.js'
import { evmPortalStream } from '~/evm/index.js'
import { MockChainPortal, MockPortal, MockResponse, blockDecoder, mockPortal } from '~/testing/index.js'
import { withPortal } from '~/testing/portal-fixture.js'

import { drizzleTarget } from './index.js'
import type { StateOptions } from './postgres-state.js'

const dsnUrl = process.env['TEST_POSTGRES_DSN'] || `postgresql://postgres:postgres@localhost:5432/postgres`
const pool = new Pool({
  connectionString: dsnUrl,
})

async function execute<T extends QueryResultRow>(query: string, params: any[] = []) {
  const client = await pool.connect()
  const res = await client.query<T>(query, params)
  client.release()

  return res
}

async function getAllFromSyncTable(schema = 'public') {
  const res = await execute(`SELECT * FROM "${schema}"."sync" ORDER BY current_number ASC`)

  return res.rows
}

/** Blocks 1 and 2 written at the finalized head, then block 2 forks and 2a/3a replace it. */
function forkAtBlockTwo(): MockResponse[] {
  return [
    ...[1, 2].map(
      (block): MockResponse => ({
        statusCode: 200,
        data: [{ header: { number: block, hash: `0x${block}`, timestamp: block * 1000 } }],
        head: { finalized: { number: 1, hash: '0x1' } },
      }),
    ),
    {
      // Forks block 2; the safe ancestor is the finalized block 1.
      statusCode: 409,
      data: {
        previousBlocks: [
          { number: 1, hash: '0x1' },
          { number: 2, hash: '0x2a' },
        ],
      },
    },
    {
      statusCode: 200,
      data: [
        { header: { number: 2, hash: '0x2a', timestamp: 2000 } },
        { header: { number: 3, hash: '0x3a', timestamp: 3000 } },
      ],
      head: { finalized: { number: 1, hash: '0x1' } },
    },
  ]
}

describe('Drizzle target', () => {
  let portal: MockPortal | undefined
  const db = drizzle(pool)

  // Reset, or a later test that opens its portal through the fixture closes this one a second time.
  afterEach(async () => {
    await portal?.close()
    portal = undefined
  })
  afterAll(async () => {
    await pool.end()
  })

  describe('common', () => {
    const testTable = pgTable('test', {
      id: integer().primaryKey(),
    })

    beforeEach(async () => {
      await execute(`
        DROP SCHEMA IF EXISTS "public" CASCADE;
        CREATE SCHEMA IF NOT EXISTS "public";
      `)
    })

    withPortal('should throw an error if table is not tracked', async ({ portal: serve }) => {
      const portal = await serve([
        {
          statusCode: 200,
          data: [
            { header: { number: 1, hash: '0x1', timestamp: 1_700_000_001 } },
            { header: { number: 2, hash: '0x2', timestamp: 1_700_000_002 } },
            { header: { number: 3, hash: '0x3', timestamp: 1_700_000_003 } },
            { header: { number: 4, hash: '0x4', timestamp: 1_700_000_004 } },
            { header: { number: 5, hash: '0x5', timestamp: 1_700_000_005 } },
          ],
          head: { finalized: { number: 2, hash: '0x2' } },
        },
      ])

      await expect(async () => {
        await evmPortalStream({
          id: 'test',
          portal: portal.url,
          outputs: blockDecoder({ from: 0, to: 5 }),
        }).pipeTo(
          drizzleTarget({
            db,
            tables: [],
            onData: async ({ tx }) => {
              await tx.insert(testTable).values({ id: 1 })
            },
          }),
        )
      }).rejects.toThrow('Table "test" is not tracked for rollbacks')
    })
  })

  describe('state manager', () => {
    beforeEach(async () => {
      await execute(`
        DROP SCHEMA IF EXISTS "test" CASCADE; 
        CREATE SCHEMA IF NOT EXISTS "test";
      `)
    })

    it('should save state to custom schema', async () => {
      portal = await mockPortal([
        {
          statusCode: 200,
          data: [
            { header: { number: 1, hash: '0x1', timestamp: 1_700_000_001 } },
            { header: { number: 2, hash: '0x2', timestamp: 1_700_000_002 } },
            { header: { number: 3, hash: '0x3', timestamp: 1_700_000_003 } },
            { header: { number: 4, hash: '0x4', timestamp: 1_700_000_004 } },
            { header: { number: 5, hash: '0x5', timestamp: 1_700_000_005 } },
          ],
          head: { finalized: { number: 2, hash: '0x2' } },
        },
      ])

      await evmPortalStream({
        id: 'test',
        portal: portal.url,
        outputs: blockDecoder({ from: 0, to: 5 }),
      }).pipeTo(
        drizzleTarget({
          db,
          tables: [],
          settings: { state: { schema: 'test' } },
          onData: async () => {},
        }),
      )

      const rows = await getAllFromSyncTable('test')
      expect(rows).toMatchInlineSnapshot(`
        [
          {
            "current_hash": "0x2",
            "current_number": "2",
            "current_timestamp": 2023-11-14T22:13:22.000Z,
            "finalized": {
              "hash": "0x2",
              "number": 2,
            },
            "id": "test",
            "rollback_chain": [],
          },
          {
            "current_hash": "0x3",
            "current_number": "3",
            "current_timestamp": 2023-11-14T22:13:23.000Z,
            "finalized": {
              "hash": "0x2",
              "number": 2,
            },
            "id": "test",
            "rollback_chain": [
              {
                "hash": "0x3",
                "number": 3,
                "timestamp": 1700000003,
              },
            ],
          },
          {
            "current_hash": "0x4",
            "current_number": "4",
            "current_timestamp": 2023-11-14T22:13:24.000Z,
            "finalized": {
              "hash": "0x2",
              "number": 2,
            },
            "id": "test",
            "rollback_chain": [
              {
                "hash": "0x4",
                "number": 4,
                "timestamp": 1700000004,
              },
            ],
          },
          {
            "current_hash": "0x5",
            "current_number": "5",
            "current_timestamp": 2023-11-14T22:13:25.000Z,
            "finalized": {
              "hash": "0x2",
              "number": 2,
            },
            "id": "test",
            "rollback_chain": [
              {
                "hash": "0x5",
                "number": 5,
                "timestamp": 1700000005,
              },
            ],
          },
        ]
      `)
    })

    // At block 0 the safe block of the retention is the current block.
    withPortal('keeps the cursor of a batch that ends at block 0', async ({ portal: serve }) => {
      const chain = await serve({ latest: 0, finalized: 0 })

      await evmPortalStream({ id: 'test', portal: chain.url, outputs: blockDecoder({ from: 0, to: 0 }) }).pipeTo(
        drizzleTarget({ db, tables: [], settings: { state: { schema: 'test' } }, onData: async () => {} }),
      )

      const cursors = await getAllFromSyncTable('test')
      expect(cursors).toMatchObject([{ id: 'test', current_number: '0' }])
    })

    it('should continue from the last block after stop', async () => {
      portal = await mockPortal([
        {
          statusCode: 200,
          data: [{ header: { number: 1, hash: '0x1', timestamp: 1000 } }],
        },
        {
          statusCode: 200,
          data: [{ header: { number: 2, hash: '0x2', timestamp: 1000 } }],
          validateRequest: (req) => {
            expect(req).toMatchObject({
              type: 'evm',
              fromBlock: 2,
              fields: {},
              parentBlockHash: '0x1',
            })
          },
        },
      ])

      await evmPortalStream({
        id: 'test',
        portal: portal.url,
        outputs: blockDecoder({ from: 0, to: 1 }),
      }).pipeTo(
        drizzleTarget({
          db,
          tables: [],
          settings: {
            state: { schema: 'test' },
          },
          onData: async () => {},
        }),
      )

      await evmPortalStream({
        id: 'test',
        portal: portal.url,
        outputs: blockDecoder({ from: 1, to: 2 }),
      }).pipeTo(
        drizzleTarget({
          db,
          tables: [],
          settings: { state: { schema: 'test' } },
          onData: async () => {},
        }),
      )
    })

    it('migrates a legacy "stream" cursor to the pipe id and resumes from it', async () => {
      portal = await mockPortal([
        {
          statusCode: 200,
          data: [{ header: { number: 1, hash: '0x1', timestamp: 1000 } }],
        },
        {
          statusCode: 200,
          data: [{ header: { number: 2, hash: '0x2', timestamp: 2000 } }],
          validateRequest: (req) => {
            // Resumes where the legacy cursor left off, not from the stream beginning.
            expect(req).toMatchObject({ fromBlock: 2, parentBlockHash: '0x1' })
          },
        },
      ])

      // An older SDK keyed every sync row by the static "stream" id — reproduce that state by
      // pinning the legacy key explicitly for the first run.
      await evmPortalStream({
        id: 'test',
        portal: portal.url,
        outputs: blockDecoder({ from: 0, to: 1 }),
      }).pipeTo(
        drizzleTarget({
          db,
          tables: [],
          settings: { state: { schema: 'test', id: 'stream' } },
          onData: async () => {},
        }),
      )

      // Restart without an explicit id: the cursor key becomes the pipe id, the legacy rows are
      // re-keyed to it in a single atomic UPDATE, and indexing continues from the migrated cursor.
      await evmPortalStream({
        id: 'test',
        portal: portal.url,
        outputs: blockDecoder({ from: 0, to: 2 }),
      }).pipeTo(
        drizzleTarget({
          db,
          tables: [],
          settings: { state: { schema: 'test' } },
          onData: async () => {},
        }),
      )

      // Every surviving sync row is keyed by the pipe id — nothing is left under "stream".
      const rows = await getAllFromSyncTable('test')
      expect(rows.length).toBeGreaterThan(0)
      expect(rows.map((r) => r['id'])).toEqual(rows.map(() => 'test'))
      expect(rows.at(-1)?.['current_number']).toBe('2')
    })
  })

  describe('forks', () => {
    const testTable = pgTable('test', {
      block_number: integer().primaryKey(),
      block_hash: varchar().notNull(),
      data: varchar().default(''),
    })

    beforeEach(async () => {
      await execute(`
        DROP SCHEMA IF EXISTS "public" CASCADE;       
        CREATE SCHEMA IF NOT EXISTS "public";
        CREATE TABLE IF NOT EXISTS test
          (
             block_number numeric,
             block_hash   text,
             data         text DEFAULT '',
             CONSTRAINT "test_pk" PRIMARY KEY("block_number")
          );
       `)
    })

    withPortal('should handle simple fork', async ({ portal: serve }) => {
      const portal = await serve([
        {
          // 1. The First response is okay, it gets 5 blocks
          statusCode: 200,
          data: [
            { header: { number: 1, hash: '0x1', timestamp: 1000 } },
            { header: { number: 2, hash: '0x2', timestamp: 2000 } },
            { header: { number: 3, hash: '0x3', timestamp: 3000 } },
            { header: { number: 4, hash: '0x4', timestamp: 4000 } },
            { header: { number: 5, hash: '0x5', timestamp: 5000 } },
          ],
          head: {
            finalized: {
              number: 1,
              hash: '0x1',
            },
          },
        },

        {
          // 2. A reorg for 2 blocks happens
          statusCode: 409,
          data: {
            previousBlocks: [
              // Unforked blocks
              { number: 2, hash: '0x2' },
              { number: 3, hash: '0x3' },
              // Forked blocks
              { number: 4, hash: '0x4a' },
              { number: 5, hash: '0x5a' },
            ],
          },
          validateRequest: (req) => {
            // Request should include block 6 and hash for the previous block
            expect(req).toMatchInlineSnapshot(`
              {
                "fields": {
                  "block": {
                    "hash": true,
                    "number": true,
                    "timestamp": true,
                  },
                },
                "fromBlock": 6,
                "parentBlockHash": "0x5",
                "toBlock": 7,
                "type": "evm",
              }
            `)
          },
        },
        {
          statusCode: 200,
          data: [
            { header: { number: 4, hash: '0x4a', timestamp: 4000 } },
            { header: { number: 5, hash: '0x5a', timestamp: 5000 } },
            { header: { number: 6, hash: '0x6a', timestamp: 6000 } },
            { header: { number: 7, hash: '0x7a', timestamp: 7000 } },
          ],
          validateRequest: (req) => {
            /**
             * Request should include block 4 and hash for the last unforked block
             * which is 3 in that test
             */
            expect(req).toMatchInlineSnapshot(`
              {
                "fields": {
                  "block": {
                    "hash": true,
                    "number": true,
                    "timestamp": true,
                  },
                },
                "fromBlock": 4,
                "parentBlockHash": "0x3",
                "toBlock": 7,
                "type": "evm",
              }
            `)
          },
        },
      ])

      await evmPortalStream({
        id: 'test',
        portal: portal.url,
        outputs: blockDecoder({ from: 0, to: 7 }),
      }).pipeTo(
        drizzleTarget({
          db,
          tables: [testTable],
          onBeforeRollback: () => {
            // throw new Error('STOP')
          },
          onData: async ({ tx, data }) => {
            await tx.insert(testTable).values(
              data.map((b) => ({
                block_number: b.number,
                block_hash: b.hash,
              })),
            )
          },
        }),
      )

      const res = await db.select().from(testTable).orderBy(testTable.block_number)
      expect(res).toMatchInlineSnapshot(`
        [
          {
            "block_hash": "0x1",
            "block_number": 1,
            "data": "",
          },
          {
            "block_hash": "0x2",
            "block_number": 2,
            "data": "",
          },
          {
            "block_hash": "0x3",
            "block_number": 3,
            "data": "",
          },
          {
            "block_hash": "0x4a",
            "block_number": 4,
            "data": "",
          },
          {
            "block_hash": "0x5a",
            "block_number": 5,
            "data": "",
          },
          {
            "block_hash": "0x6a",
            "block_number": 6,
            "data": "",
          },
          {
            "block_hash": "0x7a",
            "block_number": 7,
            "data": "",
          },
        ]
      `)

      // The fork drops the rolled-back sync rows above the safe cursor (block 3): the checkpoints
      // for the dead blocks 0x4/0x5 are removed, so getCursor resumes from the last write (7) rather
      // than a stale higher block. The reprocessed blocks arrive without a finalized header, but sit
      // above the finalized block 1, so each keeps its own checkpoint.
      const sync = await getAllFromSyncTable()
      const checkpoints = sync.map((r) => `${r['current_number']}:${r['current_hash']}`)

      expect(checkpoints).toEqual(['1:0x1', '2:0x2', '3:0x3', '4:0x4a', '5:0x5a', '6:0x6a', '7:0x7a'])
    })

    it('should rollback updates', async () => {
      portal = await mockPortal([
        ...new Array(4).fill(null).map((_, i): MockResponse => {
          const block = i + 1
          return {
            // 1. The First response is okay, it gets 5 blocks
            statusCode: 200,
            data: [{ header: { number: block, hash: `0x${block}`, timestamp: block * 1000 } }],
            head: {
              finalized: {
                number: 1,
                hash: '0x1',
              },
            },
          }
        }),

        {
          // 2. A reorg for 2 blocks happens
          statusCode: 409,
          data: {
            previousBlocks: [
              // Unforked blocks
              { number: 2, hash: '0x2' },
              { number: 3, hash: '0x3' },
              // Forked blocks
              { number: 4, hash: '0x4a' },
            ],
          },
        },
        {
          statusCode: 200,
          data: [
            { header: { number: 4, hash: '0x4a', timestamp: 4000 } },
            { header: { number: 5, hash: '0x5a', timestamp: 5000 } },
          ],
        },
      ])

      let callCount = 0

      await evmPortalStream({
        id: 'test',
        portal: portal.url,
        outputs: blockDecoder({ from: 0, to: 5 }),
      }).pipeTo(
        drizzleTarget({
          db,
          tables: [testTable],
          onData: async ({ tx, data }) => {
            for (const item of data) {
              await tx
                .insert(testTable)
                .values({
                  block_number: -1,
                  block_hash: 'test',
                })
                .onConflictDoUpdate({
                  target: testTable.block_number,
                  set: {
                    data: JSON.stringify(item),
                  },
                })
            }
          },
          onBeforeRollback: () => {
            // throw new Error('STOP')
          },
          onAfterRollback: async ({ tx, cursor }) => {
            callCount++
            const [row] = await tx.select().from(testTable).where(eq(testTable.block_number, -1))

            expect(cursor.number).toEqual(3)
            expect(cursor.hash).toEqual('0x3')
            expect(JSON.parse(row?.data || '')).toMatchObject(cursor)
          },
        }),
      )

      expect(callCount).toEqual(1)

      const res = await db.select().from(testTable).orderBy(testTable.block_number)
      expect(res).toMatchInlineSnapshot(`
        [
          {
            "block_hash": "test",
            "block_number": -1,
            "data": "{"number":5,"hash":"0x5a","timestamp":5000}",
          },
        ]
      `)
    })

    it('should rollback deletes', async () => {
      portal = await mockPortal([
        ...new Array(4).fill(null).map((_, i): MockResponse => {
          const block = i + 1
          return {
            // 1. The First response is okay, it gets 5 blocks
            statusCode: 200,
            data: [{ header: { number: block, hash: `0x${block}`, timestamp: block * 1000 } }],
            head: {
              finalized: {
                number: 1,
                hash: '0x1',
              },
            },
          }
        }),

        {
          // 2. A reorg for 2 blocks happens
          statusCode: 409,
          data: {
            previousBlocks: [
              // Unforked blocks
              { number: 2, hash: '0x2' },
              { number: 3, hash: '0x3' },
              // Forked blocks
              { number: 4, hash: '0x4a' },
            ],
          },
        },
        {
          statusCode: 200,
          data: [
            { header: { number: 4, hash: '0x4a', timestamp: 4000 } },
            { header: { number: 5, hash: '0x5a', timestamp: 5000 } },
          ],
        },
      ])

      let callCount = 0
      await evmPortalStream({
        id: 'test',
        portal: portal.url,
        outputs: blockDecoder({ from: 0, to: 5 }),
      }).pipeTo(
        drizzleTarget({
          db,
          tables: [testTable],
          onData: async ({ tx, data }) => {
            for (const item of data) {
              // Rollback happens to block 3
              if (item.number === 3) {
                await tx.delete(testTable).where(eq(testTable.block_number, -1))
              } else {
                await tx
                  .insert(testTable)
                  .values({
                    block_number: -1,
                    block_hash: 'test',
                  })
                  .onConflictDoUpdate({
                    target: testTable.block_number,
                    set: {
                      data: JSON.stringify(item),
                    },
                  })
              }
            }
          },
          onBeforeRollback: async () => {
            // throw new Error(`STOP`)
          },
          onAfterRollback: async ({ tx, cursor }) => {
            callCount++
            const rows = await tx.select().from(testTable).where(eq(testTable.block_number, -1))

            expect(cursor.number).toEqual(3)
            expect(cursor.hash).toEqual('0x3')
            expect(rows).toHaveLength(0)
          },
        }),
      )

      expect(callCount).toEqual(1)

      const res = await db.select().from(testTable).orderBy(testTable.block_number)
      expect(res).toMatchInlineSnapshot(`
        [
          {
            "block_hash": "test",
            "block_number": -1,
            "data": "{"number":5,"hash":"0x5a","timestamp":5000}",
          },
        ]
      `)
    })
  })

  // A fork that rewinds below the first change to a row must restore the row to its value at the
  // fork boundary. That value lives only in the *before-image* of the earliest rolled-back change —
  // an after-image undo log has no record of it and restores the wrong (post-change) value instead.
  describe('class-T undo restores the pre-fork value', () => {
    const balances = pgTable('balances', {
      account: integer().primaryKey(),
      balance: integer().notNull(),
    })

    beforeEach(async () => {
      await execute(`
        DROP SCHEMA IF EXISTS "public" CASCADE;
        CREATE SCHEMA IF NOT EXISTS "public";
        CREATE TABLE balances (
          account integer PRIMARY KEY,
          balance integer NOT NULL
        );
      `)
    })

    it('restores the value at the fork boundary, not the earliest rolled-back after-image', async () => {
      // Seed the balance early, leave it untouched through block 3, then move it in blocks 4 and 5.
      // The reorg rewinds to block 3 — below both changes and above the seed — so the balance must
      // come back to its seeded value, which no snapshot above the fork carries as an after-image.
      portal = await mockPortal([
        ...[1, 2, 3, 4, 5].map(
          (block): MockResponse => ({
            statusCode: 200,
            data: [{ header: { number: block, hash: `0x${block}`, timestamp: block * 1000 } }],
            head: { finalized: { number: 1, hash: '0x1' } },
          }),
        ),
        {
          // Reorg forks block 4 onward; the safe ancestor is block 3, below both balance changes.
          statusCode: 409,
          data: {
            previousBlocks: [
              { number: 3, hash: '0x3' },
              { number: 4, hash: '0x4a' },
            ],
          },
        },
        {
          statusCode: 200,
          data: [
            { header: { number: 4, hash: '0x4a', timestamp: 4000 } },
            { header: { number: 5, hash: '0x5a', timestamp: 5000 } },
            { header: { number: 6, hash: '0x6a', timestamp: 6000 } },
          ],
          head: { finalized: { number: 1, hash: '0x1' } },
        },
      ])

      let rollbackCount = 0
      let rolledBackBalance: number | undefined

      await evmPortalStream({
        id: 'test',
        portal: portal.url,
        outputs: blockDecoder({ from: 0, to: 6 }),
      }).pipeTo(
        drizzleTarget({
          db,
          tables: [balances],
          onData: async ({ tx, data }) => {
            for (const b of data) {
              if (b.number === 1) {
                await tx.insert(balances).values({ account: 1, balance: 10 })
              } else if (b.number === 4) {
                await tx.update(balances).set({ balance: 20 }).where(eq(balances.account, 1))
              } else if (b.number === 5) {
                await tx.update(balances).set({ balance: 30 }).where(eq(balances.account, 1))
              }
            }
          },
          onAfterRollback: async ({ tx, cursor }) => {
            rollbackCount++

            // Captured at the rollback point, before any reprocessing overwrites it again.
            const [row] = await tx.select().from(balances).where(eq(balances.account, 1))
            rolledBackBalance = row?.balance

            expect(cursor.number).toEqual(3)
          },
        }),
      )

      expect(rollbackCount).toEqual(1)

      // The fork rewinds to block 3, where the balance was still its seeded value. Correct undo
      // restores 10 (block 4's before-image); the after-image bug restores block 4's new value, 20.
      expect(rolledBackBalance).toEqual(10)
    })
  })

  // A finalized block can share a portal batch with the first unfinalized block above it. Its
  // writes must still be attributed to its own (finalized) block in the rollback log, so a fork to
  // the finalized head leaves them untouched — a finalized block must never be rolled back, and it
  // is not re-fetched on resume.
  describe('class-T fork keeps finalized data', () => {
    const balances = pgTable('balances', {
      account: integer().primaryKey(),
      balance: integer().notNull(),
    })

    beforeEach(async () => {
      await execute(`
        DROP SCHEMA IF EXISTS "public" CASCADE;
        CREATE SCHEMA IF NOT EXISTS "public";
        CREATE TABLE balances (
          account integer PRIMARY KEY,
          balance integer NOT NULL
        );
      `)
    })

    it('does not roll back a finalized block that shared a batch with the forked block', async () => {
      portal = await mockPortal([
        // Block 1 is finalized, block 2 is not; the two land in the same portal batch.
        {
          statusCode: 200,
          data: [{ header: { number: 1, hash: '0x1', timestamp: 1000 } }],
          head: { finalized: { number: 1, hash: '0x1' } },
        },
        {
          statusCode: 200,
          data: [{ header: { number: 2, hash: '0x2', timestamp: 2000 } }],
          head: { finalized: { number: 1, hash: '0x1' } },
        },
        {
          // Reorg forks block 2; the safe ancestor is the finalized block 1.
          statusCode: 409,
          data: {
            previousBlocks: [
              { number: 1, hash: '0x1' },
              { number: 2, hash: '0x2a' },
            ],
          },
        },
        {
          statusCode: 200,
          data: [
            { header: { number: 2, hash: '0x2a', timestamp: 2000 } },
            { header: { number: 3, hash: '0x3a', timestamp: 3000 } },
          ],
          head: { finalized: { number: 1, hash: '0x1' } },
        },
      ])

      let forkCursor: number | undefined

      await evmPortalStream({
        id: 'test',
        portal: portal.url,
        outputs: blockDecoder({ from: 0, to: 3 }),
      }).pipeTo(
        drizzleTarget({
          db,
          tables: [balances],
          onData: async ({ tx, data }) => {
            for (const b of data) {
              await tx.insert(balances).values({ account: b.number, balance: b.number }).onConflictDoNothing()
            }
          },
          onAfterRollback: async ({ cursor }) => {
            forkCursor = cursor.number
          },
        }),
      )

      // The reorg rewinds to the finalized block 1, whose write must survive the rollback.
      expect(forkCursor).toEqual(1)

      const [finalizedRow] = await db.select().from(balances).where(eq(balances.account, 1))
      expect(finalizedRow?.balance).toEqual(1)
    })
  })

  // Read by truthiness a head of 0 looks like no finality, so the undo log is never written.
  describe('class-T undo with a finalized head of block 0', () => {
    const balances = pgTable('balances', {
      account: integer().primaryKey(),
      balance: integer().notNull(),
    })

    beforeEach(async () => {
      await execute(`
        DROP SCHEMA IF EXISTS "public" CASCADE;
        CREATE SCHEMA IF NOT EXISTS "public";
        CREATE TABLE balances (
          account integer PRIMARY KEY,
          balance integer NOT NULL
        );
      `)
    })

    it('rolls back a fork when only the genesis block is finalized', async () => {
      portal = await mockPortal([
        ...[1, 2].map(
          (block): MockResponse => ({
            statusCode: 200,
            data: [{ header: { number: block, hash: `0x${block}`, timestamp: block * 1000 } }],
            head: { finalized: { number: 0, hash: '0x0' } },
          }),
        ),
        {
          // Forks block 2; the safe ancestor is block 1, itself unfinalized.
          statusCode: 409,
          data: {
            previousBlocks: [
              { number: 1, hash: '0x1' },
              { number: 2, hash: '0x2a' },
            ],
          },
        },
        {
          statusCode: 200,
          data: [
            { header: { number: 2, hash: '0x2a', timestamp: 2000 } },
            { header: { number: 3, hash: '0x3a', timestamp: 3000 } },
          ],
          head: { finalized: { number: 0, hash: '0x0' } },
        },
      ])

      let rolledBack: number[] | undefined

      await evmPortalStream({
        id: 'test',
        portal: portal.url,
        outputs: blockDecoder({ from: 0, to: 3 }),
      }).pipeTo(
        drizzleTarget({
          db,
          tables: [balances],
          onData: async ({ tx, data }) => {
            for (const b of data) {
              await tx.insert(balances).values({ account: b.number, balance: b.number }).onConflictDoNothing()
            }
          },
          onAfterRollback: async ({ tx, cursor }) => {
            expect(cursor.number).toEqual(1)

            const rows = await tx.select().from(balances)
            rolledBack = rows.map((r) => r.account).sort()
          },
        }),
      )

      // Block 2 was undone; block 1 predates the fork and stays.
      expect(rolledBack).toEqual([1])
    })
  })

  // The undo log tags a batch's writes with its last block, so a fork to a block inside a shared
  // batch would undo the ancestor's own writes too.
  describe('class-T fork after a response without a finalized head', () => {
    const balances = pgTable('balances', {
      account: integer().primaryKey(),
      balance: integer().notNull(),
    })

    const finalizedBlockOne: MockResponse = {
      statusCode: 200,
      data: [{ header: { number: 1, hash: '0x1', timestamp: 1000 } }],
      head: { finalized: { number: 1, hash: '0x1' } },
    }

    const forkAfterHeaderlessResponse: MockResponse[] = [
      {
        // The header is gone, but blocks 2-4 are still above the finalized block 1.
        statusCode: 200,
        data: [2, 3, 4].map((n) => ({ header: { number: n, hash: `0x${n}`, timestamp: n * 1000 } })),
      },
      {
        // Forks blocks 3 and 4; the ancestor is block 2.
        statusCode: 409,
        data: {
          previousBlocks: [
            { number: 1, hash: '0x1' },
            { number: 2, hash: '0x2' },
            { number: 3, hash: '0x3a' },
          ],
        },
      },
      {
        statusCode: 200,
        data: [3, 4, 5].map((n) => ({ header: { number: n, hash: `0x${n}a`, timestamp: n * 1000 } })),
        head: { finalized: { number: 1, hash: '0x1' } },
      },
    ]

    /** Writes one row per block and reports the cursor a rollback lands on. */
    function balancesTarget(onRollback?: (cursor: number) => void) {
      return drizzleTarget<{ number: number }[]>({
        db,
        tables: [balances],
        onData: async ({ tx, data }) => {
          for (const b of data) {
            await tx.insert(balances).values({ account: b.number, balance: b.number }).onConflictDoNothing()
          }
        },
        onAfterRollback: async ({ cursor }) => {
          onRollback?.(cursor.number)
        },
      })
    }

    async function accounts() {
      const rows = await db.select().from(balances)

      return rows.map((r) => r.account).sort((a, b) => a - b)
    }

    beforeEach(async () => {
      await execute(`
        DROP SCHEMA IF EXISTS "public" CASCADE;
        CREATE SCHEMA IF NOT EXISTS "public";
        CREATE TABLE balances (
          account integer PRIMARY KEY,
          balance integer NOT NULL
        );
      `)
    })

    withPortal('keeps the writes of an ancestor block that arrived without the header', async ({ portal: serve }) => {
      const portal = await serve([finalizedBlockOne, ...forkAfterHeaderlessResponse])

      let forkCursor: number | undefined

      await evmPortalStream({ id: 'test', portal: portal.url, outputs: blockDecoder({ from: 0, to: 5 }) }).pipeTo(
        balancesTarget((cursor) => {
          forkCursor = cursor
        }),
      )

      expect(forkCursor).toEqual(2)
      expect(await accounts()).toEqual([1, 2, 3, 4, 5])
    })

    // The second run knows the floor only from the persisted state. In one shared batch, the rollback
    // to block 2 would remove the rows of block 2 with no error.
    withPortal(
      'keeps the writes of an ancestor block that arrived without the header after a restart',
      async ({ portal: serve }) => {
        const first = await serve([finalizedBlockOne])

        await evmPortalStream({ id: 'test', portal: first.url, outputs: blockDecoder({ from: 0, to: 1 }) }).pipeTo(
          balancesTarget(),
        )

        const second = await serve(forkAfterHeaderlessResponse)

        let forkCursor: number | undefined

        await evmPortalStream({ id: 'test', portal: second.url, outputs: blockDecoder({ from: 0, to: 5 }) }).pipeTo(
          balancesTarget((cursor) => {
            forkCursor = cursor
          }),
        )

        expect(forkCursor).toEqual(2)
        expect(await accounts()).toEqual([1, 2, 3, 4, 5])
      },
    )
  })

  describe('forks on tables with foreign keys', () => {
    const parentTable = pgTable('parent', {
      id: integer().primaryKey(),
      text: varchar().notNull(),
    })
    const childTable = pgTable('child', {
      id: integer().primaryKey(),
      text: varchar().notNull(),
      parent_id: integer().references(() => parentTable.id),
    })

    beforeEach(async () => {
      await execute(`
        DROP SCHEMA IF EXISTS "public" CASCADE;       
        CREATE SCHEMA IF NOT EXISTS "public";
        CREATE TABLE parent (
          id SERIAL PRIMARY KEY,
          text TEXT NOT NULL
        );

        -- Child table
        CREATE TABLE child (
            id SERIAL PRIMARY KEY,
            parent_id INT NOT NULL REFERENCES parent(id),
            text TEXT NOT NULL
        );
     `)
    })

    it('should remove child entity first', async () => {
      portal = await mockPortal([
        ...new Array(4).fill(null).map((_, i): MockResponse => {
          const block = i + 1
          return {
            // 1. The First response is okay, it gets 5 blocks
            statusCode: 200,
            data: [{ header: { number: block, hash: `0x${block}`, timestamp: block * 1000 } }],
            head: {
              finalized: {
                number: 1,
                hash: '0x1',
              },
            },
          }
        }),

        {
          // 2. A reorg for 2 blocks happens
          statusCode: 409,
          data: {
            previousBlocks: [
              // Unforked blocks
              { number: 2, hash: '0x2' },
              { number: 3, hash: '0x3' },
              // Forked blocks
              { number: 4, hash: '0x4a' },
            ],
          },
        },
        {
          statusCode: 200,
          data: [
            { header: { number: 4, hash: '0x4a', timestamp: 4000 } },
            { header: { number: 5, hash: '0x5a', timestamp: 5000 } },
          ],
        },
      ])

      let callCount = 0

      await evmPortalStream({
        id: 'test',
        portal: portal.url,
        outputs: blockDecoder({ from: 0, to: 5 }),
      }).pipeTo(
        drizzleTarget({
          db,
          tables: [
            /*
             * We deliberately put child after parent to test FK constraints
             */
            parentTable,
            childTable,
          ],
          onData: async ({ tx, data }) => {
            for (const item of data) {
              const [parent] = await tx
                .insert(parentTable)
                .values({
                  id: item.number,
                  text: item.hash,
                })
                .returning()

              await tx.insert(childTable).values({
                id: item.number,
                text: item.hash,
                parent_id: parent.id,
              })
            }
          },
          onAfterRollback: async () => {
            callCount++
          },
        }),
      )

      expect(callCount).toEqual(1)

      const childs = await db.select().from(childTable).orderBy(childTable.id)
      expect(childs).toMatchInlineSnapshot(`
        [
          {
            "id": 1,
            "parent_id": 1,
            "text": "0x1",
          },
          {
            "id": 2,
            "parent_id": 2,
            "text": "0x2",
          },
          {
            "id": 3,
            "parent_id": 3,
            "text": "0x3",
          },
          {
            "id": 4,
            "parent_id": 4,
            "text": "0x4a",
          },
          {
            "id": 5,
            "parent_id": 5,
            "text": "0x5a",
          },
        ]
      `)

      const parents = await db.select().from(parentTable).orderBy(parentTable.id)
      expect(parents).toMatchInlineSnapshot(`
        [
          {
            "id": 1,
            "text": "0x1",
          },
          {
            "id": 2,
            "text": "0x2",
          },
          {
            "id": 3,
            "text": "0x3",
          },
          {
            "id": 4,
            "text": "0x4a",
          },
          {
            "id": 5,
            "text": "0x5a",
          },
        ]
      `)
    })
  })

  // The snapshot trigger runs against the base table's real columns (NEW./OLD.), not the Drizzle
  // property keys. A schema that maps a camelCase key to a snake_case column must still snapshot
  // and roll back correctly instead of failing with `column "..." does not exist`.
  describe('snapshot trigger with a camelCase-to-snake_case column mapping', () => {
    const items = pgTable('items', {
      itemId: integer('item_id').primaryKey(),
      itemValue: integer('item_value').notNull(),
    })

    beforeEach(async () => {
      await execute(`
        DROP SCHEMA IF EXISTS "public" CASCADE;
        CREATE SCHEMA IF NOT EXISTS "public";
        CREATE TABLE items (
          item_id integer PRIMARY KEY,
          item_value integer NOT NULL
        );
      `)
    })

    it('rolls back to the pre-fork value without a missing-column error', async () => {
      portal = await mockPortal(forkAtBlockTwo())

      let rollbackCount = 0
      let rolledBackValue: number | undefined

      await evmPortalStream({
        id: 'test',
        portal: portal.url,
        outputs: blockDecoder({ from: 0, to: 3 }),
      }).pipeTo(
        drizzleTarget({
          db,
          tables: [items],
          onData: async ({ tx, data }) => {
            for (const b of data) {
              if (b.number === 1) {
                await tx.insert(items).values({ itemId: 1, itemValue: 10 })
              } else if (b.number === 2) {
                await tx.update(items).set({ itemValue: 20 }).where(eq(items.itemId, 1))
              }
            }
          },
          onAfterRollback: async ({ tx }) => {
            rollbackCount++

            // Captured at the rollback point, before block 2's replay overwrites it again.
            const [row] = await tx.select().from(items).where(eq(items.itemId, 1))
            rolledBackValue = row?.itemValue
          },
        }),
      )

      expect(rollbackCount).toEqual(1)
      expect(rolledBackValue).toEqual(10)
    })
  })

  // Columns declared without a name keep the JS property key in `col.name`; only the dialect's
  // casing cache knows the real column, so the trigger has to ask it rather than guess.
  describe('snapshot trigger under dialect-level casing', () => {
    const snakeDb = drizzle(pool, { casing: 'snake_case' })

    const items = pgTable('items', {
      itemId: integer().primaryKey(),
      itemValue: integer().notNull(),
    })

    beforeEach(async () => {
      await execute(`
        DROP SCHEMA IF EXISTS "public" CASCADE;
        CREATE SCHEMA IF NOT EXISTS "public";
        CREATE TABLE items (
          item_id integer PRIMARY KEY,
          item_value integer NOT NULL
        );
      `)
    })

    it('rolls back to the pre-fork value without a missing-column error', async () => {
      portal = await mockPortal(forkAtBlockTwo())

      let rolledBackValue: number | undefined

      await evmPortalStream({
        id: 'test',
        portal: portal.url,
        outputs: blockDecoder({ from: 0, to: 3 }),
      }).pipeTo(
        drizzleTarget({
          db: snakeDb,
          tables: [items],
          onData: async ({ tx, data }) => {
            for (const b of data) {
              if (b.number === 1) {
                await tx.insert(items).values({ itemId: 1, itemValue: 10 })
              } else if (b.number === 2) {
                await tx.update(items).set({ itemValue: 20 }).where(eq(items.itemId, 1))
              }
            }
          },
          onAfterRollback: async ({ tx }) => {
            const [row] = await tx.select().from(items).where(eq(items.itemId, 1))
            rolledBackValue = row?.itemValue
          },
        }),
      )

      expect(rolledBackValue).toEqual(10)
    })
  })

  // The undo copy runs inside Postgres, so values keep their driver representation. Reading them
  // into JS and writing them back through the ORM would re-encode what the driver already encoded.
  describe('rollback of non-scalar column types', () => {
    const records = pgTable('records', {
      recordId: integer('record_id').primaryKey(),
      payload: jsonb('payload').notNull(),
      amount: numeric('amount').notNull(),
      seenAt: timestamp('seen_at', { withTimezone: true }).notNull(),
    })

    beforeEach(async () => {
      await execute(`
        DROP SCHEMA IF EXISTS "public" CASCADE;
        CREATE SCHEMA IF NOT EXISTS "public";
        CREATE TABLE records (
          record_id integer PRIMARY KEY,
          payload jsonb NOT NULL,
          amount numeric NOT NULL,
          seen_at timestamptz NOT NULL
        );
      `)
    })

    it('restores jsonb, numeric and timestamp values unchanged', async () => {
      portal = await mockPortal(forkAtBlockTwo())

      const payload = { tag: 'v1', nested: { n: 1 } }
      const seenAt = new Date('2024-01-01T00:00:00.000Z')
      let restored: typeof records.$inferSelect | undefined

      await evmPortalStream({
        id: 'test',
        portal: portal.url,
        outputs: blockDecoder({ from: 0, to: 3 }),
      }).pipeTo(
        drizzleTarget({
          db,
          tables: [records],
          onData: async ({ tx, data }) => {
            for (const b of data) {
              if (b.number === 1) {
                await tx.insert(records).values({ recordId: 1, payload, amount: '123.456', seenAt })
              } else if (b.number === 2) {
                await tx
                  .update(records)
                  .set({ payload: { tag: 'v2' }, amount: '999.999', seenAt: new Date('2025-06-06T12:00:00.000Z') })
                  .where(eq(records.recordId, 1))
              }
            }
          },
          onAfterRollback: async ({ tx }) => {
            const [row] = await tx.select().from(records).where(eq(records.recordId, 1))
            restored = row
          },
        }),
      )

      expect(restored?.payload).toEqual(payload)
      expect(restored?.amount).toEqual('123.456')
      expect(restored?.seenAt?.toISOString()).toEqual(seenAt.toISOString())
    })
  })

  // Postgres owns the value of these columns and rejects an explicit write, so undo has to leave a
  // stored generated column alone and claim an identity key through OVERRIDING SYSTEM VALUE.
  describe('rollback of columns Postgres writes itself', () => {
    const generated = pgTable('gen', {
      id: integer('id').primaryKey(),
      amount: integer('amount').notNull(),
      doubled: integer('doubled').generatedAlwaysAs(sql`"amount" * 2`),
    })

    const identity = pgTable('ident', {
      id: integer('id').generatedAlwaysAsIdentity().primaryKey(),
      amount: integer('amount').notNull(),
    })

    beforeEach(async () => {
      await execute(`
        DROP SCHEMA IF EXISTS "public" CASCADE;
        CREATE SCHEMA IF NOT EXISTS "public";
        CREATE TABLE gen (
          id integer PRIMARY KEY,
          amount integer NOT NULL,
          doubled integer GENERATED ALWAYS AS (amount * 2) STORED
        );
        CREATE TABLE ident (
          id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
          amount integer NOT NULL
        );
      `)
    })

    it('rolls back a stored generated column by letting Postgres recompute it', async () => {
      portal = await mockPortal(forkAtBlockTwo())

      let restored: typeof generated.$inferSelect | undefined

      await evmPortalStream({
        id: 'test',
        portal: portal.url,
        outputs: blockDecoder({ from: 0, to: 3 }),
      }).pipeTo(
        drizzleTarget({
          db,
          tables: [generated],
          onData: async ({ tx, data }) => {
            for (const b of data) {
              if (b.number === 1) {
                await tx.insert(generated).values({ id: 1, amount: 10 })
              } else if (b.number === 2) {
                await tx.update(generated).set({ amount: 20 }).where(eq(generated.id, 1))
              }
            }
          },
          onAfterRollback: async ({ tx }) => {
            const [row] = await tx.select().from(generated).where(eq(generated.id, 1))
            restored = row
          },
        }),
      )

      expect(restored?.amount).toEqual(10)
      expect(restored?.doubled).toEqual(20)
    })

    it('rolls back a GENERATED ALWAYS AS IDENTITY key', async () => {
      portal = await mockPortal(forkAtBlockTwo())

      let restored: typeof identity.$inferSelect | undefined

      await evmPortalStream({
        id: 'test',
        portal: portal.url,
        outputs: blockDecoder({ from: 0, to: 3 }),
      }).pipeTo(
        drizzleTarget({
          db,
          tables: [identity],
          onData: async ({ tx, data }) => {
            for (const b of data) {
              if (b.number === 1) {
                await tx.insert(identity).values({ amount: 10 })
              } else if (b.number === 2) {
                await tx.update(identity).set({ amount: 20 }).where(eq(identity.id, 1))
              }
            }
          },
          onAfterRollback: async ({ tx }) => {
            const [row] = await tx.select().from(identity).where(eq(identity.id, 1))
            restored = row
          },
        }),
      )

      expect(restored?.id).toEqual(1)
      expect(restored?.amount).toEqual(10)
    })
  })

  // The snapshot table stays when the tracked schema changes.
  describe('snapshot table after a tracked schema change', () => {
    const itemsBefore = pgTable('items', {
      itemId: integer('item_id').primaryKey(),
      a: integer('a').notNull(),
    })

    const itemsAfter = pgTable('items', {
      itemId: integer('item_id').primaryKey(),
      a: integer('a').notNull(),
      b: integer('b'),
    })

    const itemsWithRequired = pgTable('items', {
      itemId: integer('item_id').primaryKey(),
      a: integer('a').notNull(),
      b: integer('b').notNull().default(0),
    })

    const itemsRenamedToB = pgTable('items', {
      itemId: integer('item_id').primaryKey(),
      b: integer('b').notNull(),
    })

    const itemsKeyOnly = pgTable('items', {
      itemId: integer('item_id').primaryKey(),
    })

    type Item = typeof itemsAfter.$inferSelect
    type ItemsTable = PgTableWithColumns<any> & { itemId: AnyPgColumn }

    // An older SDK version named the snapshot columns by the Drizzle property keys. Its trigger
    // then failed on each write, so such a table is always empty.
    const legacySnapshotTable = `
      CREATE TABLE items__snapshots (
        "itemId" integer,
        a integer,
        "___sqd__operation" TEXT NOT NULL,
        "___sqd__block_number" BIGINT NOT NULL,
        PRIMARY KEY ("___sqd__block_number", "itemId")
      );
    `

    const systemColumns = ['___sqd__operation', '___sqd__block_number', '___sqd__pipe_id']

    const keyRefusal = { code: 'E2109' }
    const missingValueRefusal = { code: 'E2110' }

    const test = withPortal.extend<{
      snapshotWriter: PoolClient
      pipeRole: { name: string; db: NodePgDatabase }
      itemsSchema: (name: string) => Promise<PgSchema>
      withSearchPath: (searchPath: string) => NodePgDatabase
    }>({
      snapshotWriter: async ({}, use) => {
        const client = await pool.connect()
        await use(client)
        await client.query('ROLLBACK')
        client.release()
      },
      // A role that owns the tracked table, but not the snapshot table.
      pipeRole: async ({}, use) => {
        // A role belongs to the cluster, so each run gets its own name.
        const role = `sqd_test_pipe_${randomUUID().replaceAll('-', '')}`
        const url = new URL(dsnUrl)
        url.username = role
        url.password = role

        await execute(`CREATE ROLE ${role} LOGIN PASSWORD '${role}'`)
        const rolePool = new Pool({ connectionString: url.toString() })

        await use({ name: role, db: drizzle(rolePool) })

        await rolePool.end()
        await execute(`DROP OWNED BY ${role}; DROP ROLE ${role};`)
      },
      // Each schema gets its own "items" table.
      itemsSchema: async ({}, use) => {
        const created: string[] = []

        await use(async (name) => {
          created.push(name)
          await execute(`
            DROP SCHEMA IF EXISTS "${name}" CASCADE;
            CREATE SCHEMA "${name}";
            CREATE TABLE "${name}".items (
              item_id integer PRIMARY KEY,
              a integer NOT NULL
            );
          `)

          return pgSchema(name)
        })

        for (const name of created) {
          await execute(`DROP SCHEMA "${name}" CASCADE`)
        }
      },
      withSearchPath: async ({}, use) => {
        const pools: Pool[] = []

        await use((searchPath) => {
          const searchPathPool = new Pool({ connectionString: dsnUrl, options: `-c search_path=${searchPath}` })
          pools.push(searchPathPool)

          return drizzle(searchPathPool)
        })

        for (const searchPathPool of pools) {
          await searchPathPool.end()
        }
      },
    })

    beforeEach(async () => {
      await execute(`
        DROP SCHEMA IF EXISTS "public" CASCADE;
        CREATE SCHEMA IF NOT EXISTS "public";
        CREATE TABLE items (
          item_id integer PRIMARY KEY,
          a integer NOT NULL
        );
      `)
    })

    async function lockWaitsOn(table: string): Promise<number> {
      const res = await execute<{ waits: number }>(
        `SELECT count(*)::int AS waits FROM pg_locks l JOIN pg_class c ON c.oid = l.relation WHERE c.relname = $1 AND NOT l.granted`,
        [table],
      )

      return res.rows[0].waits
    }

    async function readItem(): Promise<Item | undefined> {
      const res = await execute<Item>(`SELECT item_id AS "itemId", a, b FROM items WHERE item_id = 1`)

      return res.rows[0]
    }

    async function snapshotColumns(): Promise<string[]> {
      const res = await execute<{ column_name: string }>(
        `SELECT column_name FROM information_schema.columns WHERE table_name = 'items__snapshots' ORDER BY ordinal_position`,
      )

      return res.rows.map((row) => row.column_name)
    }

    function startTarget(
      url: string,
      tables: Parameters<typeof drizzleTarget>[0]['tables'],
      { to = 2, database = db }: { to?: number; database?: NodePgDatabase } = {},
    ) {
      return evmPortalStream({
        id: 'test',
        portal: url,
        outputs: blockDecoder({ from: 0, to }),
      }).pipeTo(drizzleTarget({ db: database, tables, onData: async () => {} }))
    }

    /** Block 1 inserts the item at the finalized head, and block 2 changes it above that head. */
    async function writeBeforeFork(
      url: string,
      table: ItemsTable = itemsBefore,
      { change = 'update', database = db }: { change?: 'update' | 'delete'; database?: NodePgDatabase } = {},
    ) {
      await evmPortalStream({
        id: 'test',
        portal: url,
        outputs: blockDecoder({ from: 0, to: 2 }),
      }).pipeTo(
        drizzleTarget({
          db: database,
          tables: [table],
          onData: async ({ tx, data }) => {
            for (const b of data) {
              if (b.number === 1) {
                await tx.insert(table).values({ itemId: 1, a: 10 })
              } else if (b.number === 2 && change === 'update') {
                await tx.update(table).set({ a: 20 }).where(eq(table.itemId, 1))
              } else if (b.number === 2) {
                await tx.delete(table).where(eq(table.itemId, 1))
              }
            }
          },
        }),
      )
    }

    /** Forks block 2 off, runs the target to block 3, and returns the item as the rollback left it. */
    async function itemAfterRollback(chain: MockChainPortal, table: ItemsTable, database: NodePgDatabase = db) {
      chain.fork(1)
      chain.setHead({ latest: 3 })

      let rolledBack: Record<string, unknown> | undefined

      await evmPortalStream({
        id: 'test',
        portal: chain.url,
        outputs: blockDecoder({ from: 0, to: 3 }),
      }).pipeTo(
        drizzleTarget({
          db: database,
          tables: [table],
          onData: async () => {},
          onAfterRollback: async ({ tx }) => {
            const [row] = await tx.select().from(table).where(eq(table.itemId, 1))
            rolledBack = row
          },
        }),
      )

      return rolledBack
    }

    withPortal('keeps the undo log working after a column is added', async ({ portal: serve }) => {
      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

      await writeBeforeFork(chain.url)

      await execute(`ALTER TABLE items ADD COLUMN b integer`)
      chain.fork(1)
      chain.setHead({ latest: 3 })

      let rolledBack: Item | undefined

      await evmPortalStream({
        id: 'test',
        portal: chain.url,
        outputs: blockDecoder({ from: 0, to: 3 }),
      }).pipeTo(
        drizzleTarget({
          db,
          tables: [itemsAfter],
          onData: async ({ tx, data }) => {
            for (const b of data) {
              await tx
                .update(itemsAfter)
                .set({ a: b.number * 10, b: b.number })
                .where(eq(itemsAfter.itemId, 1))
            }
          },
          onAfterRollback: async ({ tx, cursor }) => {
            const [row] = await tx.select().from(itemsAfter).where(eq(itemsAfter.itemId, 1))
            rolledBack = row
          },
        }),
      )

      // The before-image predates column "b", so the restore writes NULL into it.
      expect(rolledBack).toEqual({ itemId: 1, a: 10, b: null })
      expect(await readItem()).toEqual({ itemId: 1, a: 30, b: 3 })
    })

    withPortal('restores the value that the migration gave a new column', async ({ portal: serve }) => {
      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

      await writeBeforeFork(chain.url)
      await execute(`ALTER TABLE items ADD COLUMN b integer DEFAULT 7`)

      expect(await itemAfterRollback(chain, itemsAfter)).toEqual({ itemId: 1, a: 10, b: 7 })
    })

    withPortal('rebuilds an empty snapshot table with a different primary key', async ({ portal: serve }) => {
      await execute(legacySnapshotTable)

      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

      await writeBeforeFork(chain.url)

      expect(await itemAfterRollback(chain, itemsBefore)).toEqual({ itemId: 1, a: 10 })
    })

    withPortal('refuses to rebuild a snapshot table that holds undo data', async ({ portal: serve }) => {
      await execute(legacySnapshotTable)
      await execute(`INSERT INTO items__snapshots VALUES (1, 10, 'UPDATE', 2)`)

      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

      await expect(writeBeforeFork(chain.url)).rejects.toThrowErrorMatchingInlineSnapshot(`
        [TargetConfiguration: Snapshot table items__snapshots has the primary key {itemId,___sqd__block_number,___sqd__pipe_id}, but the tracked table needs {___sqd__pipe_id,___sqd__block_number,item_id}. The snapshot table holds undo data for unfinalized blocks, and a rebuild deletes this data. Restore the previous primary key of the tracked table. As an alternative, delete all rows of the snapshot table: a fork then cannot undo the writes of these blocks.

        See: https://docs.sqd.dev/en/sdk/pipes-sdk/errors/E2109]
      `)

      const snapshots = await execute(`SELECT * FROM items__snapshots`)
      expect(snapshots.rowCount).toBe(1)
    })

    withPortal('counts only the undo data above the finalized block', async ({ portal: serve }) => {
      const chain = await serve({ latest: 2, finalized: 2, blocksPerResponse: 1 })

      await startTarget(chain.url, [itemsBefore])
      await execute(`DROP TABLE items__snapshots`)
      await execute(legacySnapshotTable)
      await execute(`INSERT INTO items__snapshots VALUES (1, 10, 'UPDATE', 3)`)

      await expect(startTarget(chain.url, [itemsBefore])).rejects.toMatchObject(keyRefusal)

      // No fork goes below the finalized block 2, so this row is not undo data.
      await execute(`UPDATE items__snapshots SET "___sqd__block_number" = 2`)
      await startTarget(chain.url, [itemsBefore])

      expect(await snapshotColumns()).toEqual(['item_id', 'a', ...systemColumns])
    })

    // The target keeps its tracker between runs, so each run must build the set-up script again.
    withPortal('repeats the refusal when the same target runs again', async ({ portal: serve }) => {
      await execute(legacySnapshotTable)
      await execute(`INSERT INTO items__snapshots VALUES (1, 10, 'UPDATE', 2)`)

      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })
      const target = drizzleTarget({ db, tables: [itemsBefore], onData: async () => {} })
      const run = () =>
        evmPortalStream({
          id: 'test',
          portal: chain.url,
          outputs: blockDecoder({ from: 0, to: 2 }),
        }).pipeTo(target)

      await expect(run()).rejects.toMatchObject(keyRefusal)
      await expect(run()).rejects.toMatchObject(keyRefusal)
    })

    test('refuses a rebuild when a writer commits undo data while the setup waits', async ({
      portal: serve,
      snapshotWriter,
    }) => {
      await execute(legacySnapshotTable)
      await snapshotWriter.query('BEGIN')
      await snapshotWriter.query(`INSERT INTO items__snapshots VALUES (1, 10, 'UPDATE', 2)`)

      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })
      const refused = expect(writeBeforeFork(chain.url)).rejects.toMatchObject(keyRefusal)

      // The setup waits for the writer's lock, and the writer commits only then.
      await vi.waitFor(async () => expect(await lockWaitsOn('items__snapshots')).toBeGreaterThan(0))
      await snapshotWriter.query('COMMIT')

      await refused

      const snapshots = await execute(`SELECT * FROM items__snapshots`)
      expect(snapshots.rowCount).toBe(1)
    })

    withPortal('gives a new serial column the value of the tracked row', async ({ portal: serve }) => {
      const itemsWithSerial = pgTable('items', {
        itemId: integer('item_id').primaryKey(),
        a: integer('a').notNull(),
        seq: serial('seq'),
      })

      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

      await writeBeforeFork(chain.url)
      await execute(`ALTER TABLE items ADD COLUMN seq serial`)
      await startTarget(chain.url, [itemsWithSerial])

      const snapshots = await execute(
        `SELECT "___sqd__operation" AS operation, seq FROM items__snapshots ORDER BY "___sqd__block_number"`,
      )

      // A rollback deletes the row of the 'INSERT' snapshot, so that snapshot gets no value.
      expect(snapshots.rows).toEqual([
        { operation: 'INSERT', seq: null },
        { operation: 'UPDATE', seq: 1 },
      ])
    })

    withPortal('refuses a new NOT NULL column when a deleted row has no value for it', async ({ portal: serve }) => {
      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

      await writeBeforeFork(chain.url, itemsBefore, { change: 'delete' })
      await execute(`ALTER TABLE items ADD COLUMN b integer NOT NULL DEFAULT 0`)

      await expect(startTarget(chain.url, [itemsWithRequired])).rejects.toThrowErrorMatchingInlineSnapshot(`
        [TargetConfiguration: Snapshot table items__snapshots holds before-images with no value for the NOT NULL columns {b}, up to block 2. A rollback cannot restore these rows. Remove NOT NULL from these columns, and set it again when block 2 is final.

        See: https://docs.sqd.dev/en/sdk/pipes-sdk/errors/E2110]
      `)
    })

    // This is the path that the E2110 message gives: add the column as nullable, set NOT NULL later.
    withPortal(
      'refuses NOT NULL on a column until the before-images without a value are final',
      async ({ portal: serve }) => {
        const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

        await writeBeforeFork(chain.url)
        await execute(`ALTER TABLE items ADD COLUMN b integer`)
        await startTarget(chain.url, [itemsAfter])

        await execute(`UPDATE items SET b = 0; ALTER TABLE items ALTER COLUMN b SET NOT NULL;`)

        await expect(startTarget(chain.url, [itemsWithRequired])).rejects.toMatchObject(missingValueRefusal)

        await execute(`ALTER TABLE items ALTER COLUMN b DROP NOT NULL`)
        chain.setHead({ latest: 3, finalized: 3 })
        await startTarget(chain.url, [itemsAfter], { to: 3 })

        await execute(`ALTER TABLE items ALTER COLUMN b SET NOT NULL`)
        await startTarget(chain.url, [itemsWithRequired], { to: 3 })
      },
    )

    // The database accepts NULL in this column, so a rollback can restore the row.
    withPortal(
      'accepts a before-image without a value when only the Drizzle schema has NOT NULL',
      async ({ portal: serve }) => {
        const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

        await writeBeforeFork(chain.url)
        await execute(`ALTER TABLE items ADD COLUMN b integer`)

        await startTarget(chain.url, [itemsWithRequired])
      },
    )

    withPortal('refuses a new column that can be a renamed column', async ({ portal: serve }) => {
      const itemsRenamed = pgTable('items', {
        itemId: integer('item_id').primaryKey(),
        amount: integer('amount').notNull(),
      })

      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

      await writeBeforeFork(chain.url)
      await execute(`ALTER TABLE items RENAME COLUMN a TO amount`)

      await expect(startTarget(chain.url, [itemsRenamed])).rejects.toThrowErrorMatchingInlineSnapshot(`
        [TargetConfiguration: Snapshot table items__snapshots holds undo data up to block 2, and the tracked table has a column change that the target cannot follow. Columns that the tracked table lost: {a}. New columns: {amount}. New columns with the name of an old column: {}. A rename gives this, or a removal and an addition before one start. If you renamed a column, rename it in the snapshot table too. Otherwise, drop the lost and the replaced columns from the snapshot table. A logical restore of the database (pg_dump) changes the attnum of a column but replaces no column: then clear the comment of each of these snapshot columns. As an alternative, delete all rows of the snapshot table: a fork then cannot undo the writes of these blocks.

        See: https://docs.sqd.dev/en/sdk/pipes-sdk/errors/E2111]
      `)

      await execute(`ALTER TABLE items__snapshots RENAME COLUMN a TO amount`)

      expect(await itemAfterRollback(chain, itemsRenamed)).toEqual({ itemId: 1, amount: 10 })
    })

    // The name is the same, but the column is new, so a fork must not restore the old values.
    withPortal('refuses a column that is removed and added again before one start', async ({ portal: serve }) => {
      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

      await writeBeforeFork(chain.url)
      await execute(`ALTER TABLE items DROP COLUMN a; ALTER TABLE items ADD COLUMN a integer NOT NULL DEFAULT 100;`)

      await expect(startTarget(chain.url, [itemsBefore])).rejects.toMatchObject({ code: 'E2111' })

      await execute(`ALTER TABLE items__snapshots DROP COLUMN a`)

      expect(await itemAfterRollback(chain, itemsBefore)).toEqual({ itemId: 1, a: 100 })
    })

    // An older build of the pipe has no column "b", so its start must not drop the undo data of "b".
    withPortal('refuses a Drizzle schema that lacks a column of the undo data', async ({ portal: serve }) => {
      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

      await execute(`ALTER TABLE items ADD COLUMN b integer DEFAULT 7`)
      await writeBeforeFork(chain.url, itemsAfter)

      await expect(startTarget(chain.url, [itemsBefore])).rejects.toThrowErrorMatchingInlineSnapshot(`
        [TargetConfiguration: Snapshot table items__snapshots has the columns {b}, which the tracked table has but the Drizzle schema does not. An older build of the pipe gives this. A start with this schema cannot undo a change of these columns. Start the pipe with a Drizzle schema that has these columns. If you removed them from the Drizzle schema on purpose, drop them from the snapshot table: a fork then does not restore them.

        See: https://docs.sqd.dev/en/sdk/pipes-sdk/errors/E2113]
      `)

      expect(await snapshotColumns()).toContain('b')
      expect(await itemAfterRollback(chain, itemsAfter)).toEqual({ itemId: 1, a: 10, b: 7 })
    })

    // A trigger from the older schema writes no value for "b", so a deleted row would lose it.
    withPortal(
      'refuses a Drizzle schema that lacks a column of the snapshot table with no undo data',
      async ({ portal: serve }) => {
        const chain = await serve({ latest: 2, finalized: 2, blocksPerResponse: 1 })

        await execute(`ALTER TABLE items ADD COLUMN b integer`)
        await startTarget(chain.url, [itemsAfter])

        await expect(startTarget(chain.url, [itemsBefore])).rejects.toMatchObject({ code: 'E2113' })

        await execute(`ALTER TABLE items__snapshots DROP COLUMN b`)
        await startTarget(chain.url, [itemsBefore])
      },
    )

    // A logical restore gives the tracked column a new attnum, so the comment no longer matches.
    withPortal(
      'takes a column by its name again when its comment is cleared after a restore',
      async ({ portal: serve }) => {
        const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

        await writeBeforeFork(chain.url)
        await execute(`COMMENT ON COLUMN items__snapshots.a IS 'sqd:attnum=9'`)

        await expect(startTarget(chain.url, [itemsBefore])).rejects.toMatchObject({ code: 'E2111' })

        await execute(`COMMENT ON COLUMN items__snapshots.a IS NULL`)

        expect(await itemAfterRollback(chain, itemsBefore)).toEqual({ itemId: 1, a: 10 })
      },
    )

    // Without the comments, the column is taken by its name, so a replaced column needs the documented procedure.
    test('follows a replaced column after the pipe role gets the snapshot table', async ({
      portal: serve,
      pipeRole,
    }) => {
      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })
      const commented = async () => {
        const res = await execute(
          `SELECT count(*)::int AS commented FROM pg_attribute a WHERE a.attrelid = 'items__snapshots'::regclass AND col_description(a.attrelid, a.attnum) IS NOT NULL`,
        )

        return res.rows[0]?.['commented']
      }

      await writeBeforeFork(chain.url)
      await execute(`
        COMMENT ON COLUMN items__snapshots.item_id IS NULL;
        COMMENT ON COLUMN items__snapshots.a IS NULL;
        GRANT USAGE, CREATE ON SCHEMA public TO ${pipeRole.name};
        ALTER TABLE items OWNER TO ${pipeRole.name};
        ALTER TABLE sync OWNER TO ${pipeRole.name};
        ALTER FUNCTION maybe_snapshot_items() OWNER TO ${pipeRole.name};
        GRANT SELECT, INSERT, UPDATE, DELETE ON items__snapshots TO ${pipeRole.name};
      `)

      await writeBeforeFork(chain.url, itemsBefore, { database: pipeRole.db })
      expect(await commented()).toBe(0)

      await execute(`
        ALTER TABLE items DROP COLUMN a;
        ALTER TABLE items ADD COLUMN a integer NOT NULL DEFAULT 100;
        ALTER TABLE items__snapshots OWNER TO ${pipeRole.name};
        ALTER TABLE items__snapshots DROP COLUMN a;
      `)

      expect(await itemAfterRollback(chain, itemsBefore, pipeRole.db)).toEqual({ itemId: 1, a: 100 })
      expect(await commented()).toBe(2)
    })

    withPortal('gives each snapshot column the attnum of its tracked column', async ({ portal: serve }) => {
      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

      await execute(`ALTER TABLE items DROP COLUMN a; ALTER TABLE items ADD COLUMN a integer NOT NULL DEFAULT 0;`)
      await startTarget(chain.url, [itemsBefore])

      const identities = await execute(`
        SELECT a.attname AS name, col_description(a.attrelid, a.attnum) AS identity
        FROM pg_attribute a
        WHERE a.attrelid = 'items__snapshots'::regclass AND a.attnum > 0 AND NOT a.attisdropped
        ORDER BY a.attnum
      `)

      // Column "a" of the tracked table has attnum 3: the dropped column keeps attnum 2.
      expect(identities.rows).toEqual([
        { name: 'item_id', identity: 'sqd:attnum=1' },
        { name: 'a', identity: 'sqd:attnum=3' },
        { name: '___sqd__operation', identity: null },
        { name: '___sqd__block_number', identity: null },
        { name: '___sqd__pipe_id', identity: null },
      ])
    })

    withPortal('makes the snapshot table again when it holds no undo data', async ({ portal: serve }) => {
      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

      await startTarget(chain.url, [itemsBefore])
      await execute(`
        ALTER TABLE items__snapshots ADD COLUMN removed integer;
        INSERT INTO items__snapshots (item_id, a, removed, "___sqd__operation", "___sqd__block_number")
        VALUES (1, 10, 5, 'UPDATE', 1);
        ALTER TABLE items RENAME COLUMN a TO b;
      `)

      // Block 1 is final, so no fork restores this row, and a rename needs no snapshot change.
      await startTarget(chain.url, [itemsRenamedToB])

      expect(await snapshotColumns()).toEqual(['item_id', 'b', ...systemColumns])
    })

    withPortal(
      'drops a removed column, so a later column with its name gets the new value',
      async ({ portal: serve }) => {
        const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

        await writeBeforeFork(chain.url)
        await execute(`ALTER TABLE items DROP COLUMN a`)
        await startTarget(chain.url, [itemsKeyOnly])

        expect(await snapshotColumns()).toEqual(['item_id', ...systemColumns])

        await execute(`ALTER TABLE items ADD COLUMN a integer NOT NULL DEFAULT 100`)

        expect(await itemAfterRollback(chain, itemsBefore)).toEqual({ itemId: 1, a: 100 })
      },
    )

    // Postgres cuts the snapshot table name to the name of the tracked table, so a rebuild drops the tracked table.
    withPortal(
      'refuses a tracked table whose snapshot table name finds the tracked table',
      async ({ portal: serve }) => {
        const longName = `t${'x'.repeat(62)}`
        const long = pgTable(longName, { id: integer('id').primaryKey() })

        await execute(`CREATE TABLE "${longName}" (id integer PRIMARY KEY)`)

        const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

        await expect(startTarget(chain.url, [long])).rejects.toMatchObject({ code: 'E2112' })

        const tracked = await execute(`SELECT to_regclass('"${longName}"') IS NOT NULL AS exists`)
        expect(tracked.rows).toEqual([{ exists: true }])
      },
    )

    // The set-up script is in a dollar-quoted block, and this name holds the default tags.
    withPortal('sets up a column whose name holds a dollar-quote tag', async ({ portal: serve }) => {
      const tagName = 'cost$sqd$$'
      const itemsWithTag = pgTable('items', {
        itemId: integer('item_id').primaryKey(),
        a: integer('a').notNull(),
        cost: integer(tagName),
      })

      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

      await writeBeforeFork(chain.url)
      await execute(`ALTER TABLE items ADD COLUMN "${tagName}" integer DEFAULT 7`)

      expect(await itemAfterRollback(chain, itemsWithTag)).toEqual({ itemId: 1, a: 10, cost: 7 })
    })

    // Postgres cuts a name at 63 bytes, so the catalog holds a shorter name than the schema gives.
    withPortal('restarts a table that has names longer than 63 bytes', async ({ portal: serve }) => {
      const longKey = `k${'x'.repeat(69)}`
      const longValue = `v${'x'.repeat(69)}`
      const wide = pgTable('wide', {
        id: integer(longKey).primaryKey(),
        value: integer(longValue).notNull(),
      })

      await execute(`CREATE TABLE wide ("${longKey}" integer PRIMARY KEY, "${longValue}" integer NOT NULL)`)

      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })
      const run = () =>
        evmPortalStream({
          id: 'test',
          portal: chain.url,
          outputs: blockDecoder({ from: 0, to: 2 }),
        }).pipeTo(
          drizzleTarget({
            db,
            tables: [wide],
            onData: async ({ tx, data }) => {
              for (const b of data) {
                if (b.number === 1) {
                  await tx.insert(wide).values({ id: 1, value: 10 })
                } else if (b.number === 2) {
                  await tx.update(wide).set({ value: 20 }).where(eq(wide.id, 1))
                }
              }
            },
          }),
        )

      await run()
      await run()

      const snapshots = await execute(`SELECT * FROM wide__snapshots`)
      expect(snapshots.rowCount).toBe(2)
    })

    withPortal('adds a NOT NULL column when the table holds only inserted keys', async ({ portal: serve }) => {
      await execute(`
        CREATE TABLE items__snapshots (
          item_id integer,
          a integer,
          "___sqd__operation" TEXT NOT NULL,
          "___sqd__block_number" BIGINT NOT NULL,
          PRIMARY KEY ("___sqd__block_number", item_id)
        );
        INSERT INTO items__snapshots VALUES (1, 10, 'INSERT', 5);
        ALTER TABLE items ADD COLUMN b integer NOT NULL DEFAULT 0;
      `)

      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

      await evmPortalStream({
        id: 'test',
        portal: chain.url,
        outputs: blockDecoder({ from: 0, to: 2 }),
      }).pipeTo(drizzleTarget({ db, tables: [itemsWithRequired], onData: async () => {} }))

      const snapshots = await execute(`SELECT item_id, b FROM items__snapshots`)
      expect(snapshots.rows).toEqual([{ item_id: 1, b: null }])
    })

    test('refuses a NOT NULL column when a writer commits a before-image while the setup waits', async ({
      portal: serve,
      snapshotWriter,
    }) => {
      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

      await evmPortalStream({
        id: 'test',
        portal: chain.url,
        outputs: blockDecoder({ from: 0, to: 2 }),
      }).pipeTo(drizzleTarget({ db, tables: [itemsBefore], onData: async () => {} }))

      await execute(`ALTER TABLE items ADD COLUMN b integer NOT NULL DEFAULT 0`)
      await snapshotWriter.query('BEGIN')
      await snapshotWriter.query(`INSERT INTO items__snapshots VALUES (1, 10, 'UPDATE', 5)`)

      const refused = expect(
        evmPortalStream({
          id: 'test',
          portal: chain.url,
          outputs: blockDecoder({ from: 0, to: 2 }),
        }).pipeTo(drizzleTarget({ db, tables: [itemsWithRequired], onData: async () => {} })),
      ).rejects.toMatchObject(missingValueRefusal)

      await vi.waitFor(async () => expect(await lockWaitsOn('items__snapshots')).toBeGreaterThan(0))
      await snapshotWriter.query('COMMIT')

      await refused
    })

    // A lock that conflicts with a writer waits for this writer, and the test times out.
    test('does not wait for a writer of the snapshot table on a restart with no schema change', async ({
      portal: serve,
      snapshotWriter,
    }) => {
      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

      await startTarget(chain.url, [itemsBefore])

      await snapshotWriter.query('BEGIN')
      await snapshotWriter.query(`INSERT INTO items__snapshots VALUES (1, 10, 'UPDATE', 99)`)

      await startTarget(chain.url, [itemsBefore])
    })

    test('locks the tracked table before the snapshot table, as a writer does', async ({
      portal: serve,
      snapshotWriter,
    }) => {
      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

      await startTarget(chain.url, [itemsBefore])
      await execute(`ALTER TABLE items ADD COLUMN b integer`)

      await snapshotWriter.query('BEGIN')
      await snapshotWriter.query(`UPDATE items SET a = a`)

      const setup = startTarget(chain.url, [itemsAfter])
      await vi.waitFor(async () => expect(await lockWaitsOn('items')).toBeGreaterThan(0))

      // If the setup holds the snapshot table, this write deadlocks, and the short timeout makes the writer the victim.
      await snapshotWriter.query(`SET LOCAL deadlock_timeout = '10ms'`)
      await snapshotWriter.query(`INSERT INTO items__snapshots VALUES (1, 10, 'UPDATE', 99)`)
      await snapshotWriter.query('COMMIT')

      await setup

      const columns = await execute(
        `SELECT column_name FROM information_schema.columns WHERE table_name = 'items__snapshots' AND column_name = 'b'`,
      )
      expect(columns.rowCount).toBe(1)
    })

    test('takes no snapshot lock while it waits for a second tracked table', async ({
      portal: serve,
      snapshotWriter,
    }) => {
      const other = pgTable('other', { id: integer('id').primaryKey() })

      await execute(`CREATE TABLE other (id integer PRIMARY KEY)`)

      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

      // The target sets up the tables in the reverse order, so "items" comes before "other".
      await startTarget(chain.url, [other, itemsBefore])
      await execute(`ALTER TABLE items ADD COLUMN b integer`)

      await snapshotWriter.query('BEGIN')
      await snapshotWriter.query(`UPDATE other SET id = id`)

      const setup = startTarget(chain.url, [other, itemsAfter])
      await vi.waitFor(async () => expect(await lockWaitsOn('other')).toBeGreaterThan(0))

      // The batch cleanup deletes from each snapshot table. If the set-up holds one, the writer is the deadlock victim.
      await snapshotWriter.query(`SET LOCAL deadlock_timeout = '10ms'`)
      await snapshotWriter.query(`DELETE FROM items__snapshots`)
      await snapshotWriter.query('COMMIT')

      await setup

      expect(await snapshotColumns()).toContain('b')
    })

    // The key check must ignore INCLUDE columns: ON CONFLICT accepts such a key.
    withPortal('keeps a snapshot table whose primary key has INCLUDE columns', async ({ portal: serve }) => {
      await execute(`
        CREATE TABLE items__snapshots (
          item_id integer,
          a integer,
          "___sqd__operation" TEXT NOT NULL,
          "___sqd__block_number" BIGINT NOT NULL,
          PRIMARY KEY ("___sqd__block_number", item_id) INCLUDE (a)
        );
        INSERT INTO items__snapshots VALUES (1, 10, 'UPDATE', 5);
      `)

      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

      await writeBeforeFork(chain.url)

      const snapshots = await execute(
        `SELECT item_id, a, "___sqd__block_number" AS block FROM items__snapshots ORDER BY block`,
      )
      expect(snapshots.rows).toEqual([
        { item_id: 1, a: 10, block: '1' },
        { item_id: 1, a: 10, block: '2' },
        { item_id: 1, a: 10, block: '5' },
      ])
    })

    withPortal('keeps the undo log when the key columns change order', async ({ portal: serve }) => {
      const pairs = pgTable(
        'pairs',
        {
          x: integer('x').notNull(),
          y: integer('y').notNull(),
          v: integer('v'),
        },
        (t) => [primaryKey({ columns: [t.x, t.y] })],
      )

      await execute(`
        CREATE TABLE pairs (x integer, y integer, v integer, PRIMARY KEY (x, y));
        CREATE TABLE pairs__snapshots (
          x integer,
          y integer,
          v integer,
          "___sqd__operation" TEXT NOT NULL,
          "___sqd__block_number" BIGINT NOT NULL,
          PRIMARY KEY ("___sqd__block_number", y, x)
        );
        INSERT INTO pairs__snapshots VALUES (1, 2, 3, 'UPDATE', 5);
      `)

      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

      // The write at block 2 runs the trigger, whose ON CONFLICT names the key in the new order.
      await evmPortalStream({
        id: 'test',
        portal: chain.url,
        outputs: blockDecoder({ from: 0, to: 2 }),
      }).pipeTo(
        drizzleTarget({
          db,
          tables: [pairs],
          onData: async ({ tx, data }) => {
            for (const b of data) {
              if (b.number === 2) {
                await tx.insert(pairs).values({ x: 7, y: 8, v: 9 })
              }
            }
          },
        }),
      )

      const snapshots = await execute(
        `SELECT x, y, "___sqd__block_number" AS block FROM pairs__snapshots ORDER BY block`,
      )
      expect(snapshots.rows).toEqual([
        { x: 7, y: 8, block: '2' },
        { x: 1, y: 2, block: '5' },
      ])
    })

    const itemsIn = (schema: PgSchema) =>
      schema.table('items', {
        itemId: integer('item_id').primaryKey(),
        a: integer('a').notNull(),
      })

    /** The schemas that hold a snapshot table, a trigger function, or a trigger of an "items" table. */
    async function snapshotObjects() {
      const { rows } = await execute<{ schema: string; kind: string }>(`
        SELECT relnamespace::regnamespace::text AS schema, 'table' AS kind FROM pg_class WHERE relname = 'items__snapshots'
        UNION ALL
        SELECT c.relnamespace::regnamespace::text, 'trigger on ' || p.pronamespace::regnamespace::text || ' function'
        FROM pg_trigger t
        JOIN pg_class c ON c.oid = t.tgrelid
        JOIN pg_proc p ON p.oid = t.tgfoid
        WHERE t.tgname = 'items_snapshot_trigger'
        ORDER BY 1, 2
      `)

      return rows.map((row) => `${row.schema}: ${row.kind}`)
    }

    test('follows a new column of a pgSchema table and keeps each name in that schema', async ({
      portal: serve,
      itemsSchema,
    }) => {
      // "public" also has an "items" table, so a name without a schema finds the wrong table.
      const app = await itemsSchema('app')
      const appItemsAfter = app.table('items', {
        itemId: integer('item_id').primaryKey(),
        a: integer('a').notNull(),
        b: integer('b'),
      })

      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

      await writeBeforeFork(chain.url, itemsIn(app))
      await execute(`ALTER TABLE app.items ADD COLUMN b integer`)

      expect(await itemAfterRollback(chain, appItemsAfter)).toEqual({ itemId: 1, a: 10, b: null })
      expect(await snapshotObjects()).toEqual(['app: table', 'app: trigger on app function'])
    })

    test('rolls back two tables with one name in two schemas', async ({ portal: serve, itemsSchema }) => {
      const appItems = itemsIn(await itemsSchema('app'))
      const tables = [itemsBefore, appItems]

      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })
      const run = (to: number, onRollback?: (rows: unknown[]) => void) =>
        evmPortalStream({ id: 'test', portal: chain.url, outputs: blockDecoder({ from: 0, to }) }).pipeTo(
          drizzleTarget({
            db,
            tables,
            onData: async ({ tx, data }) => {
              for (const b of data) {
                if (b.number === 1) {
                  await tx.insert(itemsBefore).values({ itemId: 1, a: 10 })
                  await tx.insert(appItems).values({ itemId: 1, a: 100 })
                } else if (b.number === 2 && !onRollback) {
                  await tx.update(itemsBefore).set({ a: 20 })
                  await tx.update(appItems).set({ a: 200 })
                }
              }
            },
            onAfterRollback: async ({ tx }) => {
              onRollback?.([...(await tx.select().from(itemsBefore)), ...(await tx.select().from(appItems))])
            },
          }),
        )

      await run(2)

      chain.fork(1)
      chain.setHead({ latest: 3 })

      let rolledBack: unknown[] = []
      await run(3, (rows) => {
        rolledBack = rows
      })

      expect(rolledBack).toEqual([
        { itemId: 1, a: 10 },
        { itemId: 1, a: 100 },
      ])
      expect(await snapshotObjects()).toEqual([
        'app: table',
        'app: trigger on app function',
        'public: table',
        'public: trigger on public function',
      ])
    })

    // A `pgTable` under this search path gives the same SQL as an older version gave for a `pgSchema` table.
    test.for([
      { searchPath: 'public,app', made: ['app: trigger on public function', 'public: table'] },
      { searchPath: 'app,public', made: ['app: table', 'app: trigger on app function'] },
    ])(
      'keeps the undo data that an older version wrote under the search path $searchPath',
      async ({ searchPath, made }, { portal: serve, itemsSchema, withSearchPath }) => {
        const app = await itemsSchema('app')
        await execute(`DROP TABLE public.items`)

        const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

        await writeBeforeFork(chain.url, itemsBefore, { database: withSearchPath(searchPath) })
        expect(await snapshotObjects()).toEqual(made)

        expect(await itemAfterRollback(chain, itemsIn(app))).toEqual({ itemId: 1, a: 10 })
        expect(await snapshotObjects()).toEqual(['app: table', 'app: trigger on app function'])
      },
    )

    test('refuses to move a snapshot table that the trigger of a second table also writes', async ({
      portal: serve,
      itemsSchema,
      withSearchPath,
    }) => {
      const app = await itemsSchema('app')
      await itemsSchema('other')
      await execute(`DROP TABLE public.items`)

      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

      await writeBeforeFork(chain.url, itemsBefore, { database: withSearchPath('public,app') })
      await startTarget(chain.url, [itemsBefore], { database: withSearchPath('public,other') })
      const before = await snapshotObjects()

      await expect(startTarget(chain.url, [itemsIn(app)])).rejects.toMatchObject({ code: 'E2112' })
      expect(await snapshotObjects()).toEqual(before)

      // The way out that the message gives.
      await execute(`DROP TRIGGER items_snapshot_trigger ON app.items`)
      await startTarget(chain.url, [itemsIn(app)])

      expect(await snapshotObjects()).toEqual([
        'app: table',
        'app: trigger on app function',
        'other: trigger on public function',
        'public: table',
      ])
    })

    test('refuses the upgrade of each table when two tables write one snapshot table through two functions', async ({
      portal: serve,
      itemsSchema,
      withSearchPath,
    }) => {
      const app = await itemsSchema('app')
      const shared = await itemsSchema('shared')
      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

      await startTarget(chain.url, [itemsBefore], { database: withSearchPath('shared,public') })
      await startTarget(chain.url, [itemsBefore], { database: withSearchPath('app,shared,public') })

      const before = await snapshotObjects()
      expect(before).toEqual(['app: trigger on app function', 'shared: table', 'shared: trigger on shared function'])

      for (const schema of [app, shared]) {
        const start = startTarget(chain.url, [itemsIn(schema)], { database: withSearchPath('app,shared,public') })

        await expect(start).rejects.toMatchObject({ code: 'E2112' })
        expect(await snapshotObjects()).toEqual(before)
      }
    })

    test.for([
      { shows: 'no snapshot table', trackPublic: false },
      { shows: 'the snapshot table of a third table', trackPublic: true },
    ])(
      'refuses to move a snapshot table that a second table can write, when the search path shows $shows',
      async ({ trackPublic }, { portal: serve, itemsSchema, withSearchPath }) => {
        const app = await itemsSchema('app')
        await itemsSchema('shared')
        await execute(`DROP TABLE shared.items`)
        const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

        await startTarget(chain.url, [itemsBefore], { database: withSearchPath('shared,app,public') })
        await itemsSchema('other')
        await startTarget(chain.url, [itemsBefore], { database: withSearchPath('other,shared,public') })

        if (trackPublic) {
          await startTarget(chain.url, [itemsBefore])
        }

        const before = await snapshotObjects()
        expect(before).toEqual([
          'app: trigger on shared function',
          'other: trigger on other function',
          ...(trackPublic ? ['public: table', 'public: trigger on public function'] : []),
          'shared: table',
        ])

        await expect(startTarget(chain.url, [itemsIn(app)])).rejects.toMatchObject({ code: 'E2112' })
        expect(await snapshotObjects()).toEqual(before)
      },
    )

    test.for([
      { shows: 'no snapshot table', trackPublic: false },
      { shows: 'the snapshot table of a different table', trackPublic: true },
    ])(
      'refuses to start without its old undo data, when the search path shows $shows',
      async ({ trackPublic }, { portal: serve, itemsSchema, withSearchPath }) => {
        const app = await itemsSchema('app')
        await itemsSchema('shared')
        const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

        await startTarget(chain.url, [itemsBefore], { database: withSearchPath('shared,public') })
        await startTarget(chain.url, [itemsBefore], { database: withSearchPath('app,shared,public') })

        if (trackPublic) {
          await startTarget(chain.url, [itemsBefore])
          await execute(`DROP TABLE public.items`)
        }

        const before = await snapshotObjects()
        expect(before).toEqual([
          'app: trigger on app function',
          ...(trackPublic ? ['public: table'] : []),
          'shared: table',
          'shared: trigger on shared function',
        ])

        await expect(startTarget(chain.url, [itemsIn(app)])).rejects.toMatchObject({ code: 'E2112' })
        expect(await snapshotObjects()).toEqual(before)

        // The way out that the message gives.
        await execute(`DROP TRIGGER items_snapshot_trigger ON app.items`)
        await startTarget(chain.url, [itemsIn(app)])
        expect(await snapshotObjects()).toEqual(
          expect.arrayContaining(['app: table', 'app: trigger on app function', 'shared: table']),
        )
      },
    )

    test('refuses to move a snapshot table when the one of a third table hides the second writer', async ({
      portal: serve,
      itemsSchema,
      withSearchPath,
    }) => {
      const app = await itemsSchema('app')
      await itemsSchema('shared')
      await execute(`DROP TABLE shared.items`)
      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

      await startTarget(chain.url, [itemsBefore], { database: withSearchPath('shared,app,public') })
      await itemsSchema('other')
      const late = await itemsSchema('late')
      await execute(`DROP TABLE late.items`)
      await startTarget(chain.url, [itemsBefore], { database: withSearchPath('late,shared,other,public') })
      await execute(`CREATE TABLE late.items (LIKE app.items INCLUDING ALL)`)
      await startTarget(chain.url, [itemsBefore], { database: withSearchPath('late,public') })

      const before = await snapshotObjects()
      expect(before).toEqual([
        'app: trigger on shared function',
        'late: table',
        'late: trigger on late function',
        'other: trigger on late function',
        'shared: table',
      ])

      for (const schema of [app, late]) {
        await expect(startTarget(chain.url, [itemsIn(schema)])).rejects.toMatchObject({ code: 'E2112' })
        expect(await snapshotObjects()).toEqual(before)
      }
    })

    test.for([
      { second: 'an old table', isNew: false },
      { second: 'a new table', isNew: true },
    ])(
      'refuses to take the snapshot table and the trigger function of an old table for $second with the same name',
      async ({ isNew }, { portal: serve, itemsSchema, withSearchPath }) => {
        const app = await itemsSchema('app')
        const shared = await itemsSchema('shared')
        await execute(`DROP TABLE shared.items`)
        const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

        await writeBeforeFork(chain.url, itemsBefore, { database: withSearchPath('shared,app,public') })
        await execute(`CREATE TABLE shared.items (LIKE app.items INCLUDING ALL)`)

        if (!isNew) {
          await startTarget(chain.url, [itemsBefore], { database: withSearchPath('shared,public') })
        }

        const before = await snapshotObjects()
        expect(before).toEqual([
          'app: trigger on shared function',
          'shared: table',
          ...(isNew ? [] : ['shared: trigger on shared function']),
        ])

        await expect(startTarget(chain.url, [itemsIn(shared)])).rejects.toMatchObject({
          code: 'E2112',
          message: expect.stringContaining('drop the trigger items_snapshot_trigger from the table app.items'),
        })
        expect(await snapshotObjects()).toEqual(before)

        // The way out that the message gives.
        await execute(`DROP TRIGGER items_snapshot_trigger ON app.items`)
        await startTarget(chain.url, [itemsIn(app)])
        await startTarget(chain.url, [itemsIn(shared)])
        expect(await snapshotObjects()).toEqual([
          'app: table',
          'app: trigger on app function',
          'shared: table',
          'shared: trigger on shared function',
        ])
      },
    )

    test('upgrades two tables with one name that each have a snapshot table', async ({
      portal: serve,
      itemsSchema,
      withSearchPath,
    }) => {
      const app = await itemsSchema('app')
      const other = await itemsSchema('other')
      await execute(`DROP TABLE public.items`)
      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

      await startTarget(chain.url, [itemsBefore], { to: 0, database: withSearchPath('other,public') })
      await writeBeforeFork(chain.url, itemsBefore, { database: withSearchPath('app,public') })
      const before = await snapshotObjects()
      expect(before).toEqual([
        'app: table',
        'app: trigger on app function',
        'other: table',
        'other: trigger on other function',
      ])

      expect(await itemAfterRollback(chain, itemsIn(app))).toEqual({ itemId: 1, a: 10 })
      await startTarget(chain.url, [itemsIn(other)], { to: 3 })
      expect(await snapshotObjects()).toEqual(before)
    })

    test('refuses to leave newer undo data in another schema when its own schema has a snapshot table', async ({
      portal: serve,
      itemsSchema,
      withSearchPath,
    }) => {
      const app = await itemsSchema('app')
      await itemsSchema('other')
      await execute(`DROP TABLE public.items`)
      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

      await startTarget(chain.url, [itemsBefore], { database: withSearchPath('app,public') })
      await startTarget(chain.url, [itemsBefore], { database: withSearchPath('public,other') })
      await startTarget(chain.url, [itemsBefore], { database: withSearchPath('public,app') })

      const before = await snapshotObjects()
      expect(before).toEqual([
        'app: table',
        'app: trigger on public function',
        'other: trigger on public function',
        'public: table',
      ])

      await expect(startTarget(chain.url, [itemsIn(app)])).rejects.toMatchObject({ code: 'E2112' })
      expect(await snapshotObjects()).toEqual(before)

      // The way out that the message gives.
      await execute(`DROP TRIGGER items_snapshot_trigger ON app.items`)
      await startTarget(chain.url, [itemsIn(app)])
      expect(await snapshotObjects()).toEqual([
        'app: table',
        'app: trigger on app function',
        'other: trigger on public function',
        'public: table',
      ])
    })

    test('keeps the undo data in its own schema when the old trigger function is in another schema', async ({
      portal: serve,
      itemsSchema,
      withSearchPath,
    }) => {
      const app = await itemsSchema('app')
      await execute(`DROP TABLE public.items`)
      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

      await startTarget(chain.url, [itemsBefore], { to: 0, database: withSearchPath('app,public') })
      await writeBeforeFork(chain.url, itemsBefore, { database: withSearchPath('public,app') })
      expect(await snapshotObjects()).toEqual(['app: table', 'app: trigger on public function'])

      expect(await itemAfterRollback(chain, itemsIn(app))).toEqual({ itemId: 1, a: 10 })
      expect(await snapshotObjects()).toEqual(['app: table', 'app: trigger on app function'])
    })

    // Postgres gives each partition a copy of the trigger of its table.
    test('upgrades and starts again with a partitioned table', async ({
      portal: serve,
      itemsSchema,
      withSearchPath,
    }) => {
      const app = await itemsSchema('app')
      await execute(`DROP TABLE public.items`)
      await execute(`
        DROP TABLE app.items;
        CREATE TABLE app.items (item_id integer PRIMARY KEY, a integer) PARTITION BY RANGE (item_id);
        CREATE TABLE app.items_low PARTITION OF app.items FOR VALUES FROM (0) TO (100);
        CREATE TABLE app.items_rest PARTITION OF app.items DEFAULT;
      `)
      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

      await writeBeforeFork(chain.url, itemsBefore, { database: withSearchPath('public,app') })

      expect(await itemAfterRollback(chain, itemsIn(app))).toEqual({ itemId: 1, a: 10 })
      await startTarget(chain.url, [itemsIn(app)], { to: 3 })
      expect((await execute(`SELECT to_regclass('app.items__snapshots') IS NOT NULL AS made`)).rows).toEqual([
        { made: true },
      ])
    })

    test('makes a dropped snapshot table of a pgSchema table again', async ({ portal: serve, itemsSchema }) => {
      const app = await itemsSchema('app')
      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

      await startTarget(chain.url, [itemsIn(app)])
      await execute(`DROP TABLE app.items__snapshots`)
      await startTarget(chain.url, [itemsIn(app)])

      expect(await snapshotObjects()).toEqual(['app: table', 'app: trigger on app function'])
    })

    test('removes the old undo data of a pgSchema table', async ({ portal: serve, itemsSchema }) => {
      const app = await itemsSchema('app')
      const chain = await serve({ latest: 2, finalized: 1, blocksPerResponse: 1 })

      await writeBeforeFork(chain.url, itemsIn(app))

      const undoBlocks = `SELECT "___sqd__block_number"::int AS block FROM app.items__snapshots ORDER BY 1`
      expect((await execute(undoBlocks)).rows).toEqual([{ block: 1 }, { block: 2 }])

      chain.setHead({ latest: 4, finalized: 3 })
      await evmPortalStream({
        id: 'test',
        portal: chain.url,
        outputs: blockDecoder({ from: 0, to: 4 }),
      }).pipeTo(
        drizzleTarget({
          db,
          tables: [itemsIn(app)],
          onData: async () => {},
          settings: { state: { unfinalizedBlocksRetention: 1 } },
        }),
      )

      expect((await execute(undoBlocks)).rows).toEqual([])
    })
  })

  describe('pipes that share a tracked table', () => {
    const shared = pgTable('shared', {
      id: integer('id').primaryKey(),
      value: integer('value').notNull(),
    })

    const sharedWithNote = pgTable('shared', {
      id: integer('id').primaryKey(),
      value: integer('value').notNull(),
      note: integer('note'),
    })

    // A key column can have the name of a variable of the trigger.
    const keyedBy = (column: string) =>
      pgTable('shared', { id: integer(column).primaryKey(), value: integer('value').notNull() })

    type SharedRow = typeof shared.$inferSelect
    type Writes = Record<number, SharedRow>

    beforeEach(async () => {
      await execute(`
        DROP SCHEMA IF EXISTS "public" CASCADE;
        CREATE SCHEMA IF NOT EXISTS "public";
        CREATE TABLE shared (
          id integer PRIMARY KEY,
          value integer NOT NULL
        );
      `)
    })

    /** Runs a pipe up to block `to`. It upserts the row that `writes` gives for each block. */
    async function runPipe(
      portal: MockPortal,
      id: string,
      {
        to,
        writes = {},
        table = shared,
        state,
        onStart,
      }: {
        to: number
        writes?: Writes
        table?: typeof shared | typeof sharedWithNote | ReturnType<typeof keyedBy>
        state?: StateOptions
        onStart?: () => Promise<unknown>
      },
    ) {
      await evmPortalStream({ id, portal: portal.url, outputs: blockDecoder({ from: 0, to }) }).pipeTo(
        drizzleTarget({
          db,
          tables: [table],
          settings: { state },
          onStart,
          onData: async ({ tx, data }) => {
            for (const { number } of data) {
              const row = writes[number]
              if (!row) {
                continue
              }

              await tx
                .insert(table)
                .values(row)
                .onConflictDoUpdate({ target: table.id, set: { value: row.value } })
            }
          },
        }),
      )
    }

    /** Replaces block 2 of the chain and runs the pipe to block 3, with no new writes. */
    async function forkBlockTwo(
      chain: MockChainPortal,
      id: string,
      options: Omit<Parameters<typeof runPipe>[2], 'to'> = {},
    ) {
      chain.fork(1)
      chain.setHead({ latest: 3 })

      await runPipe(chain, id, { to: 3, ...options })
    }

    async function readShared(): Promise<SharedRow[]> {
      const { rows } = await execute<SharedRow>(`SELECT id, value FROM shared ORDER BY id`)

      return rows
    }

    /** The layout of the snapshot table in the SDK versions that did not record the pipe. */
    async function removePipeColumn() {
      await execute(`
        ALTER TABLE shared__snapshots DROP COLUMN "___sqd__pipe_id";
        ALTER TABLE shared__snapshots ADD PRIMARY KEY ("___sqd__block_number", id);
      `)
    }

    const unfinalizedBlockTwo = { latest: 2, finalized: 1, blocksPerResponse: 1 }

    // The quote also checks that the pipe id is escaped.
    withPortal.for(['pipe-b', "pipe's-b"])(
      'a fork undoes only the writes of its own pipe (%s)',
      async (other, { portal: serve }) => {
        const chainA = await serve(unfinalizedBlockTwo)
        const chainB = await serve(unfinalizedBlockTwo)

        await runPipe(chainA, 'pipe-a', { to: 2, writes: { 2: { id: 1, value: 10 } } })
        await runPipe(chainB, other, { to: 2, writes: { 1: { id: 2, value: 20 }, 2: { id: 2, value: 21 } } })

        await forkBlockTwo(chainA, 'pipe-a')
        expect(await readShared()).toEqual([{ id: 2, value: 21 }])

        await forkBlockTwo(chainB, other)
        expect(await readShared()).toEqual([{ id: 2, value: 20 }])
      },
    )

    withPortal('the retention of one pipe keeps the undo records of another', async ({ portal: serve }) => {
      const chainA = await serve({ latest: 10, finalized: 10 })
      const chainB = await serve(unfinalizedBlockTwo)

      await runPipe(chainB, 'pipe-b', { to: 2, writes: { 1: { id: 2, value: 20 }, 2: { id: 2, value: 21 } } })
      await runPipe(chainA, 'pipe-a', { to: 10, state: { unfinalizedBlocksRetention: 1 } })

      await forkBlockTwo(chainB, 'pipe-b')
      expect(await readShared()).toEqual([{ id: 2, value: 20 }])
    })

    // Block 2 is final for pipe A only, so its start finds no undo data of its own.
    withPortal('a start after a schema change keeps the undo records of another pipe', async ({ portal: serve }) => {
      const chainA = await serve({ latest: 10, finalized: 10 })
      const chainB = await serve(unfinalizedBlockTwo)

      await runPipe(chainA, 'pipe-a', { to: 10 })
      await runPipe(chainB, 'pipe-b', { to: 2, writes: { 1: { id: 2, value: 20 }, 2: { id: 2, value: 21 } } })

      await execute(`ALTER TABLE shared ADD COLUMN note integer DEFAULT 7`)
      await runPipe(chainA, 'pipe-a', { to: 10, table: sharedWithNote })

      await forkBlockTwo(chainB, 'pipe-b', { table: sharedWithNote })
      const { rows } = await execute(`SELECT * FROM shared`)
      expect(rows).toEqual([{ id: 2, value: 20, note: 7 }])
    })

    withPortal('a before-image that blocks one pipe does not block another', async ({ portal: serve }) => {
      const chainA = await serve(unfinalizedBlockTwo)
      const chainB = await serve(unfinalizedBlockTwo)

      await execute(`ALTER TABLE shared ALTER COLUMN value DROP NOT NULL; INSERT INTO shared VALUES (2, NULL)`)
      await runPipe(chainA, 'pipe-a', { to: 2 })
      await runPipe(chainB, 'pipe-b', { to: 2, writes: { 2: { id: 2, value: 21 } } })
      await execute(`ALTER TABLE shared ALTER COLUMN value SET NOT NULL`)

      await expect(runPipe(chainB, 'pipe-b', { to: 2 })).rejects.toMatchObject({ code: 'E2110' })
      await expect(runPipe(chainA, 'pipe-a', { to: 2 })).resolves.toBeUndefined()
    })

    withPortal('undoes the blocks from before the SDK recorded the pipe', async ({ portal: serve }) => {
      const chain = await serve(unfinalizedBlockTwo)

      await runPipe(chain, 'pipe-a', { to: 2, writes: { 1: { id: 1, value: 10 }, 2: { id: 1, value: 11 } } })
      await removePipeColumn()

      await forkBlockTwo(chain, 'pipe-a')
      expect(await readShared()).toEqual([{ id: 1, value: 10 }])
    })

    withPortal('undoes the blocks from before a migration of the legacy cursor', async ({ portal: serve }) => {
      const chain = await serve(unfinalizedBlockTwo)

      await runPipe(chain, 'pipe-a', {
        to: 2,
        writes: { 1: { id: 1, value: 10 }, 2: { id: 1, value: 11 } },
        state: { id: 'stream' },
      })

      await forkBlockTwo(chain, 'pipe-a')
      expect(await readShared()).toEqual([{ id: 1, value: 10 }])
    })

    withPortal('keeps the undo records with the migrated cursor after a failed start', async ({ portal: serve }) => {
      const chain = await serve(unfinalizedBlockTwo)

      await runPipe(chain, 'pipe-a', {
        to: 2,
        writes: { 1: { id: 1, value: 10 }, 2: { id: 1, value: 11 } },
        state: { id: 'stream' },
      })

      const failedStart = async () => {
        throw new Error('the start failed')
      }
      await expect(runPipe(chain, 'pipe-a', { to: 2, onStart: failedStart })).rejects.toThrow('the start failed')

      await forkBlockTwo(chain, 'pipe-a')
      expect(await readShared()).toEqual([{ id: 1, value: 10 }])
    })

    withPortal('checks the before-images that a migration of the legacy cursor moves', async ({ portal: serve }) => {
      const chain = await serve(unfinalizedBlockTwo)

      await execute(`ALTER TABLE shared ALTER COLUMN value DROP NOT NULL; INSERT INTO shared VALUES (1, NULL)`)
      await runPipe(chain, 'pipe-a', { to: 2, writes: { 2: { id: 1, value: 11 } }, state: { id: 'stream' } })
      await execute(`ALTER TABLE shared ALTER COLUMN value SET NOT NULL`)

      await expect(runPipe(chain, 'pipe-a', { to: 2 })).rejects.toMatchObject({ code: 'E2110' })
    })

    withPortal('does not change a table that has only the name of the snapshot table', async ({ portal: serve }) => {
      const chain = await serve(unfinalizedBlockTwo)

      await runPipe(chain, 'pipe-a', { to: 2, writes: { 2: { id: 1, value: 11 } }, state: { id: 'stream' } })
      await execute(`
        DROP TABLE shared__snapshots;
        CREATE TABLE shared__snapshots ("___sqd__pipe_id" text);
        INSERT INTO shared__snapshots VALUES ('stream');
      `)

      await expect(runPipe(chain, 'pipe-a', { to: 2 })).rejects.toMatchObject({ code: 'E2112' })
      const { rows } = await execute(`SELECT "___sqd__pipe_id" AS pipe FROM shared__snapshots`)
      expect(rows).toEqual([{ pipe: 'stream' }])
    })

    withPortal('keeps a table with the snapshot table name and no operation column', async ({ portal: serve }) => {
      const chain = await serve(unfinalizedBlockTwo)

      await execute(`CREATE TABLE shared__snapshots ("___sqd__pipe_id" text, "___sqd__block_number" bigint)`)

      await expect(runPipe(chain, 'pipe-a', { to: 2 })).rejects.toMatchObject({ code: 'E2112' })
      const { rows } = await execute(`SELECT to_regclass('shared__snapshots') IS NOT NULL AS kept`)
      expect(rows).toEqual([{ kept: true }])
    })

    withPortal.for(['pipe_id', 'block_num', 'snapshot_enabled', 'tg_op', 'new'])(
      'undoes the writes to a table whose key column is named %s',
      async (column, { portal: serve }) => {
        const chain = await serve(unfinalizedBlockTwo)
        const table = keyedBy(column)

        await execute(
          `DROP TABLE shared; CREATE TABLE shared ("${column}" integer PRIMARY KEY, value integer NOT NULL)`,
        )
        await runPipe(chain, 'pipe-a', { to: 2, table, writes: { 1: { id: 1, value: 10 }, 2: { id: 1, value: 11 } } })

        await forkBlockTwo(chain, 'pipe-a', { table })
        const { rows } = await execute(`SELECT "${column}" AS id, value FROM shared`)
        expect(rows).toEqual([{ id: 1, value: 10 }])
      },
    )
  })

  describe('class-T batch transaction retry', () => {
    const rows = pgTable('retried', { id: integer().primaryKey() })

    const test = withPortal.extend<{ transactions: MockInstance; pipeLockHeldElsewhere: void }>({
      transactions: async ({}, use) => {
        const spy = vi.spyOn(db, 'transaction')
        await use(spy)
        spy.mockRestore()
      },
      pipeLockHeldElsewhere: async ({}, use) => {
        const client = await pool.connect()
        await client.query(`SELECT pg_advisory_lock(hashtext('test')::bigint)`)
        await use()
        await client.query('SELECT pg_advisory_unlock_all()')
        client.release()
      },
    })

    beforeEach(async () => {
      await execute(`
        DROP SCHEMA IF EXISTS "public" CASCADE;
        CREATE SCHEMA IF NOT EXISTS "public";
        CREATE TABLE retried (id integer PRIMARY KEY);
      `)
    })

    test('halts on an integrity fault without a retry', async ({ portal: serve }) => {
      const portal = await serve({ latest: 1 })
      let calls = 0

      const run = evmPortalStream({
        id: 'test',
        portal: portal.url,
        outputs: blockDecoder({ from: 0, to: 1 }),
      }).pipeTo(
        drizzleTarget({
          db,
          tables: [rows],
          onData: async ({ tx }) => {
            calls++
            await tx.insert(rows).values([{ id: 1 }, { id: 1 }])
          },
        }),
      )

      await expect(run).rejects.toMatchObject({ cause: { code: '23505' } })
      expect(calls).toBe(1)
    })

    test('retries a serialization failure, commits, and warns', async ({ portal: serve }) => {
      const portal = await serve({ latest: 1 })
      const logger = defaultLogger({ level: 'silent' })
      const warn = vi.spyOn(logger, 'warn')
      let calls = 0

      await evmPortalStream({
        id: 'test',
        portal: portal.url,
        logger,
        outputs: blockDecoder({ from: 0, to: 1 }),
      }).pipeTo(
        drizzleTarget({
          db,
          tables: [rows],
          onData: async ({ tx }) => {
            calls++
            if (calls === 1) {
              throw Object.assign(new Error('could not serialize access'), { code: '40001' })
            }

            await tx.insert(rows).values({ id: 1 })
          },
        }),
      )

      expect(calls).toBe(2)
      expect(await db.select().from(rows)).toEqual([{ id: 1 }])
      expect(warn).toHaveBeenCalledWith(
        expect.objectContaining({ message: 'postgres batch insert transaction succeeded after 1 retry' }),
      )
    })

    test('retries a pool acquisition timeout without an error code', async ({ portal: serve, transactions }) => {
      const portal = await serve({ latest: 1 })
      transactions.mockRejectedValueOnce(new Error('timeout exceeded when trying to connect'))

      await evmPortalStream({
        id: 'test',
        portal: portal.url,
        outputs: blockDecoder({ from: 0, to: 1 }),
      }).pipeTo(drizzleTarget({ db, tables: [], onData: async () => {} }))

      expect(transactions).toHaveBeenCalledTimes(2)
    })

    test('retries a temporary DNS failure while acquiring a connection', async ({ portal: serve, transactions }) => {
      const portal = await serve({ latest: 1 })
      transactions.mockRejectedValueOnce(
        Object.assign(new Error('getaddrinfo EAI_AGAIN postgres'), { code: 'EAI_AGAIN' }),
      )

      await evmPortalStream({
        id: 'test',
        portal: portal.url,
        outputs: blockDecoder({ from: 0, to: 1 }),
      }).pipeTo(drizzleTarget({ db, tables: [], onData: async () => {} }))

      expect(transactions).toHaveBeenCalledTimes(2)
    })

    test('refuses at once when another session holds the pipe lock', async ({
      portal: serve,
      transactions,
      pipeLockHeldElsewhere,
    }) => {
      const portal = await serve({ latest: 1 })

      const run = evmPortalStream({
        id: 'test',
        portal: portal.url,
        outputs: blockDecoder({ from: 0, to: 1 }),
      }).pipeTo(drizzleTarget({ db, tables: [], onData: async () => {} }))

      await expect(run).rejects.toMatchObject({ code: 'E2103' })
      expect(transactions).toHaveBeenCalledOnce()
    })

    test('uses serializable isolation by default', async ({ portal: serve, transactions }) => {
      const portal = await serve({ latest: 1 })

      await evmPortalStream({
        id: 'test',
        portal: portal.url,
        outputs: blockDecoder({ from: 0, to: 1 }),
      }).pipeTo(drizzleTarget({ db, tables: [], onData: async () => {} }))

      expect(transactions).toHaveBeenCalledWith(expect.any(Function), { isolationLevel: 'serializable' })
    })

    test('passes an explicitly configured isolation level to drizzle', async ({ portal: serve, transactions }) => {
      const portal = await serve({ latest: 1 })

      await evmPortalStream({
        id: 'test',
        portal: portal.url,
        outputs: blockDecoder({ from: 0, to: 1 }),
      }).pipeTo(
        drizzleTarget({
          db,
          tables: [],
          settings: { transaction: { isolationLevel: 'read committed' } },
          onData: async () => {},
        }),
      )

      expect(transactions).toHaveBeenCalledWith(expect.any(Function), { isolationLevel: 'read committed' })
    })
  })
})
