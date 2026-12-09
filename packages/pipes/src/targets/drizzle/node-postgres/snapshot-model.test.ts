import { sql } from 'drizzle-orm'
import { NodePgDatabase, drizzle } from 'drizzle-orm/node-postgres'
import { integer, pgTable } from 'drizzle-orm/pg-core'
import { Pool } from 'pg'
import { describe, expect } from 'vitest'

import { evmPortalStream } from '~/evm/index.js'
import { MockChainPortal, blockDecoder } from '~/testing/index.js'
import { withPortal } from '~/testing/portal-fixture.js'
import { seededRandom } from '~/testing/seeded-random.js'

import { drizzleTarget } from './index.js'

/*
 * A model test of the snapshot table: random schema changes, writes, forks and starts with an older
 * Drizzle schema, against a plain reference. The reference keeps the state of the tracked table
 * after each block. A schema change applies to each kept state as follows: a new column gets the
 * value that the migration gave the row, or NULL when the row no longer exists. A start must either
 * succeed, or refuse with the code that the contract gives for that state. After a refusal the test
 * takes the documented way out: it deletes the undo data, and the chain makes those blocks final.
 * After each fork the table must equal the kept state at the fork block.
 *
 * SNAPSHOT_MODEL_SEEDS sets the number of seeds, SNAPSHOT_MODEL_SEED the first seed.
 */

const dsn = process.env['TEST_POSTGRES_DSN'] || 'postgresql://postgres:postgres@localhost:5432/postgres'
const SCHEMA = 'snapshot_model'
const SEEDS = Number(process.env['SNAPSHOT_MODEL_SEEDS'] ?? 20)
const FIRST_SEED = Number(process.env['SNAPSHOT_MODEL_SEED'] ?? 1)
const STEPS = 30
const KEYS = 4
const MAX_COLUMNS = 4
const MAX_FORK_DEPTH = 8

type Value = number | null
type Row = Record<string, Value>
type Rows = Map<number, Row>
/** `id` is the identity of the column: a rename keeps it, and a column that is added again gets a new one. */
type Column = { name: string; notNull: boolean; id: number }

type Ddl =
  | { kind: 'add'; name: string; notNull: boolean; defaultValue: number | null }
  | { kind: 'drop'; name: string }
  | { kind: 'rename'; from: string; to: string }
  | { kind: 'setNotNull'; name: string }
  | { kind: 'dropNotNull'; name: string }

const test = withPortal.extend<{ db: NodePgDatabase; pool: Pool }>({
  pool: async ({}, use) => {
    const pool = new Pool({ connectionString: dsn, options: `-c search_path=${SCHEMA}` })

    await pool.query(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE; CREATE SCHEMA ${SCHEMA};`)
    await use(pool)
    await pool.query(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`)
    await pool.end()
  },
  db: async ({ pool }, use) => {
    await use(drizzle(pool))
  },
})

function random(seed: number) {
  const next = seededRandom(seed)

  return {
    next,
    int: (n: number) => Math.floor(next() * n),
    pick: <T>(items: T[]): T => items[Math.floor(next() * items.length)],
  }
}

type Random = ReturnType<typeof random>

const cloneRows = (rows: Rows): Rows => new Map([...rows].map(([key, row]) => [key, { ...row }]))
const sqlValue = (value: Value) => (value === null ? 'NULL' : String(value))

class Model {
  columns: Column[] = [{ name: 'c0', notNull: false, id: 0 }]
  table: Rows = new Map()
  /** The state of the table after each block of the canonical chain. */
  history = new Map<number, Rows>()
  /** The keys that each block changed. */
  changed = new Map<number, Set<number>>()
  /** The columns of the snapshot table, by name: the Drizzle schema of the last start that succeeded. */
  snapshot = new Map<string, number>()
  /** The finalized block that the target stored with its last batch. */
  finalized = 0
  head = -1
  nextId = 1
  nextName = 1
  /** Names that a drop or a rename freed. A new column can take one again. */
  freedNames: string[] = []

  clone(): Model {
    const copy = new Model()

    copy.columns = this.columns.map((column) => ({ ...column }))
    copy.table = cloneRows(this.table)
    copy.history = new Map([...this.history].map(([block, rows]) => [block, cloneRows(rows)]))
    copy.changed = new Map([...this.changed].map(([block, keys]) => [block, new Set(keys)]))
    copy.snapshot = new Map(this.snapshot)
    copy.finalized = this.finalized
    copy.head = this.head
    copy.nextId = this.nextId
    copy.nextName = this.nextName
    copy.freedNames = [...this.freedNames]

    return copy
  }

  /** Applies random writes of one block to the model, and returns them as SQL. */
  write(block: number, rng: Random): string[] {
    const statements: string[] = []
    const keys = new Set<number>()

    for (let i = rng.int(3); i > 0; i--) {
      const key = 1 + rng.int(KEYS)
      const row = this.table.get(key)

      keys.add(key)

      if (!row) {
        const values = this.randomRow(rng)
        const names = ['item_id', ...this.columns.map((column) => column.name)]
        const literals = [key, ...this.columns.map((column) => values[column.name])].map(sqlValue)

        this.table.set(key, values)
        statements.push(
          `INSERT INTO items (${names.map((name) => `"${name}"`).join(', ')}) VALUES (${literals.join(', ')})`,
        )
      } else if (rng.next() < 0.3) {
        this.table.delete(key)
        statements.push(`DELETE FROM items WHERE item_id = ${key}`)
      } else {
        const values = this.randomRow(rng)
        const assignments = this.columns.map((column) => `"${column.name}" = ${sqlValue(values[column.name])}`)

        this.table.set(key, values)
        statements.push(`UPDATE items SET ${[...assignments, 'item_id = item_id'].join(', ')} WHERE item_id = ${key}`)
      }
    }

    this.record(block, keys)

    return statements
  }

  /** A block with no writes: an older build of the pipe that writes nothing. */
  idle(block: number) {
    this.record(block, new Set())
  }

  record(block: number, keys: Set<number>) {
    this.history.set(block, cloneRows(this.table))
    this.changed.set(block, keys)
    this.head = block
  }

  randomRow(rng: Random): Row {
    const row: Row = {}

    for (const column of this.columns) {
      const isNull = !column.notNull && rng.next() < 0.3
      row[column.name] = isNull ? null : rng.int(10)
    }

    return row
  }

  rollbackTo(block: number) {
    this.table = cloneRows(this.history.get(block) ?? new Map())

    for (const kept of [...this.history.keys()]) {
      if (kept > block) {
        this.history.delete(kept)
        this.changed.delete(kept)
      }
    }

    this.head = block
  }

  /** A freed name or a new one: a name that comes back must not get the values of the old column. */
  takeName(rng: Random): string {
    if (this.freedNames.length > 0 && rng.next() < 0.5) {
      const name = rng.pick(this.freedNames)
      this.freedNames = this.freedNames.filter((freed) => freed !== name)

      return name
    }

    return `c${this.nextName++}`
  }

  apply(ddl: Ddl) {
    const everyRowSet = () => [this.table, ...this.history.values()]

    switch (ddl.kind) {
      case 'add': {
        this.columns.push({ name: ddl.name, notNull: ddl.notNull, id: this.nextId++ })

        for (const row of this.table.values()) {
          row[ddl.name] = ddl.defaultValue
        }

        // A kept state gets the value that the migration gave the row, or NULL for a row that is gone.
        for (const rows of this.history.values()) {
          for (const [key, row] of rows) {
            row[ddl.name] = this.table.get(key)?.[ddl.name] ?? null
          }
        }

        break
      }
      case 'drop': {
        this.columns = this.columns.filter((column) => column.name !== ddl.name)
        this.freedNames.push(ddl.name)

        for (const rows of everyRowSet()) {
          for (const row of rows.values()) {
            delete row[ddl.name]
          }
        }

        break
      }
      case 'rename': {
        const column = this.columns.find((candidate) => candidate.name === ddl.from)!
        column.name = ddl.to
        this.freedNames.push(ddl.from)
        this.freedNames = this.freedNames.filter((freed) => freed !== ddl.to)

        for (const rows of everyRowSet()) {
          for (const row of rows.values()) {
            row[ddl.to] = row[ddl.from]
            delete row[ddl.from]
          }
        }

        break
      }
      case 'setNotNull':
      case 'dropNotNull': {
        this.columns.find((column) => column.name === ddl.name)!.notNull = ddl.kind === 'setNotNull'

        break
      }
    }
  }

  /** The blocks above the stored finalized block that hold writes: the undo data. */
  undoBlocks(): number[] {
    return [...this.changed].filter(([block, keys]) => block > this.finalized && keys.size > 0).map(([block]) => block)
  }

  /** The refusal that the contract gives for a start with the Drizzle schema `plan`, or undefined. */
  expectedRefusal(plan: Column[]): string | undefined {
    const undo = this.undoBlocks()

    if (undo.length > 0) {
      const tracked = new Set(this.columns.map((column) => column.name))
      const planned = new Set(plan.map((column) => column.name))
      const snapshotNames = [...this.snapshot.keys()]

      const stale = snapshotNames.some((name) => !planned.has(name) && tracked.has(name))
      if (stale) {
        return 'E2113'
      }

      const removed = snapshotNames.some((name) => !planned.has(name) && !tracked.has(name))
      const added = plan.some((column) => !this.snapshot.has(column.name))
      const replaced = plan.some(
        (column) => this.snapshot.has(column.name) && this.snapshot.get(column.name) !== column.id,
      )

      if ((added && removed) || replaced) {
        return 'E2111'
      }
    }

    for (const block of undo) {
      const before = this.history.get(block - 1) ?? new Map<number, Row>()

      for (const key of this.changed.get(block)!) {
        const beforeImage = before.get(key)
        if (!beforeImage) {
          continue
        }

        const missingValue = plan.some((column) => column.notNull && beforeImage[column.name] === null)
        if (missingValue) {
          return 'E2110'
        }
      }
    }

    return undefined
  }

  sortedTable(rows: Rows = this.table) {
    return [...rows].sort(([a], [b]) => a - b).map(([key, row]) => ({ item_id: key, ...row }))
  }
}

function randomDdl(model: Model, rng: Random): Ddl | undefined {
  const names = model.columns.map((column) => column.name)
  const nullable = model.columns.filter((column) => !column.notNull)
  const options: (() => Ddl | undefined)[] = []

  if (model.columns.length < MAX_COLUMNS) {
    options.push(() => {
      const notNull = rng.next() < 0.3
      const withDefault = notNull || rng.next() < 0.5

      return {
        kind: 'add',
        name: model.takeName(rng),
        notNull,
        defaultValue: withDefault ? rng.int(10) : null,
      }
    })
  }

  if (names.length > 0) {
    options.push(() => ({ kind: 'drop', name: rng.pick(names) }))
    options.push(() => ({ kind: 'rename', from: rng.pick(names), to: model.takeName(rng) }))
  }

  if (nullable.length > 0) {
    options.push(() => {
      const name = rng.pick(nullable).name
      const hasNull = [...model.table.values()].some((row) => row[name] === null)

      return hasNull ? undefined : { kind: 'setNotNull', name }
    })
  }

  if (model.columns.some((column) => column.notNull)) {
    options.push(() => ({ kind: 'dropNotNull', name: rng.pick(model.columns.filter((column) => column.notNull)).name }))
  }

  return rng.pick(options)()
}

function ddlSql(ddl: Ddl): string {
  switch (ddl.kind) {
    case 'add': {
      const defaultClause = ddl.defaultValue === null ? '' : ` DEFAULT ${ddl.defaultValue}`
      const notNullClause = ddl.notNull ? ' NOT NULL' : ''

      return `ALTER TABLE items ADD COLUMN "${ddl.name}" integer${notNullClause}${defaultClause}`
    }
    case 'drop':
      return `ALTER TABLE items DROP COLUMN "${ddl.name}"`
    case 'rename':
      return `ALTER TABLE items RENAME COLUMN "${ddl.from}" TO "${ddl.to}"`
    case 'setNotNull':
      return `ALTER TABLE items ALTER COLUMN "${ddl.name}" SET NOT NULL`
    case 'dropNotNull':
      return `ALTER TABLE items ALTER COLUMN "${ddl.name}" DROP NOT NULL`
  }
}

function drizzleTable(columns: Column[]) {
  const shape: Record<string, any> = { item_id: integer('item_id').primaryKey() }

  for (const column of columns) {
    shape[column.name] = integer(column.name)
  }

  return pgTable('items', shape)
}

type Scenario = { seed: number; db: NodePgDatabase; pool: Pool; chain: MockChainPortal }

async function scenario({ seed, db, pool, chain }: Scenario) {
  const log: string[] = []

  try {
    await steps({ seed, db, pool, chain }, log)
  } catch (error) {
    throw new Error(`seed ${seed}\n${log.join('\n')}`, { cause: error })
  }
}

async function steps({ seed, db, pool, chain }: Scenario, log: string[]) {
  const rng = random(seed)
  let model = new Model()

  // A refused start reads no block, so the chain can be ahead of the model. A chain never moves back.
  let chainHead = 2
  let chainFinalized = 0

  const moveHead = (latest: number, finalized = chainFinalized) => {
    chainHead = latest
    chainFinalized = finalized
    chain.setHead({ latest, finalized })
  }

  const readTable = async () => (await pool.query('SELECT * FROM items ORDER BY item_id')).rows

  /** Runs the pipe to `to` with the Drizzle schema `plan`, and returns the fork blocks of its rollbacks. */
  const run = async (to: number, plan: Column[], idle: boolean) => {
    const rollbacks: number[] = []

    await evmPortalStream({
      id: 'model',
      portal: chain.url,
      outputs: blockDecoder({ from: 0, to }),
    }).pipeTo(
      drizzleTarget({
        db,
        tables: [drizzleTable(plan)],
        settings: { state: { schema: SCHEMA } },
        onData: async ({ tx, data }) => {
          for (const block of data) {
            if (idle) {
              model.idle(block.number)
              continue
            }

            for (const statement of model.write(block.number, rng)) {
              await tx.execute(sql.raw(statement))
            }
          }
        },
        onAfterRollback: async ({ tx, cursor }) => {
          const rows = (await tx.execute(sql.raw('SELECT * FROM items ORDER BY item_id'))).rows
          const expected = model.sortedTable(model.history.get(cursor.number) ?? new Map())

          expect(rows, `rollback to ${cursor.number}`).toEqual(expected)

          model.rollbackTo(cursor.number)
          rollbacks.push(cursor.number)
        },
      }),
    )

    expect(await readTable(), `after run to ${to}`).toEqual(model.sortedTable())

    return rollbacks
  }

  /**
   * Starts the pipe and runs it to `to`. The start must give the refusal that the contract gives, or
   * succeed. Returns the refusal, or the fork blocks of the rollbacks.
   */
  const start = async (to: number, plan = model.columns, idle = false) => {
    const refusal = model.expectedRefusal(plan)
    log.push(`start to ${to}, schema ${plan.map((column) => column.name).join(',')}, expect ${refusal ?? 'success'}`)

    if (refusal) {
      await expect(run(to, plan, idle)).rejects.toMatchObject({ code: refusal })

      return { refusal, rollbacks: [] }
    }

    const rollbacks = await run(to, plan, idle)
    model.snapshot = new Map(plan.map((column) => [column.name, column.id]))

    return { refusal: undefined, rollbacks }
  }

  /** Moves the head and the finalized block, then starts the pipe over the new blocks. */
  const advance = async (plan = model.columns, idle = false) => {
    const to = Math.max(chainHead, model.head + 1) + rng.int(2)
    const finalized = Math.max(chainFinalized, Math.min(model.head, model.finalized + rng.int(3)))

    moveHead(to, finalized)
    log.push(`head ${to}, finalized ${finalized}`)

    const result = await start(to, plan, idle)
    if (!result.refusal) {
      model.finalized = finalized
    }

    return result
  }

  /** The way out of a refusal that each message gives: delete the undo data. A fork then cannot reach those blocks. */
  const deleteUndoData = async () => {
    const to = Math.max(chainHead, model.head + 1)
    const finalized = model.head

    log.push('delete the undo data, and make the head final')
    await pool.query('DELETE FROM items__snapshots')
    model.changed = new Map()
    moveHead(to, finalized)

    const result = await start(to)
    expect(result.refusal).toBeUndefined()
    model.finalized = finalized
  }

  await pool.query('CREATE TABLE items (item_id integer PRIMARY KEY, c0 integer)')
  await start(2)

  for (let step = 0; step < STEPS; step++) {
    const choice = rng.next()
    const canFork = model.head > Math.max(model.finalized, chainFinalized)

    if (choice < 0.3) {
      // One restart can follow one schema change or two.
      const changed = model.clone()
      const statements: string[] = []

      for (let count = rng.next() < 0.4 ? 2 : 1; count > 0; count--) {
        const ddl = randomDdl(changed, rng)
        if (!ddl) {
          continue
        }

        changed.apply(ddl)
        statements.push(ddlSql(ddl))
        log.push(`ddl ${JSON.stringify(ddl)}`)
      }

      for (const statement of statements) {
        await pool.query(statement)
      }

      model = changed

      const result = await advance()
      if (result.refusal) {
        await deleteUndoData()
      }
    } else if (choice < 0.4 && model.columns.length > 0) {
      // An older build of the pipe, without one column of the current schema, starts and writes nothing.
      const omitted = rng.pick(model.columns).name
      const plan = model.columns.filter((column) => column.name !== omitted)

      log.push(`older schema without ${omitted}`)
      await advance(plan, true)
    } else if (choice < 0.6 && canFork) {
      // The mock portal sends the 10 blocks before the request with a fork, so a deeper fork is out of scope.
      const lowest = Math.max(model.finalized, chainFinalized, model.head - MAX_FORK_DEPTH)
      const forkAt = lowest + rng.int(model.head - lowest)
      const to = Math.max(chainHead, model.head) + 1 + rng.int(2)

      log.push(`fork at ${forkAt}, head ${to}`)
      chain.fork(forkAt)
      moveHead(to)

      // The target can reach the fork block in more than one rollback. The check of each state is in the rollback hook.
      const result = await start(to)
      expect(result.refusal).toBeUndefined()
      expect(result.rollbacks.at(-1)).toBeLessThanOrEqual(forkAt)
    } else {
      const result = await advance()
      if (result.refusal) {
        await deleteUndoData()
      }
    }
  }
}

describe('snapshot table model', () => {
  for (let seed = FIRST_SEED; seed < FIRST_SEED + SEEDS; seed++) {
    test(`seed ${seed}`, { timeout: 120_000 }, async ({ portal, db, pool }) => {
      const chain = await portal({ latest: 2, finalized: 0, blocksPerResponse: 1 })

      await scenario({ seed, db, pool, chain })
    })
  }
})
