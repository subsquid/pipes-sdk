import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { describe, expect, test } from 'vitest'

import { BatchedInsert } from './batched-insert.js'
import { SqliteSync, loadSqlite } from './sqlite.js'

const ROW_SQL = 'INSERT INTO t (id, v) VALUES (?, ?)'
const THREE_ROW_SQL = 'INSERT INTO t (id, v) VALUES (?, ?), (?, ?), (?, ?)'

/** A table `t (id, v)`, a 3-row inserter for it, and the SQL text of every statement the inserter ran. */
const withInsert = test.extend<{ db: SqliteSync; executed: string[]; insert: BatchedInsert<'id' | 'v'> }>({
  db: async ({}, use) => {
    const dir = mkdtempSync(join(tmpdir(), 'batched-insert-'))
    const db = await loadSqlite({ path: join(dir, 'test.sqlite') })
    db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)')

    await use(db)

    db.close()
    rmSync(dir, { recursive: true, force: true })
  },
  executed: async ({}, use) => {
    await use([])
  },
  insert: async ({ db, executed }, use) => {
    const recording: SqliteSync = {
      get: (sql, params) => db.get(sql, params),
      all: (sql, params) => db.all(sql, params),
      stream: (sql, params) => db.stream(sql, params),
      close: () => db.close(),
      exec: (sql, params) => {
        executed.push(sql)
        db.exec(sql, params)
      },
    }

    await use(new BatchedInsert(recording, { table: 't', columns: ['id', 'v'], rowsPerStatement: 3 }))
  },
})

const storedRows = (db: SqliteSync) => db.all<{ id: number; v: string }>('SELECT id, v FROM t ORDER BY id')

const rows = (count: number) => Array.from({ length: count }, (_, i) => ({ id: i + 1, v: `v${i + 1}` }))

describe('BatchedInsert', () => {
  withInsert('writes full batches with one statement each and leftover rows singly', ({ db, executed, insert }) => {
    for (const row of rows(8)) {
      insert.add(row)
    }
    insert.flush()

    expect(executed).toEqual([THREE_ROW_SQL, THREE_ROW_SQL, ROW_SQL, ROW_SQL])
    expect(storedRows(db)).toEqual(rows(8))
  })

  withInsert('writes a batch as soon as it is full, without a flush', ({ db, executed, insert }) => {
    for (const row of rows(3)) {
      insert.add(row)
    }

    expect(executed).toEqual([THREE_ROW_SQL])
    expect(storedRows(db)).toEqual(rows(3))
  })

  withInsert('keeps rows of a partial batch out of the table until flush', ({ db, insert }) => {
    for (const row of rows(2)) {
      insert.add(row)
    }

    expect(storedRows(db)).toEqual([])

    insert.flush()

    expect(storedRows(db)).toEqual(rows(2))
  })

  withInsert('takes the values by column name, in any key order', ({ db, insert }) => {
    insert.add({ v: 'first', id: 7 })
    insert.flush()

    expect(storedRows(db)).toEqual([{ id: 7, v: 'first' }])
  })

  withInsert('can be used again after a flush', ({ db, executed, insert }) => {
    const [first, second, third, fourth] = rows(4)

    insert.add(first)
    insert.flush()
    for (const row of [second, third, fourth]) {
      insert.add(row)
    }
    insert.flush()

    expect(executed).toEqual([ROW_SQL, THREE_ROW_SQL])
    expect(storedRows(db)).toEqual(rows(4))
  })

  withInsert('runs no statement when there is nothing to write', ({ executed, insert }) => {
    insert.flush()

    expect(executed).toEqual([])
  })
})
