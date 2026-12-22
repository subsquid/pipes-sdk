import { SqliteSync } from './sqlite.js'

export type InsertStatements<Column extends string> = {
  columns: readonly Column[]
  rowSql: string
  batchSql: string
  rowsPerBatch: number
}

/** Call it once per table, at module scope: the batch SQL is long, and a build per transaction is wasted work. */
export function insertStatements<Column extends string>(
  table: string,
  columns: readonly Column[],
  rowsPerBatch = 100,
): InsertStatements<Column> {
  const insert = `INSERT INTO ${table} (${columns.join(', ')}) VALUES `
  const row = `(${columns.map(() => '?').join(', ')})`

  return {
    columns,
    rowSql: insert + row,
    batchSql: insert + Array.from({ length: rowsPerBatch }, () => row).join(', '),
    rowsPerBatch,
  }
}

/**
 * Writes rows in full batches, and the leftover rows one at a time. A statement for each possible
 * number of leftover rows would fill the statement cache of the driver.
 */
export class BatchedInsert<Column extends string> {
  readonly #db: SqliteSync
  readonly #statements: InsertStatements<Column>
  #params: unknown[] = []

  constructor(db: SqliteSync, statements: InsertStatements<Column>) {
    this.#db = db
    this.#statements = statements
  }

  /** Queries do not see the row until it is written: when the batch fills up, or at `flush`. */
  add(row: Record<Column, unknown>): void {
    for (const column of this.#statements.columns) {
      this.#params.push(row[column])
    }

    if (this.#isBatchFull(this.#params)) {
      this.flush()
    }
  }

  flush(): void {
    if (this.#params.length === 0) {
      return
    }

    const { columns, rowSql, batchSql } = this.#statements
    const params = this.#params
    this.#params = []

    if (this.#isBatchFull(params)) {
      this.#db.exec(batchSql, params)

      return
    }

    for (let i = 0; i < params.length; i += columns.length) {
      this.#db.exec(rowSql, params.slice(i, i + columns.length))
    }
  }

  #isBatchFull(params: unknown[]): boolean {
    const { columns, rowsPerBatch } = this.#statements

    return params.length === columns.length * rowsPerBatch
  }
}
