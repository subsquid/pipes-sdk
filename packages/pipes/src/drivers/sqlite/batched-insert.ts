import { SqliteSync } from './sqlite.js'

/**
 * Collects rows for one table and writes them with multi-row INSERT statements.
 *
 * It runs only two statements: one that holds `rowsPerStatement` rows and one that holds a single
 * row. The drivers cache prepared statements by SQL text, so a statement for every possible number
 * of leftover rows would fill that cache. The rows left over at `flush` are written one at a time.
 */
export class BatchedInsert<Column extends string> {
  readonly #db: SqliteSync
  readonly #columns: readonly Column[]
  readonly #rowSql: string
  readonly #batchSql: string
  /** The values of the rows not yet written, row after row. Always holds room for one full statement. */
  readonly #params: unknown[]
  #filled = 0

  constructor(
    db: SqliteSync,
    {
      table,
      columns,
      rowsPerStatement = 100,
    }: { table: string; columns: readonly Column[]; rowsPerStatement?: number },
  ) {
    const insert = `INSERT INTO ${table} (${columns.join(', ')}) VALUES `
    const row = `(${columns.map(() => '?').join(', ')})`

    this.#db = db
    this.#columns = columns
    this.#rowSql = insert + row
    this.#batchSql = insert + Array.from({ length: rowsPerStatement }, () => row).join(', ')
    this.#params = new Array(rowsPerStatement * columns.length)
  }

  /** Queries do not see the row until it is written: when the batch fills up, or at `flush`. */
  add(row: Record<Column, unknown>): void {
    for (const column of this.#columns) {
      this.#params[this.#filled++] = row[column]
    }

    if (this.#filled === this.#params.length) this.flush()
  }

  /** Writes every row added so far. */
  flush(): void {
    const filled = this.#filled
    this.#filled = 0

    if (filled === this.#params.length) {
      this.#db.exec(this.#batchSql, this.#params)

      return
    }

    const width = this.#columns.length
    for (let i = 0; i < filled; i += width) {
      this.#db.exec(this.#rowSql, this.#params.slice(i, i + width))
    }
  }
}
