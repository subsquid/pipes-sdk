import { Column, Table } from 'drizzle-orm'

import { BlockCursor } from '~/core/index.js'

import { createColumnNameResolver, getDrizzleTableName } from './consts.js'
import { Transaction } from './drizzle-target.js'
import { POSTGRES_ERROR_CODES, PostgresTargetError } from './errors.js'
import {
  SNAPSHOT_BLOCK_COLUMN,
  SnapshotPlan,
  buildSnapshotPlan,
  generateForkDeleteSQL,
  generateForkRestoreSQL,
  generateTrackedLockSQL,
  generateTriggerSQL,
  ownedBy,
  snapshotTable,
  undoneByFork,
} from './rollback.js'

/** @internal */
export class DrizzleTracker {
  // Insertion order is the FK-safe delete order (children → parents); reversed, it is the insert order.
  #plans = new Map<Table, SnapshotPlan>()
  readonly #resolveColumnName: (col: Column) => string

  constructor(db: unknown) {
    this.#resolveColumnName = createColumnNameResolver(db)
  }

  add(table: Table) {
    if (this.#plans.has(table)) {
      return
    }

    this.#plans.set(table, buildSnapshotPlan(table, this.#resolveColumnName))
  }

  /**
   * The statements of the trigger set-up, in the order to run them. Build them on each start: the
   * checks in them read the stored schema, and they depend on the finalized block of that start.
   */
  setupSQL({ pipeId, finalizedBlock }: { pipeId: string; finalizedBlock?: number }): string[] {
    const plans = [...this.#plans.values()]
    if (!plans.length) {
      return []
    }

    return [generateTrackedLockSQL(plans), ...plans.map((plan) => generateTriggerSQL(plan, pipeId, finalizedBlock))]
  }

  snapshotTables(): string[] {
    return [...this.#plans.values()].map(snapshotTable)
  }

  async cleanup(tx: Transaction, pipeId: string, blockNumber: number) {
    const statements = [...this.#plans.values()].map(
      (plan) =>
        `DELETE FROM ${snapshotTable(plan)} WHERE ${ownedBy(pipeId)} AND "${SNAPSHOT_BLOCK_COLUMN}" <= ${blockNumber};`,
    )
    if (!statements.length) return

    await tx.execute(statements.join('\n'))
  }

  async fork(tx: Transaction, pipeId: string, cursor: BlockCursor) {
    const plans = [...this.#plans.values()]
    if (!plans.length) return

    const deletes = plans.map((plan) => generateForkDeleteSQL(plan, pipeId, cursor.number))
    // Reversed: a restored child row needs its parent back first.
    const restores = plans
      .slice()
      .reverse()
      .map((plan) => generateForkRestoreSQL(plan, pipeId, cursor.number))
    // Drop the consumed snapshots; those at or below the cursor stay for a later deeper rollback.
    const dropSnapshots = plans.map(
      (plan) => `DELETE FROM ${snapshotTable(plan)} WHERE ${undoneByFork(pipeId, cursor.number)};`,
    )

    // No bind parameters, so the driver sends the whole script in one round trip.
    await tx.execute([...deletes, ...restores, ...dropSnapshots].join('\n'))
  }

  wrapTransaction(tx: any): Transaction {
    for (const method of ['insert', 'delete', 'update']) {
      const orig = tx[method].bind(tx)

      tx[method] = (table: Table, ...args: any[]) => {
        if (!this.#plans.has(table)) {
          throw new PostgresTargetError(
            POSTGRES_ERROR_CODES.UNTRACKED_TABLE,
            `Table "${getDrizzleTableName(table)}" is not tracked for rollbacks. Make sure to include it in the "tables" array when creating the target.`,
          )
        }

        return orig(table, ...args)
      }
    }

    return tx
  }
}
