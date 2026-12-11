import { PipeError, SdkErrorName } from '~/core/errors.js'
import { errorText } from '~/internal/connection.js'

/**
 * Common error wrapper for everything thrown by the Postgres (Drizzle) target.
 *
 * All target-originated errors extend this class and carry an `E21xx` code so
 * downstream code can pattern-match on `instanceof PostgresTargetError` and react
 * (alerting, retries, etc.) without scraping `.message`. Code bands: E0xxx = source,
 * E1xxx = fork handling, E2xxx = targets (E20xx ClickHouse, E21xx Postgres, E22xx
 * BigQuery, E23xx Parquet, E24xx PubSub).
 */
export class PostgresTargetError extends PipeError {
  constructor(code: string, message: string | string[], options?: ErrorOptions) {
    super(code, SdkErrorName.TargetConfiguration, message, options)
  }
}

// E21xx — Postgres (Drizzle) target codes
export const POSTGRES_ERROR_CODES = {
  /** The provided Drizzle db instance has no underlying client (`$client`). */
  DRIZZLE_CLIENT_MISSING: 'E2101',
  /** `unfinalizedBlocksRetention` is not a positive number. */
  RETENTION_INVALID: 'E2102',
  /** Could not acquire the advisory lock — another process holds this state id. */
  ADVISORY_LOCK_FAILED: 'E2103',
  /** A write targeted a table not registered in `tables` for rollback tracking. */
  UNTRACKED_TABLE: 'E2104',
  /** Cannot build a snapshot trigger for a table without primary key columns. */
  MISSING_PRIMARY_KEY: 'E2105',
  /** Foreign keys form a cycle, so a safe delete order cannot be determined. */
  CIRCULAR_DEPENDENCY: 'E2106',
  /** A column's real database name could not be resolved from the Drizzle dialect. */
  COLUMN_NAME_UNRESOLVED: 'E2107',
  /** Persisted cursor state cannot be interpreted safely. */
  STATE_CORRUPT: 'E2108',
  /** The snapshot table has a different primary key and holds undo data, so the target cannot rebuild it. */
  SNAPSHOT_KEY_MISMATCH: 'E2109',
  /** A before-image has no value for a `NOT NULL` column, so a rollback cannot restore the row. */
  SNAPSHOT_VALUE_MISSING: 'E2110',
  /** A lost column and a new column came together: a rename, or a removal and an addition. */
  SNAPSHOT_COLUMN_AMBIGUOUS: 'E2111',
  /** The snapshot table name finds a table that is not a snapshot table, for example the tracked table. */
  SNAPSHOT_TABLE_CONFLICT: 'E2112',
  /** The snapshot table has a column that the tracked table keeps but the Drizzle schema lacks. */
  SNAPSHOT_SCHEMA_STALE: 'E2113',
  /** The Postgres server did not accept a connection at start after the retries. */
  SERVER_UNREACHABLE: 'E2114',
} as const

export function postgresUnreachableError(error: unknown): PostgresTargetError {
  return new PostgresTargetError(
    POSTGRES_ERROR_CODES.SERVER_UNREACHABLE,
    [
      `Postgres is not reachable: ${errorText(error)}`,
      '',
      'Start the Postgres server, or correct the connection string of the pool.',
    ],
    { cause: error },
  )
}
