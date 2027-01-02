import { Column, Table, is } from 'drizzle-orm'
import { PrimaryKeyBuilder } from 'drizzle-orm/pg-core'

import {
  getDrizzleForeignKeys,
  getDrizzleTableColumns,
  getDrizzleTableExtraColumns,
  getDrizzleTableExtraConfig,
  getDrizzleTableName,
  getDrizzleTableSchema,
} from './consts.js'
import { POSTGRES_ERROR_CODES, PostgresTargetError } from './errors.js'

export const SNAPSHOT_BLOCK_COLUMN = '___sqd__block_number'
export const SNAPSHOT_OPERATION_COLUMN = '___sqd__operation'
export const SNAPSHOT_PIPE_COLUMN = '___sqd__pipe_id'

/** An older SDK version did not record the pipe, so the owner of its undo records is not known. */
const UNKNOWN_PIPE_ID = ''

const quote = (name: string) => `"${name}"`
const qualify = (schema: string | undefined, name: string) => (schema ? `${quote(schema)}.${name}` : name)
export const literal = (value: string) => `'${value.replaceAll("'", "''")}'`

/**
 * Selects the undo records of one pipe. The records of an unknown pipe count as its own: without
 * them, the first fork after an SDK upgrade does not undo the blocks from before the upgrade.
 */
export const ownedBy = (pipeId: string) =>
  `${quote(SNAPSHOT_PIPE_COLUMN)} IN (${literal(pipeId)}, ${literal(UNKNOWN_PIPE_ID)})`

/** Selects the undo records that a fork of the pipe to `blockNumber` replays. */
export const undoneByFork = (pipeId: string, blockNumber: number) =>
  `${ownedBy(pipeId)} AND ${quote(SNAPSHOT_BLOCK_COLUMN)} > ${blockNumber}`

/** The set-up script raises each refusal with its SDK code as the SQLSTATE. */
const SETUP_REFUSAL_CODES = new Set<string>([
  POSTGRES_ERROR_CODES.SNAPSHOT_KEY_MISMATCH,
  POSTGRES_ERROR_CODES.SNAPSHOT_VALUE_MISSING,
  POSTGRES_ERROR_CODES.SNAPSHOT_COLUMN_AMBIGUOUS,
  POSTGRES_ERROR_CODES.SNAPSHOT_TABLE_CONFLICT,
  POSTGRES_ERROR_CODES.SNAPSHOT_SCHEMA_STALE,
])

/** A column name can hold any text, so the tag must not occur in the body. */
function dollarQuote(body: string) {
  let delimiter = '$sqd$'

  for (let i = 1; body.includes(delimiter); i++) {
    delimiter = `$sqd${i}$`
  }

  return `${delimiter}${body}${delimiter}`
}

const keyMatch = (primaryKeys: string[]) => primaryKeys.map((key) => `t.${quote(key)} = s.${quote(key)}`).join(' AND ')

/**
 * Drizzle puts the full script into the message of a failed query. This gives a refusal of the
 * set-up script its code and the text that Postgres raised.
 */
export function asSetupRefusal(error: unknown): PostgresTargetError | undefined {
  for (let current = error; current instanceof Error; current = current.cause) {
    const code = (current as { code?: unknown }).code

    if (typeof code === 'string' && SETUP_REFUSAL_CODES.has(code)) {
      return new PostgresTargetError(code, current.message, { cause: error })
    }
  }

  return undefined
}

// A serial column gets a default from a new sequence, and ADD COLUMN fills the old snapshots from it.
const SERIAL_STORAGE_TYPES: Record<string, string> = {
  smallserial: 'smallint',
  serial: 'integer',
  bigserial: 'bigint',
}

/**
 * Everything the trigger and the rollback statements need about a table, in real Postgres column
 * names. Resolving names once here keeps every generated statement in database space, so nothing
 * downstream has to translate between Drizzle property keys and column names.
 */
export type SnapshotPlan = {
  /** The schema of a `pgSchema` table. Without it, Postgres resolves each name through `search_path`. */
  schema?: string
  name: string
  snapshotName: string
  columns: SnapshotColumn[]
  primaryKeys: string[]
}

export type SnapshotColumn = {
  name: string
  /** The type of the snapshot column: a serial type becomes its integer type. */
  sqlType: string
  /** Postgres derives the value and rejects any explicit write, so undo must leave it alone. */
  generated: boolean
  /** `GENERATED ALWAYS AS IDENTITY`: insertable only via OVERRIDING SYSTEM VALUE, never updatable. */
  identityAlways: boolean
}

export const trackedTable = (plan: SnapshotPlan) => qualify(plan.schema, quote(plan.name))
export const snapshotTable = (plan: SnapshotPlan) => qualify(plan.schema, quote(plan.snapshotName))

export function buildSnapshotPlan(table: Table, resolveColumnName: (col: Column) => string): SnapshotPlan {
  const name = getDrizzleTableName(table)
  const columns = getDrizzleTableColumns(table)

  let primaryCols: Column[] = Object.values(columns).filter((c) => c.primary)

  if (primaryCols.length === 0) {
    const extraConfigFn = getDrizzleTableExtraConfig(table)

    if (extraConfigFn) {
      const extra = extraConfigFn(getDrizzleTableExtraColumns(table))

      for (const fn of extra) {
        if (!is(fn, PrimaryKeyBuilder)) {
          continue
        }

        primaryCols = (fn as any).columns
      }
    }
  }

  if (primaryCols.length === 0) {
    throw new PostgresTargetError(
      POSTGRES_ERROR_CODES.MISSING_PRIMARY_KEY,
      `Cannot generate snapshot trigger for table ${name} without primary key columns`,
    )
  }

  const schema = getDrizzleTableSchema(table)

  return {
    ...(schema && { schema }),
    name,
    snapshotName: `${name}__snapshots`,
    columns: Object.values(columns).map((col) => ({
      name: resolveColumnName(col),
      sqlType: SERIAL_STORAGE_TYPES[col.getSQLType()] ?? col.getSQLType(),
      // Mirrors Drizzle's own insert filter: a 'byDefault' generated column is writable.
      generated: col.generated !== undefined && col.generated.type !== 'byDefault',
      identityAlways: col.generatedIdentity?.type === 'always',
    })),
    primaryKeys: primaryCols.map(resolveColumnName),
  }
}

/** The pipe is in the key: two pipes can each record the same row in the same block. */
const snapshotKeyOf = (plan: SnapshotPlan) => [SNAPSHOT_PIPE_COLUMN, SNAPSHOT_BLOCK_COLUMN, ...plan.primaryKeys]

/** Each snapshot column records the `attnum` of its tracked column, so a column that comes back under an old name is a new column. */
const IDENTITY_PREFIX = 'sqd:attnum='

/**
 * An older SDK version gave the snapshot table of a `pgSchema` table no schema, so `search_path` put
 * it in any schema, as a rule next to the trigger function. This finds it through the old trigger on
 * the tracked table and moves it to the schema of that table, with its undo data. The checks that
 * follow then read it as each other snapshot table.
 *
 * An old trigger does not tell which snapshot table it wrote: that came from the `search_path` of
 * that time. Two tables with one name can also share a snapshot table, and the rows do not tell which
 * table they come from. A wrong guess loses undo data, so the script refuses when:
 * - The old trigger of a second table calls the trigger function in the schema of the tracked table,
 *   or can write the snapshot table there.
 * - The snapshot table needs the move, and none is next to the old trigger function, or a second
 *   table has an old trigger or writes the same one. Each old trigger counts, because a snapshot
 *   table next to its function can be newer than the rows that it wrote.
 * - The schema of the tracked table has a snapshot table, but the old trigger function is in another
 *   schema, and there is a second snapshot table with this name.
 *
 * A trigger is old when its function writes the snapshot table without a schema, or is not in the
 * schema of the table. The text alone is not sufficient: two old triggers can share a function, and
 * the upgrade of one table then writes the new text into it.
 */
function generateSnapshotMoveSQL({ schema, snapshotName }: SnapshotPlan) {
  if (!schema) {
    return ''
  }

  const unqualified = quote(snapshotName)

  return `
  WITH snapshot_triggers AS (
    SELECT t.tgrelid, t.tgname, p.pronamespace, c.oid::regclass AS target, p.pronamespace <> r.relnamespace AS is_elsewhere,
      p.pronamespace <> r.relnamespace OR strpos(p.prosrc, ${literal(`INSERT INTO ${unqualified} (`)}) > 0 AS is_old
    FROM pg_trigger t
    JOIN pg_class r ON r.oid = t.tgrelid
    JOIN pg_proc p ON p.oid = t.tgfoid
    LEFT JOIN pg_class c ON c.relnamespace = p.pronamespace AND c.relname = ${literal(snapshotName)}::name
    -- A partition has a copy of the trigger of its table.
    WHERE t.tgparentid = 0 AND strpos(p.prosrc, ${literal(`${unqualified} (`)}) > 0
  ), own AS (
    SELECT * FROM snapshot_triggers WHERE tgrelid = tracked AND is_old
  ), others AS (
    SELECT * FROM snapshot_triggers WHERE tgrelid <> tracked
  ), unclear AS (
    SELECT 1 AS step, o.tgname, o.tgrelid
    FROM others o
    WHERE o.pronamespace = (SELECT r.relnamespace FROM pg_class r WHERE r.oid = tracked)
      OR (snapshot IS NOT NULL AND o.is_old AND o.target IS NULL)
    UNION ALL
    SELECT 2, own.tgname, own.tgrelid
    FROM own
    WHERE CASE
      WHEN snapshot IS NOT NULL THEN own.is_elsewhere AND EXISTS (
        SELECT 1 FROM pg_class c WHERE c.relname = ${literal(snapshotName)}::name AND c.relkind IN ('r', 'p') AND c.oid <> snapshot
      )
      ELSE own.target IS NULL OR EXISTS (SELECT 1 FROM others o WHERE o.is_old OR o.target = own.target)
    END
  )
  SELECT (SELECT own.target FROM own), first.tgname, first.tgrelid::regclass
  INTO old_snapshot, old_trigger, old_table
  FROM (VALUES (true)) AS one (row)
  LEFT JOIN (SELECT * FROM unclear ORDER BY step, tgrelid LIMIT 1) AS first ON true;

  IF old_trigger IS NOT NULL THEN
    RAISE EXCEPTION 'The target cannot tell which undo data comes from the table %, because an older version made the trigger % on the table %. When the last blocks that the pipes of these tables wrote are final, drop the trigger % from the table %. Then start the pipe of that table, and then this pipe: each table gets its undo data in a snapshot table in its own schema.',
      tracked, quote_ident(old_trigger), old_table, quote_ident(old_trigger), old_table
      USING ERRCODE = ${literal(POSTGRES_ERROR_CODES.SNAPSHOT_TABLE_CONFLICT)};
  END IF;

  IF snapshot IS NULL AND old_snapshot IS NOT NULL THEN
    EXECUTE format('ALTER TABLE %s SET SCHEMA %I', old_snapshot, ${literal(schema)});
    snapshot := old_snapshot;
  END IF;
`
}

/**
 * A snapshot table outlives the tracked schema that it had at its creation, so
 * `CREATE TABLE IF NOT EXISTS` alone is not sufficient. Undo data are the rows of this pipe above
 * `finalizedBlock`, because a fork does not go below that block, and all rows of other pipes,
 * because their finalized blocks are not known here. When the snapshot table differs from the
 * plan (key, a column added or removed, or a column that is a different tracked column now):
 * - With no undo data, the script drops the table and makes it again from the plan.
 * - With undo data, it permits only two changes, each of which keeps every restore correct:
 *   - A new column. Each before-image gets the value of the tracked row: that is the value that the
 *     migration gave the row. The before-image of a deleted row keeps `NULL`.
 *   - A column that the tracked table lost. A restore does not write it, so the script drops it.
 * - It refuses all other changes: a different key; a new and a removed column together, which can be
 *   a rename; a column that is a different tracked column now.
 *
 * With or without undo data, it refuses a snapshot column that the tracked table keeps but the plan
 * does not, from an older build: a trigger from that plan writes no value for the column.
 *
 * A snapshot table from an SDK version that did not record the pipe gets the pipe column in place.
 *
 * On each start, it also refuses a before-image of this pipe with `NULL` in a column that is
 * `NOT NULL` in the database, because a rollback cannot restore that row. And it refuses a table
 * with the snapshot name that is not a snapshot table: Postgres cuts a name at 63 bytes, so the
 * name can find the tracked table.
 *
 * Run it under read committed and after `generateTrackedLockSQL`. The checks then see each row that
 * a writer committed, and no trigger adds a row later.
 *
 * A start with no schema change takes no lock on the snapshot table that conflicts with a writer:
 * the `NOT NULL` check reads the table under `ACCESS SHARE`.
 */
function generateSnapshotTableSQL(plan: SnapshotPlan, pipeId: string, finalizedBlock: number | undefined) {
  const { columns, primaryKeys } = plan
  const snapshot = snapshotTable(plan)

  const block = quote(SNAPSHOT_BLOCK_COLUMN)
  const operation = quote(SNAPSHOT_OPERATION_COLUMN)
  const pipeColumn = `${quote(SNAPSHOT_PIPE_COLUMN)} TEXT NOT NULL DEFAULT ${literal(UNKNOWN_PIPE_ID)}`

  const snapshotKeyColumns = snapshotKeyOf(plan)
  const snapshotKey = snapshotKeyColumns.map(quote).join(',')

  const textArray = (values: string[]) => `ARRAY[${values.map(literal).join(', ')}]::text[]`
  // Postgres cuts a name at 63 bytes. The cast to name cuts it too, so a long name matches the catalog.
  const nameArray = (values: string[]) => `ARRAY[${values.map(literal).join(', ')}]::name[]`

  const own = ownedBy(pipeId)
  const aboveFinalized = finalizedBlock === undefined ? 'true' : `${block} > ${finalizedBlock}`
  const liveRows = `(${aboveFinalized} OR NOT ${own})`
  const beforeImages = `${liveRows} AND ${operation} <> 'INSERT'`
  const ownBeforeImages = `${own} AND ${aboveFinalized} AND ${operation} <> 'INSERT'`

  // A restore leaves a generated column out, so it needs no snapshot value.
  const restoredColumns = columns.filter((col) => !col.generated).map((col) => col.name)

  const colsDDL = columns.map((col) => `${quote(col.name)} ${col.sqlType}`).join(',\n  ')
  const addColumns = columns.map((col) => `ADD COLUMN ${quote(col.name)} ${col.sqlType}`)

  const createTable = `CREATE TABLE ${snapshot} (
  ${colsDDL},
  ${operation} TEXT NOT NULL,
  ${block} BIGINT NOT NULL,
  ${pipeColumn},
  PRIMARY KEY (${snapshotKey})
)`

  const body = `
DECLARE
  tracked regclass := to_regclass(${literal(trackedTable(plan))});
  snapshot regclass := to_regclass(${literal(snapshot)});
  expected_key name[] := ${nameArray(snapshotKeyColumns)};
  snapshot_columns name[] := ${nameArray(columns.map((col) => col.name))};
  system_columns name[] := ${nameArray([SNAPSHOT_OPERATION_COLUMN, SNAPSHOT_BLOCK_COLUMN, SNAPSHOT_PIPE_COLUMN])};
  -- Each snapshot table has these two, also one from before the pipe column.
  marker_columns name[] := ${nameArray([SNAPSHOT_OPERATION_COLUMN, SNAPSHOT_BLOCK_COLUMN])};
  restored_columns name[] := ${nameArray(restoredColumns)};
  add_columns text[] := ${textArray(addColumns)};
  create_table text := ${literal(createTable)};
  identity_prefix text := ${literal(IDENTITY_PREFIX)};
  live_rows text := ${literal(liveRows)};
  before_images text := ${literal(beforeImages)};
  own_before_images text := ${literal(ownBeforeImages)};
  key_match text := ${literal(keyMatch(primaryKeys))};
  key_change text;
  key_columns name[];
  missing_columns name[];
  missing_add text[];
  removed_columns name[];
  stale_columns name[];
  replaced_columns name[];
  fill text;
  identity text;
  null_cases text;
  null_filter text;
  null_columns text[];
  null_block bigint;
  key_matches boolean;
  undo_block bigint;${plan.schema ? '\n  old_trigger name;\n  old_table regclass;\n  old_snapshot regclass;' : ''}
BEGIN${generateSnapshotMoveSQL(plan)}
  IF snapshot IS NOT NULL THEN
    IF snapshot = tracked OR (SELECT count(*) FROM pg_attribute a
      WHERE a.attrelid = snapshot AND a.attname = ANY (marker_columns) AND NOT a.attisdropped) < 2
    THEN
      RAISE EXCEPTION 'The snapshot table name of % finds the table %, which is not a snapshot table. Postgres cuts a name at 63 bytes, so the snapshot table name of a long table name can find the tracked table. Give the tracked table a shorter name, or rename the other table.',
        tracked, snapshot
        USING ERRCODE = ${literal(POSTGRES_ERROR_CODES.SNAPSHOT_TABLE_CONFLICT)};
    END IF;

    IF NOT EXISTS (
      SELECT 1 FROM pg_attribute a WHERE a.attrelid = snapshot AND a.attname = ${literal(SNAPSHOT_PIPE_COLUMN)} AND NOT a.attisdropped
    ) THEN
      EXECUTE format('ALTER TABLE %s ADD COLUMN %s', snapshot, ${literal(pipeColumn)});

      FOR key_change IN
        SELECT format('ALTER TABLE %s DROP CONSTRAINT %I, ADD PRIMARY KEY (%I, %s)', snapshot, c.conname, ${literal(SNAPSHOT_PIPE_COLUMN)},
          string_agg(quote_ident(a.attname), ', ' ORDER BY array_position(c.conkey, a.attnum)))
        FROM pg_constraint c
        JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = ANY (c.conkey)
        WHERE c.conrelid = snapshot AND c.contype = 'p'
        GROUP BY c.conname
      LOOP
        EXECUTE key_change;
      END LOOP;
    END IF;

    SELECT array_agg(a.attname) INTO key_columns
    FROM pg_constraint c
    JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = ANY (c.conkey)
    WHERE c.conrelid = snapshot AND c.contype = 'p';

    -- ON CONFLICT accepts the key columns in any order.
    key_matches := cardinality(key_columns) = cardinality(expected_key)
      AND key_columns @> expected_key AND key_columns <@ expected_key;

    SELECT array_agg(c.name), array_agg(c.add_column) INTO missing_columns, missing_add
    FROM unnest(snapshot_columns, add_columns) AS c(name, add_column)
    WHERE NOT EXISTS (
      SELECT 1 FROM pg_attribute a WHERE a.attrelid = snapshot AND a.attname = c.name AND NOT a.attisdropped
    );

    SELECT array_agg(a.attname) FILTER (WHERE t.attname IS NULL), array_agg(a.attname) FILTER (WHERE t.attname IS NOT NULL)
    INTO removed_columns, stale_columns
    FROM pg_attribute a
    LEFT JOIN pg_attribute t ON t.attrelid = tracked AND t.attname = a.attname AND NOT t.attisdropped
    WHERE a.attrelid = snapshot AND a.attnum > 0 AND NOT a.attisdropped
      AND a.attname <> ALL (snapshot_columns || system_columns);

    -- A column without an identity comes from an older version: the script takes it by its name.
    SELECT array_agg(a.attname) INTO replaced_columns
    FROM pg_attribute a
    JOIN pg_attribute t ON t.attrelid = tracked AND t.attname = a.attname AND NOT t.attisdropped
    WHERE a.attrelid = snapshot AND a.attnum > 0 AND NOT a.attisdropped AND a.attname = ANY (snapshot_columns)
      AND starts_with(col_description(snapshot, a.attnum), identity_prefix)
      AND col_description(snapshot, a.attnum) <> identity_prefix || t.attnum;

    -- A start with this schema writes no value for these columns, also with no undo data now.
    IF stale_columns IS NOT NULL THEN
      RAISE EXCEPTION 'Snapshot table % has the columns %, which the tracked table has but the Drizzle schema does not. An older build of the pipe gives this. A start with this schema cannot undo a change of these columns. Start the pipe with a Drizzle schema that has these columns. If you removed them from the Drizzle schema on purpose, drop them from the snapshot table: a fork then does not restore them.',
        snapshot, stale_columns
        USING ERRCODE = ${literal(POSTGRES_ERROR_CODES.SNAPSHOT_SCHEMA_STALE)};
    END IF;

    IF key_matches IS NOT TRUE OR missing_columns IS NOT NULL OR removed_columns IS NOT NULL
      OR replaced_columns IS NOT NULL
    THEN
      EXECUTE format('LOCK TABLE %s IN ACCESS EXCLUSIVE MODE', snapshot);
      EXECUTE format('SELECT max(%I) FROM %s WHERE %s', ${literal(SNAPSHOT_BLOCK_COLUMN)}, snapshot, live_rows) INTO undo_block;

      IF undo_block IS NULL THEN
        EXECUTE format('DROP TABLE %s', snapshot);
        snapshot := NULL;
      ELSE
        IF key_matches IS NOT TRUE THEN
          RAISE EXCEPTION 'Snapshot table % has the primary key %, but the tracked table needs %. The snapshot table holds undo data for unfinalized blocks, and a rebuild deletes this data. Restore the previous primary key of the tracked table. As an alternative, delete all rows of the snapshot table: a fork then cannot undo the writes of these blocks.',
            snapshot, key_columns, expected_key
            USING ERRCODE = ${literal(POSTGRES_ERROR_CODES.SNAPSHOT_KEY_MISMATCH)};
        END IF;

        IF (missing_columns IS NOT NULL AND removed_columns IS NOT NULL) OR replaced_columns IS NOT NULL THEN
          RAISE EXCEPTION 'Snapshot table % holds undo data up to block %, and the tracked table has a column change that the target cannot follow. Columns that the tracked table lost: %. New columns: %. New columns with the name of an old column: %. A rename gives this, or a removal and an addition before one start. If you renamed a column, rename it in the snapshot table too. Otherwise, drop the lost and the replaced columns from the snapshot table. A logical restore of the database (pg_dump) changes the attnum of a column but replaces no column: then clear the comment of each of these snapshot columns. As an alternative, delete all rows of the snapshot table: a fork then cannot undo the writes of these blocks.',
            snapshot, undo_block, coalesce(removed_columns, '{}'), coalesce(missing_columns, '{}'), coalesce(replaced_columns, '{}')
            USING ERRCODE = ${literal(POSTGRES_ERROR_CODES.SNAPSHOT_COLUMN_AMBIGUOUS)};
        END IF;

        IF removed_columns IS NOT NULL THEN
          EXECUTE format('ALTER TABLE %s %s', snapshot,
            (SELECT string_agg(format('DROP COLUMN %I', c.name), ', ') FROM unnest(removed_columns) AS c(name)));
        END IF;

        IF missing_columns IS NOT NULL THEN
          EXECUTE format('ALTER TABLE %s %s', snapshot, array_to_string(missing_add, ', '));

          SELECT string_agg(format('%1$I = t.%1$I', c.name), ', ') INTO fill
          FROM unnest(missing_columns) AS c(name)
          WHERE EXISTS (
            SELECT 1 FROM pg_attribute t WHERE t.attrelid = tracked AND t.attname = c.name AND NOT t.attisdropped
          );

          IF fill IS NOT NULL THEN
            EXECUTE format('UPDATE %s s SET %s FROM %s t WHERE %s AND %s', snapshot, fill, tracked, key_match, before_images);
          END IF;
        END IF;
      END IF;
    END IF;
  END IF;

  IF snapshot IS NULL THEN
    EXECUTE create_table;
    snapshot := to_regclass(${literal(snapshot)});
  END IF;

  -- Only a new column, or a column from an older version, gets its identity here.
  -- COMMENT needs the owner of the snapshot table. Without it, the columns stay matched by their names.
  BEGIN
    FOR identity IN
      SELECT format('COMMENT ON COLUMN %s.%I IS %L', snapshot, a.attname, identity_prefix || t.attnum)
      FROM pg_attribute a
      JOIN pg_attribute t ON t.attrelid = tracked AND t.attname = a.attname AND NOT t.attisdropped
      WHERE a.attrelid = snapshot AND a.attnum > 0 AND NOT a.attisdropped AND a.attname = ANY (snapshot_columns)
        AND col_description(snapshot, a.attnum) IS DISTINCT FROM identity_prefix || t.attnum
    LOOP
      EXECUTE identity;
    END LOOP;
  EXCEPTION WHEN insufficient_privilege THEN
    NULL;
  END;

  -- A column can get NOT NULL long after the snapshot table got the column, so each start checks it.
  SELECT string_agg(format('CASE WHEN bool_or(%1$I IS NULL) THEN %1$L END', t.attname), ', '),
    string_agg(format('%I IS NULL', t.attname), ' OR ')
  INTO null_cases, null_filter
  FROM pg_attribute t
  WHERE t.attrelid = tracked AND t.attnotnull AND NOT t.attisdropped AND t.attname = ANY (restored_columns);

  IF null_filter IS NULL THEN
    RETURN;
  END IF;

  EXECUTE format(
    'SELECT array_remove(ARRAY[%s]::text[], NULL), max(%I) FROM %s WHERE %s AND (%s)',
    null_cases, ${literal(SNAPSHOT_BLOCK_COLUMN)}, snapshot, own_before_images, null_filter
  ) INTO null_columns, null_block;

  IF null_block IS NOT NULL THEN
    RAISE EXCEPTION 'Snapshot table % holds before-images with no value for the NOT NULL columns %, up to block %. A rollback cannot restore these rows. Remove NOT NULL from these columns, and set it again when block % is final.',
      snapshot, null_columns, null_block, null_block
      USING ERRCODE = ${literal(POSTGRES_ERROR_CODES.SNAPSHOT_VALUE_MISSING)};
  END IF;
END
`

  return `
DO ${dollarQuote(body)};
`
}

/**
 * The set-up needs this lock on each tracked table to replace the trigger. It takes all of them
 * before it locks a snapshot table. A writer that holds a tracked table then gets each snapshot
 * table, so the writer does not wait for the set-up while the set-up waits for the writer.
 */
export function generateTrackedLockSQL(plans: SnapshotPlan[]) {
  return `LOCK TABLE ${plans.map(trackedTable).join(', ')} IN ACCESS EXCLUSIVE MODE;`
}

export function generateTriggerSQL(plan: SnapshotPlan, pipeId: string, finalizedBlock?: number) {
  const { name, columns } = plan
  const tracked = trackedTable(plan)
  const snapshot = snapshotTable(plan)
  const triggerFunction = qualify(plan.schema, `maybe_snapshot_${name}`)
  const snapshotKey = snapshotKeyOf(plan).map(quote).join(',')

  const colNames = columns.map((c) => quote(c.name)).join(', ')
  const oldCols = columns.map((c) => `OLD.${quote(c.name)}`).join(', ')
  const newCols = columns.map((c) => `NEW.${quote(c.name)}`).join(', ')

  // A key column can have the name of a variable, such as block_num or tg_op. use_column makes
  // ON CONFLICT read the column. The VALUES lists see no column, so they still read the variables.
  return `
-- ===== SNAPSHOT SETUP FOR ${plan.snapshotName} =====
${generateSnapshotTableSQL(plan, pipeId, finalizedBlock)}

CREATE OR REPLACE FUNCTION ${triggerFunction}() RETURNS trigger AS ${dollarQuote(`
#variable_conflict use_column
DECLARE
  snapshot_enabled BOOLEAN := COALESCE(NULLIF(current_setting('sqd.snapshot_enabled', true), '')::boolean, false);
  block_num BIGINT := COALESCE(NULLIF(current_setting('sqd.snapshot_block_number', true), '')::BIGINT, -1);
  pipe_id TEXT := COALESCE(current_setting('sqd.snapshot_pipe_id', true), ${literal(UNKNOWN_PIPE_ID)});
BEGIN
   IF snapshot_enabled = true THEN
     IF TG_OP = 'INSERT' THEN
        -- No prior value exists; record the key under 'INSERT' so undo drops the row.
        INSERT INTO ${snapshot} (${colNames}, "${SNAPSHOT_BLOCK_COLUMN}", "${SNAPSHOT_OPERATION_COLUMN}", "${SNAPSHOT_PIPE_COLUMN}")
        VALUES (${newCols}, block_num, 'INSERT', pipe_id)
        ON CONFLICT (${snapshotKey}) DO NOTHING;
     ELSE
        -- UPDATE/DELETE: keep the before-image (OLD) so undo restores the pre-change row.
        -- DO NOTHING preserves the earliest before-image when a row changes twice in one block.
        INSERT INTO ${snapshot} (${colNames}, "${SNAPSHOT_BLOCK_COLUMN}", "${SNAPSHOT_OPERATION_COLUMN}", "${SNAPSHOT_PIPE_COLUMN}")
        VALUES (${oldCols}, block_num, TG_OP, pipe_id)
        ON CONFLICT (${snapshotKey}) DO NOTHING;
     END IF;
   END IF;

   IF TG_OP = 'DELETE' THEN
     RETURN OLD;
   END IF;

   RETURN NEW;
END;
`)} LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS ${name}_snapshot_trigger ON ${tracked};

CREATE TRIGGER ${name}_snapshot_trigger
AFTER INSERT OR UPDATE OR DELETE ON ${tracked}
FOR EACH ROW EXECUTE FUNCTION ${triggerFunction}();
`
}

/**
 * The earliest snapshot per row above the fork point holds that row's before-image at the fork
 * boundary, so replaying it rewinds the row to its state at the cursor block — even when the prior
 * value came from a finalized block that was never snapshotted.
 *
 * The operation is filtered *after* `DISTINCT ON`, never inside it: a row inserted and then updated
 * above the fork must still be judged by its first snapshot, otherwise the later UPDATE would
 * resurrect a row that never existed at the cursor.
 */
const earliestSnapshotPerRow = (plan: SnapshotPlan, undone: string, selection: string) => `
  SELECT DISTINCT ON (${plan.primaryKeys.map(quote).join(', ')}) ${selection}
  FROM ${snapshotTable(plan)}
  WHERE ${undone}
  ORDER BY ${plan.primaryKeys.map(quote).join(', ')}, ${quote(SNAPSHOT_BLOCK_COLUMN)} ASC`

/** A row first seen above the fork ('INSERT') had no prior value, so rewinding drops it. */
export function generateForkDeleteSQL(plan: SnapshotPlan, pipeId: string, blockNumber: number) {
  const primaryKeys = plan.primaryKeys.map(quote).join(', ')
  return `
DELETE FROM ${trackedTable(plan)} t
USING (${earliestSnapshotPerRow(plan, undoneByFork(pipeId, blockNumber), `${primaryKeys}, ${quote(SNAPSHOT_OPERATION_COLUMN)}`)}
) s
WHERE s.${quote(SNAPSHOT_OPERATION_COLUMN)} = 'INSERT' AND ${keyMatch(plan.primaryKeys)};`
}

/**
 * Restores the before-image kept for an UPDATE/DELETE. The copy stays inside Postgres on purpose:
 * pulling rows into JS and writing them back through the ORM would re-encode values that the driver
 * already returned in wire format.
 */
export function generateForkRestoreSQL(plan: SnapshotPlan, pipeId: string, blockNumber: number) {
  const primaryKeys = plan.primaryKeys.map(quote).join(', ')

  const writable = plan.columns.filter((c) => !c.generated)
  const colNames = writable.map((c) => quote(c.name)).join(', ')

  const updatable = writable.filter((c) => !c.identityAlways && !plan.primaryKeys.includes(c.name))
  const onConflict = updatable.length
    ? `DO UPDATE SET ${updatable.map((c) => `${quote(c.name)} = EXCLUDED.${quote(c.name)}`).join(', ')}`
    : 'DO NOTHING'

  // Restoring an identity key means writing a value the sequence owns, which Postgres allows only here.
  const overriding = writable.some((c) => c.identityAlways) ? ' OVERRIDING SYSTEM VALUE' : ''

  return `
INSERT INTO ${trackedTable(plan)} (${colNames})${overriding}
SELECT ${colNames}
FROM (${earliestSnapshotPerRow(plan, undoneByFork(pipeId, blockNumber), '*')}
) s
WHERE s.${quote(SNAPSHOT_OPERATION_COLUMN)} <> 'INSERT'
ON CONFLICT (${primaryKeys}) ${onConflict};`
}

/**
 * Returns tables ordered for DELETE operations: children → parents.
 * Edge: parent -> child (table B has FK to A => A -> B).
 * We topologically sort and then reverse to get delete order.
 */
export function orderTablesForDelete(tables: Table[]): Table[] {
  const nameOf = (t: Table) => qualify(getDrizzleTableSchema(t), quote(getDrizzleTableName(t)))
  const byName = new Map<string, Table>()
  for (const t of tables) byName.set(nameOf(t), t)

  const nodes = new Set<string>()
  const adj = new Map<string, Set<string>>()
  const indeg = new Map<string, number>()

  for (const t of tables) {
    const tn = nameOf(t)
    nodes.add(tn)
    if (!adj.has(tn)) adj.set(tn, new Set())
    if (!indeg.has(tn)) indeg.set(tn, 0)
  }

  for (const child of tables) {
    const childName = nameOf(child)
    const fks = getDrizzleForeignKeys(child)
    for (const fk of fks) {
      const parent = fk.reference().foreignTable as Table
      const parentName = nameOf(parent)
      if (!byName.has(parentName) || !byName.has(childName)) continue
      if (!adj.get(parentName)!.has(childName)) {
        adj.get(parentName)!.add(childName)
        indeg.set(childName, (indeg.get(childName) ?? 0) + 1)
      }
      if (!adj.has(parentName)) adj.set(parentName, new Set())
      if (!indeg.has(parentName)) indeg.set(parentName, 0)
    }
  }

  // Kahn's algorithm to get parent -> child order
  const q: string[] = []
  for (const [n, d] of indeg) if (d === 0) q.push(n)
  const order: string[] = []
  while (q.length) {
    const u = q.shift()!
    order.push(u)
    for (const v of adj.get(u) ?? []) {
      indeg.set(v, (indeg.get(v) ?? 0) - 1)
      if ((indeg.get(v) ?? 0) === 0) q.push(v)
    }
  }

  if (order.length !== nodes.size) {
    throw new PostgresTargetError(POSTGRES_ERROR_CODES.CIRCULAR_DEPENDENCY, [
      'Circular dependency detected in foreign key references.',
      'Cannot determine a safe order for delete operations.',
      'Please check your table definitions for circular foreign key constraints.',
    ])
  }

  // Reverse to get children→parents
  return order.reverse().map((n) => byName.get(n)!)
}
