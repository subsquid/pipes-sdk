import { sql } from 'drizzle-orm'
import {
  PgDialect,
  bigserial,
  integer,
  pgSchema,
  pgTable,
  primaryKey,
  serial,
  smallserial,
  text,
} from 'drizzle-orm/pg-core'
import { describe, expect, it } from 'vitest'

import { createColumnNameResolver } from './consts.js'
import { POSTGRES_ERROR_CODES, PostgresTargetError } from './errors.js'
import {
  asSetupRefusal,
  buildSnapshotPlan,
  generateForkDeleteSQL,
  generateForkRestoreSQL,
  generateTrackedLockSQL,
  generateTriggerSQL,
  orderTablesForDelete,
} from './rollback.js'

// A dialect is all `createColumnNameResolver` needs, so these stay free of a real connection.
const resolver = (casing?: 'snake_case') => createColumnNameResolver({ dialect: new PgDialect({ casing }) })

describe('buildSnapshotPlan', () => {
  it('takes the database name from an explicitly named column', () => {
    const items = pgTable('items', {
      itemId: integer('item_id').primaryKey(),
      itemValue: integer('item_value').notNull(),
    })

    expect(buildSnapshotPlan(items, resolver())).toMatchInlineSnapshot(`
      {
        "columns": [
          {
            "generated": false,
            "identityAlways": false,
            "name": "item_id",
            "sqlType": "integer",
          },
          {
            "generated": false,
            "identityAlways": false,
            "name": "item_value",
            "sqlType": "integer",
          },
        ],
        "name": "items",
        "primaryKeys": [
          "item_id",
        ],
        "snapshotName": "items__snapshots",
      }
    `)
  })

  // `col.name` is the JS property key here; only the dialect knows the real column.
  it('takes the database name from the dialect when the column is unnamed', () => {
    const items = pgTable('items', {
      itemId: integer().primaryKey(),
      itemValue: integer().notNull(),
    })

    expect(buildSnapshotPlan(items, resolver('snake_case'))).toMatchInlineSnapshot(`
      {
        "columns": [
          {
            "generated": false,
            "identityAlways": false,
            "name": "item_id",
            "sqlType": "integer",
          },
          {
            "generated": false,
            "identityAlways": false,
            "name": "item_value",
            "sqlType": "integer",
          },
        ],
        "name": "items",
        "primaryKeys": [
          "item_id",
        ],
        "snapshotName": "items__snapshots",
      }
    `)
  })

  it('resolves composite primary key columns through the dialect too', () => {
    const balances = pgTable(
      'balances',
      {
        accountId: integer(),
        tokenId: integer(),
        balanceValue: integer().notNull(),
      },
      (t) => [primaryKey({ columns: [t.accountId, t.tokenId] })],
    )

    const plan = buildSnapshotPlan(balances, resolver('snake_case'))

    expect(plan.primaryKeys).toEqual(['account_id', 'token_id'])
    expect(plan.columns.map((c) => c.name)).toEqual(['account_id', 'token_id', 'balance_value'])
  })

  it('throws MISSING_PRIMARY_KEY when no primary key is declared', () => {
    const table = pgTable('t', { a: integer('a') })

    try {
      buildSnapshotPlan(table, resolver())
      throw new Error('expected throw')
    } catch (e) {
      expect(e).toBeInstanceOf(PostgresTargetError)
      expect((e as PostgresTargetError).code).toBe(POSTGRES_ERROR_CODES.MISSING_PRIMARY_KEY)
    }
  })

  // A serial type adds a sequence default, and ADD COLUMN would fill old snapshots from it.
  it('stores a serial column as its integer type', () => {
    const counters = pgTable('counters', {
      id: smallserial('id').primaryKey(),
      seq: serial('seq'),
      total: bigserial('total', { mode: 'number' }),
    })

    const types = buildSnapshotPlan(counters, resolver()).columns.map((c) => c.sqlType)

    expect(types).toEqual(['smallint', 'integer', 'bigint'])
  })
})

describe('generateTriggerSQL', () => {
  it('addresses the base table by its real column names under dialect casing', () => {
    const items = pgTable('items', {
      itemId: integer().primaryKey(),
      itemValue: integer().notNull(),
    })

    const sql = generateTriggerSQL(buildSnapshotPlan(items, resolver('snake_case')), 'pipe-a')

    expect(sql).toContain('VALUES (NEW."item_id", NEW."item_value", block_num, \'INSERT\', pipe_id)')
    expect(sql).toContain('VALUES (OLD."item_id", OLD."item_value", block_num, TG_OP, pipe_id)')
    expect(sql).not.toContain('itemId')
    expect(sql).not.toContain('itemValue')
  })

  it('builds the snapshot table and trigger', () => {
    const items = pgTable('items', {
      itemId: integer('item_id').primaryKey(),
      itemValue: integer('item_value').notNull(),
    })

    expect(generateTriggerSQL(buildSnapshotPlan(items, resolver()), 'pipe-a')).toMatchInlineSnapshot(`
      "
      -- ===== SNAPSHOT SETUP FOR items__snapshots =====

      DO $sqd$
      DECLARE
        tracked regclass := to_regclass('"items"');
        snapshot regclass := to_regclass('"items__snapshots"');
        expected_key name[] := ARRAY['___sqd__pipe_id', '___sqd__block_number', 'item_id']::name[];
        snapshot_columns name[] := ARRAY['item_id', 'item_value']::name[];
        system_columns name[] := ARRAY['___sqd__operation', '___sqd__block_number', '___sqd__pipe_id']::name[];
        -- Each snapshot table has these two, also one from before the pipe column.
        marker_columns name[] := ARRAY['___sqd__operation', '___sqd__block_number']::name[];
        restored_columns name[] := ARRAY['item_id', 'item_value']::name[];
        add_columns text[] := ARRAY['ADD COLUMN "item_id" integer', 'ADD COLUMN "item_value" integer']::text[];
        create_table text := 'CREATE TABLE "items__snapshots" (
        "item_id" integer,
        "item_value" integer,
        "___sqd__operation" TEXT NOT NULL,
        "___sqd__block_number" BIGINT NOT NULL,
        "___sqd__pipe_id" TEXT NOT NULL DEFAULT '''',
        PRIMARY KEY ("___sqd__pipe_id","___sqd__block_number","item_id")
      )';
        identity_prefix text := 'sqd:attnum=';
        live_rows text := '(true OR NOT "___sqd__pipe_id" IN (''pipe-a'', ''''))';
        before_images text := '(true OR NOT "___sqd__pipe_id" IN (''pipe-a'', '''')) AND "___sqd__operation" <> ''INSERT''';
        own_before_images text := '"___sqd__pipe_id" IN (''pipe-a'', '''') AND true AND "___sqd__operation" <> ''INSERT''';
        key_match text := 't."item_id" = s."item_id"';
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
        undo_block bigint;
      BEGIN
        IF snapshot IS NOT NULL THEN
          IF snapshot = tracked OR (SELECT count(*) FROM pg_attribute a
            WHERE a.attrelid = snapshot AND a.attname = ANY (marker_columns) AND NOT a.attisdropped) < 2
          THEN
            RAISE EXCEPTION 'The snapshot table name of % finds the table %, which is not a snapshot table. Postgres cuts a name at 63 bytes, so the snapshot table name of a long table name can find the tracked table. Give the tracked table a shorter name, or rename the other table.',
              tracked, snapshot
              USING ERRCODE = 'E2112';
          END IF;

          IF NOT EXISTS (
            SELECT 1 FROM pg_attribute a WHERE a.attrelid = snapshot AND a.attname = '___sqd__pipe_id' AND NOT a.attisdropped
          ) THEN
            EXECUTE format('ALTER TABLE %s ADD COLUMN %s', snapshot, '"___sqd__pipe_id" TEXT NOT NULL DEFAULT ''''');

            FOR key_change IN
              SELECT format('ALTER TABLE %s DROP CONSTRAINT %I, ADD PRIMARY KEY (%I, %s)', snapshot, c.conname, '___sqd__pipe_id',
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
              USING ERRCODE = 'E2113';
          END IF;

          IF key_matches IS NOT TRUE OR missing_columns IS NOT NULL OR removed_columns IS NOT NULL
            OR replaced_columns IS NOT NULL
          THEN
            EXECUTE format('LOCK TABLE %s IN ACCESS EXCLUSIVE MODE', snapshot);
            EXECUTE format('SELECT max(%I) FROM %s WHERE %s', '___sqd__block_number', snapshot, live_rows) INTO undo_block;

            IF undo_block IS NULL THEN
              EXECUTE format('DROP TABLE %s', snapshot);
              snapshot := NULL;
            ELSE
              IF key_matches IS NOT TRUE THEN
                RAISE EXCEPTION 'Snapshot table % has the primary key %, but the tracked table needs %. The snapshot table holds undo data for unfinalized blocks, and a rebuild deletes this data. Restore the previous primary key of the tracked table. As an alternative, delete all rows of the snapshot table: a fork then cannot undo the writes of these blocks.',
                  snapshot, key_columns, expected_key
                  USING ERRCODE = 'E2109';
              END IF;

              IF (missing_columns IS NOT NULL AND removed_columns IS NOT NULL) OR replaced_columns IS NOT NULL THEN
                RAISE EXCEPTION 'Snapshot table % holds undo data up to block %, and the tracked table has a column change that the target cannot follow. Columns that the tracked table lost: %. New columns: %. New columns with the name of an old column: %. A rename gives this, or a removal and an addition before one start. If you renamed a column, rename it in the snapshot table too. Otherwise, drop the lost and the replaced columns from the snapshot table. A logical restore of the database (pg_dump) changes the attnum of a column but replaces no column: then clear the comment of each of these snapshot columns. As an alternative, delete all rows of the snapshot table: a fork then cannot undo the writes of these blocks.',
                  snapshot, undo_block, coalesce(removed_columns, '{}'), coalesce(missing_columns, '{}'), coalesce(replaced_columns, '{}')
                  USING ERRCODE = 'E2111';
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
          snapshot := to_regclass('"items__snapshots"');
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
          null_cases, '___sqd__block_number', snapshot, own_before_images, null_filter
        ) INTO null_columns, null_block;

        IF null_block IS NOT NULL THEN
          RAISE EXCEPTION 'Snapshot table % holds before-images with no value for the NOT NULL columns %, up to block %. A rollback cannot restore these rows. Remove NOT NULL from these columns, and set it again when block % is final.',
            snapshot, null_columns, null_block, null_block
            USING ERRCODE = 'E2110';
        END IF;
      END
      $sqd$;


      CREATE OR REPLACE FUNCTION maybe_snapshot_items() RETURNS trigger AS $sqd$
      #variable_conflict use_column
      DECLARE
        snapshot_enabled BOOLEAN := COALESCE(NULLIF(current_setting('sqd.snapshot_enabled', true), '')::boolean, false);
        block_num BIGINT := COALESCE(NULLIF(current_setting('sqd.snapshot_block_number', true), '')::BIGINT, -1);
        pipe_id TEXT := COALESCE(current_setting('sqd.snapshot_pipe_id', true), '');
      BEGIN
         IF snapshot_enabled = true THEN
           IF TG_OP = 'INSERT' THEN
              -- No prior value exists; record the key under 'INSERT' so undo drops the row.
              INSERT INTO "items__snapshots" ("item_id", "item_value", "___sqd__block_number", "___sqd__operation", "___sqd__pipe_id")
              VALUES (NEW."item_id", NEW."item_value", block_num, 'INSERT', pipe_id)
              ON CONFLICT ("___sqd__pipe_id","___sqd__block_number","item_id") DO NOTHING;
           ELSE
              -- UPDATE/DELETE: keep the before-image (OLD) so undo restores the pre-change row.
              -- DO NOTHING preserves the earliest before-image when a row changes twice in one block.
              INSERT INTO "items__snapshots" ("item_id", "item_value", "___sqd__block_number", "___sqd__operation", "___sqd__pipe_id")
              VALUES (OLD."item_id", OLD."item_value", block_num, TG_OP, pipe_id)
              ON CONFLICT ("___sqd__pipe_id","___sqd__block_number","item_id") DO NOTHING;
           END IF;
         END IF;

         IF TG_OP = 'DELETE' THEN
           RETURN OLD;
         END IF;

         RETURN NEW;
      END;
      $sqd$ LANGUAGE plpgsql;

      DROP TRIGGER IF EXISTS items_snapshot_trigger ON "items";

      CREATE TRIGGER items_snapshot_trigger
      AFTER INSERT OR UPDATE OR DELETE ON "items"
      FOR EACH ROW EXECUTE FUNCTION maybe_snapshot_items();
      "
    `)
  })
})

describe('set-up checks', () => {
  const items = pgTable('items', {
    id: integer('id').primaryKey(),
    value: integer('value').notNull(),
  })

  const plan = buildSnapshotPlan(items, resolver())

  it('count each row as undo data when the finalized block is not known', () => {
    expect(generateTriggerSQL(plan, 'pipe-a')).toContain(`live_rows text := '(true OR `)
  })

  it('count the own rows above the finalized block and all rows of other pipes', () => {
    expect(generateTriggerSQL(plan, 'pipe-a', 100)).toContain(
      `live_rows text := '("___sqd__block_number" > 100 OR NOT "___sqd__pipe_id" IN (''pipe-a'', ''''))';`,
    )
  })

  it('lock each tracked table in one statement', () => {
    const other = buildSnapshotPlan(pgTable('other', { id: integer('id').primaryKey() }), resolver())

    expect(generateTrackedLockSQL([plan, other])).toBe('LOCK TABLE "items", "other" IN ACCESS EXCLUSIVE MODE;')
  })
})

describe('a pgSchema table', () => {
  const app = pgSchema('app')
  const items = app.table('items', {
    id: integer('id').primaryKey(),
    value: integer('value').notNull(),
  })

  const plan = buildSnapshotPlan(items, resolver())

  it('gets its schema on each name of the set-up', () => {
    const setup = generateTriggerSQL(plan, 'pipe-a')

    expect(generateTrackedLockSQL([plan])).toBe('LOCK TABLE "app"."items" IN ACCESS EXCLUSIVE MODE;')
    expect(setup).toContain(`tracked regclass := to_regclass('"app"."items"')`)
    expect(setup).toContain(`snapshot regclass := to_regclass('"app"."items__snapshots"')`)
    expect(setup).toContain('CREATE TABLE "app"."items__snapshots" (')
    expect(setup).toContain('CREATE OR REPLACE FUNCTION "app".maybe_snapshot_items() RETURNS trigger')
    expect(setup).toContain('INSERT INTO "app"."items__snapshots" (')
    expect(setup).toContain('DROP TRIGGER IF EXISTS items_snapshot_trigger ON "app"."items";')
    expect(setup).toContain('FOR EACH ROW EXECUTE FUNCTION "app".maybe_snapshot_items();')
  })

  it('gets its schema on each name of a rollback', () => {
    const rollback = [generateForkDeleteSQL(plan, 'pipe-a', 1), generateForkRestoreSQL(plan, 'pipe-a', 1)].join('\n')

    expect(rollback).toContain('DELETE FROM "app"."items" t')
    expect(rollback).toContain('INSERT INTO "app"."items" ("id", "value")')
    expect(rollback).toContain('FROM "app"."items__snapshots"')
    expect(rollback).not.toContain('FROM "items__snapshots"')
  })

  it('keeps its place in the delete order next to a table with the same name', () => {
    const publicItems = pgTable('items', { id: integer('id').primaryKey() })
    const details = app.table('details', {
      id: integer('id').primaryKey(),
      itemId: integer('item_id').references(() => items.id),
    })

    const ordered = orderTablesForDelete([items, publicItems, details])

    expect(new Set(ordered)).toEqual(new Set([items, publicItems, details]))
    expect(ordered.indexOf(details)).toBeLessThan(ordered.indexOf(items))
  })
})

describe('asSetupRefusal', () => {
  // Drizzle puts the driver error into `cause`.
  const failedQuery = (sqlState: string) => {
    const driverError = Object.assign(new Error('the text that Postgres raised'), { code: sqlState })

    return new Error('Failed query: DO $sqd$ ...', { cause: driverError })
  }

  it.for([
    POSTGRES_ERROR_CODES.SNAPSHOT_KEY_MISMATCH,
    POSTGRES_ERROR_CODES.SNAPSHOT_VALUE_MISSING,
    POSTGRES_ERROR_CODES.SNAPSHOT_COLUMN_AMBIGUOUS,
    POSTGRES_ERROR_CODES.SNAPSHOT_TABLE_CONFLICT,
    POSTGRES_ERROR_CODES.SNAPSHOT_SCHEMA_STALE,
  ])('gives SQLSTATE %s its code and the raised text', (code) => {
    const error = failedQuery(code)
    const refusal = asSetupRefusal(error)

    expect(refusal).toBeInstanceOf(PostgresTargetError)
    expect(refusal).toMatchObject({ code, cause: error })
    expect(refusal?.message).toMatch(/^the text that Postgres raised\n/)
  })

  it('leaves each other error as it is', () => {
    expect(asSetupRefusal(failedQuery('42P01'))).toBeUndefined()
    expect(asSetupRefusal('not an error')).toBeUndefined()
  })
})

describe('fork statements', () => {
  const items = pgTable('items', {
    itemId: integer().primaryKey(),
    itemValue: integer().notNull(),
  })

  it('drops rows whose earliest snapshot above the fork is an INSERT', () => {
    expect(generateForkDeleteSQL(buildSnapshotPlan(items, resolver('snake_case')), 'pipe-a', 7)).toMatchInlineSnapshot(`
      "
      DELETE FROM "items" t
      USING (
        SELECT DISTINCT ON ("item_id") "item_id", "___sqd__operation"
        FROM "items__snapshots"
        WHERE "___sqd__pipe_id" IN ('pipe-a', '') AND "___sqd__block_number" > 7
        ORDER BY "item_id", "___sqd__block_number" ASC
      ) s
      WHERE s."___sqd__operation" = 'INSERT' AND t."item_id" = s."item_id";"
    `)
  })

  it('restores before-images without routing values through the ORM', () => {
    expect(
      generateForkRestoreSQL(buildSnapshotPlan(items, resolver('snake_case')), 'pipe-a', 7),
    ).toMatchInlineSnapshot(`
      "
      INSERT INTO "items" ("item_id", "item_value")
      SELECT "item_id", "item_value"
      FROM (
        SELECT DISTINCT ON ("item_id") *
        FROM "items__snapshots"
        WHERE "___sqd__pipe_id" IN ('pipe-a', '') AND "___sqd__block_number" > 7
        ORDER BY "item_id", "___sqd__block_number" ASC
      ) s
      WHERE s."___sqd__operation" <> 'INSERT'
      ON CONFLICT ("item_id") DO UPDATE SET "item_value" = EXCLUDED."item_value";"
    `)
  })

  // Postgres derives the value itself and rejects an explicit write in both clauses.
  it('leaves a stored generated column out of the restore entirely', () => {
    const gen = pgTable('gen', {
      id: integer('id').primaryKey(),
      amount: integer('amount').notNull(),
      doubled: integer('doubled').generatedAlwaysAs(sql`"amount" * 2`),
    })

    const sql_ = generateForkRestoreSQL(buildSnapshotPlan(gen, resolver()), 'pipe-a', 1)

    expect(sql_).not.toContain('doubled')
    expect(sql_).toContain('INSERT INTO "gen" ("id", "amount")')
    expect(sql_).toContain('ON CONFLICT ("id") DO UPDATE SET "amount" = EXCLUDED."amount"')
  })

  it('claims a GENERATED ALWAYS AS IDENTITY key with OVERRIDING SYSTEM VALUE', () => {
    const ident = pgTable('ident', {
      id: integer('id').generatedAlwaysAsIdentity().primaryKey(),
      amount: integer('amount').notNull(),
    })

    expect(generateForkRestoreSQL(buildSnapshotPlan(ident, resolver()), 'pipe-a', 1)).toContain(
      'INSERT INTO "ident" ("id", "amount") OVERRIDING SYSTEM VALUE',
    )
  })

  // An all-key table has nothing to overwrite, and an empty SET list is not valid SQL.
  it('falls back to DO NOTHING when every column is part of the primary key', () => {
    const edges = pgTable('edges', { from: text().notNull(), to: text().notNull() }, (t) => [
      primaryKey({ columns: [t.from, t.to] }),
    ])

    expect(generateForkRestoreSQL(buildSnapshotPlan(edges, resolver()), 'pipe-a', 1)).toContain(
      'ON CONFLICT ("from", "to") DO NOTHING',
    )
  })
})
