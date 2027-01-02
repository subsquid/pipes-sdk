<!--
  Single source of truth for @subsquid/pipes error codes.

  Every SDK error ends its message with
  `See: https://docs.sqd.dev/en/sdk/pipes-sdk/errors/<code>`.
  The docs site imports THIS file and serves it at /en/sdk/pipes-sdk/errors,
  routing /en/sdk/pipes-sdk/errors/<code> to the matching section anchor below.

  Keep in sync with the code the messages come from:
    - packages/pipes/src/core/errors.ts                          (E0xxx, E1xxx, E3xxx)
    - packages/pipes/src/targets/clickhouse/errors.ts            (E20xx)
    - packages/pipes/src/targets/drizzle/node-postgres/errors.ts (E21xx)
    - packages/pipes/src/targets/bigquery/errors.ts              (E22xx)
    - packages/pipes/src/targets/parquet/errors.ts               (E23xx)
    - packages/pipes/src/targets/pubsub/errors.ts                (E24xx)
-->

# Error reference

Every error `@subsquid/pipes` raises carries a stable code and ends its message with a link back to
this page:

```
Pipe requires a non-empty id: targets persist progress under it.
...
See: https://docs.sqd.dev/en/sdk/pipes-sdk/errors/E0001
```

Match on the code (or the `instanceof` class), not the message text — messages may be reworded, codes
are stable. Codes are grouped by where they originate:

| Prefix  | Area                                      |
| ------- | ----------------------------------------- |
| `E0xxx` | Source / pipe configuration               |
| `E1xxx` | Fork handling & rollback, portal contract |
| `E20xx` | ClickHouse target                         |
| `E21xx` | Postgres (Drizzle) target                 |
| `E22xx` | BigQuery target                           |
| `E23xx` | Parquet target                            |
| `E24xx` | Google PubSub target                      |
| `E3xxx` | Graceful shutdown                         |

---

## Pipe configuration

### E0001 · Pipe requires a unique id

A pipe was created with an empty or blank `id`, or a target was driven directly without either a
source id or an explicit cursor id. Targets persist their resume cursor under that key, so a missing
key would let two pipes silently overwrite each other's progress.

**Fix** — set a stable, globally unique, non-empty source `id`, or configure the target's explicit
cursor id when driving it directly:

```ts
evmPortalStream({ id: 'eth-transfers', portal: '...', outputs })
```

### E0002 · Invalid block range

A `range` (on the stream or a decoder) is misconfigured — an inverted range (`from` after `to`), a
bound that is not a block number (a word, a fraction, a negative number, `NaN`), an invalid date or
`Date` object, or a date after the newest block of the dataset. A resumed pipe also fails when its
range starts above the block after its saved cursor, for example after a fork moved the cursor back:
it would skip blocks. The message names the exact problem.

**Fix** — ensure `from ≤ to` and use a resolvable bound: `'latest'`, a block number (`'12,000,000'`),
an ISO date (`'2024-01-01'`), or a `Date`.

For a resumed pipe, keep `from` fixed, at the first block the pipe ever needs. Do not set `from` from
the saved cursor: the pipe continues from the cursor by itself, also after a fork. `'latest'` is also
safe, but it only sets the start of the first run; it never skips blocks on a resumed pipe. To skip
blocks on purpose, reset the pipe state or use a new pipe `id`. Gaps between configured ranges stay
allowed.

### E0003 · Unusable instruction set

A `solanaInstructionDecoder` was built with instructions it can't decode soundly: an instruction that
is not one of its `program`'s instructions, a `program` with an empty address, an instruction with no
discriminator or with more than one, discriminators of mixed widths across the decoder
(`d1`/`d2`/`d4`/`d8`), or two instructions sharing a discriminator. A decoder covers a single program
— its address, its own instructions, one width, distinct discriminators — because Anchor
discriminators are program-independent: a discriminator alone does not say which program an
instruction came from.

**Fix** — pass the program's typegen module as `program` and take every entry from
`program.instructions`. Give each instruction exactly one discriminator, keep a single width per
decoder, and give every other program its own `solanaInstructionDecoder()`. If the mixed widths really
do belong to one program — an ABI whose extension instructions carry a wider discriminator than its
base ones — split it by width instead: one decoder per width, the same `program`.

**Wrong** — an instruction of another program. TypeScript rejects it when the two instructions differ
in type, and the decoder refuses it at start in any case:

```ts
solanaInstructionDecoder({
  range: { from: 'latest' },
  program: jupiter,
  instructions: {
    jupSwap: jupiter.instructions.swap,
    rayDeposit: raydium.instructions.deposit, // not one of jupiter.instructions → E0003
  },
})
```

With the deprecated `programId: [jupiter.programId, raydium.programId]` in place of `program`, the
decoder checks only the discriminators: this example starts, and Raydium's on-chain `swap`, whose
discriminator Anchor derives from `sha256("global:swap")` just as Jupiter's, decodes under `jupSwap`
with Jupiter's codec and account layout.

**Right** — one decoder per program:

```ts
const jup = solanaInstructionDecoder({
  range: { from: 'latest' },
  program: jupiter,
  instructions: { swap: jupiter.instructions.swap },
})

const ray = solanaInstructionDecoder({
  range: { from: 'latest' },
  program: raydium,
  instructions: { swap: raydium.instructions.swap },
})
```

Token and Token-2022 are two programs as well, each with its own typegen module and decoder. A second
deployment of the same program replaces the address in a copy of the module:
`program: { ...jupiter, programId: JUPITER_SECOND_DEPLOYMENT }`.

### E0004 · Two event entries can match the same log

An `evmEventDecoder` declares two entries that can match one log: the same `topic0` and the same number
of topics, and no indexed parameter that both entries filter on value lists with no value in common. A
log goes to one entry only, so the other would silently miss it.

Two entries for one event are fine when their filters on one parameter share no value, such as
`{ from: ALICE }` and `{ from: BOB }`. So are entries that share `topic0` but not the topic count, such as
ERC-20 and ERC-721 `Transfer`.

**Fix** — put each overlapping filter in its own `evmEventDecoder()`. Every output then receives all the
logs its filter matches, so a log that fits both filters appears in both outputs.

**Wrong** — a transfer from Alice to Bob matches both entries:

```ts
evmEventDecoder({
  range: { from: 'latest' },
  events: {
    fromAlice: { event: erc20.events.Transfer, params: { from: ALICE } },
    toBob: { event: erc20.events.Transfer, params: { to: BOB } }, // → E0004
  },
})
```

**Right** — one decoder per filter:

```ts
evmPortalStream({
  id: 'transfers',
  portal: '...',
  outputs: {
    fromAlice: evmEventDecoder({
      range: { from: 'latest' },
      events: { transfers: { event: erc20.events.Transfer, params: { from: ALICE } } },
    }),
    toBob: evmEventDecoder({
      range: { from: 'latest' },
      events: { transfers: { event: erc20.events.Transfer, params: { to: BOB } } },
    }),
  },
})
```

### E0005 · Invalid shutdown option

The `shutdown` option of `pipeTo` is not a function, an options object or `false`, its `timeout`
is not a positive duration, or `onShutdown` is not a function. `pipeTo` rejects before the pipe starts.
Null and undefined use the default shutdown settings.

**Fix** — pass a duration with a unit. A number of milliseconds is refused:

```ts
await stream.pipeTo(target, { shutdown: { timeout: '60s' } }) // also '1m', '2m 30s', '500ms'
```

---

### E0006 · Factory store does not hold the needed events

A pipe with a `contractFactory` resumes from a saved cursor, but the factory store does not hold the
factory events up to that cursor. The store was lost, replaced or moved, while the target kept its
cursor. For example, a Docker container and `pnpm dev` keep different store files but share one target.
The pipe stops, because it would drop the events of the child contracts created in the missing blocks.
The message names the blocks that the store holds and the blocks that the pipe needs.

**Fix** — restore the factory store from a backup. If you have no backup, index again from the start of
the range. A reset of the cursor alone is not sufficient: the pipe writes the old rows again, and the
target then holds each row two times.

1. Stop all processes of the pipe.
2. If a range of the pipe starts at `'latest'`, set its `from` to a fixed first block, such as the block of
   the factory deployment. From `'latest'`, a new run starts at the new head and skips the blocks before it.
3. Delete the rows that the pipe wrote. If only this pipe writes to a table, empty the table:

   ```sql
   TRUNCATE TABLE my_table; -- ClickHouse and Postgres
   ```

4. Delete the saved cursor of the pipe. By default, it is the row of the pipe id (the message names it)
   in the `sync` table. If you set the cursor id or table, use these values: `settings.id`,
   `settings.table` and `settings.database` for ClickHouse, `settings.state.id`, `settings.state.table`
   and `settings.state.schema` for Postgres.

   ```sql
   DELETE FROM sync WHERE id = 'my-pipe'; -- ClickHouse and Postgres
   ```

5. Delete the factory store. For `contractFactorySqliteStore`, delete the file at its `path`, and the
   `-wal` and `-shm` files next to it. If other pipes use the same store, do not delete it: they lose
   their child contracts too.
6. Start the pipe.

---

## Fork handling

Raised while unwinding a chain reorganization (fork), or when the portal sends data the pipe cannot
use. Targets that read the hot stream — ClickHouse, Postgres, BigQuery — handle forks themselves, so
E1001 and E1003 mostly surface in **custom** targets. The finalized-only targets (Parquet, memory) read
`/finalized-stream`, where a fork cannot occur; they raise E1005 instead if one is reported anyway.
E1006–E1008 guard the blocks of every stream, forks or not. E1002 and E1005–E1007 mean the portal broke
its contract: report them against the portal.

### E1001 · Target does not support fork handling

A fork was detected, but the target does not implement `resolveFork()`.

**Fix** — implement `resolveFork(canonicalBlocks)` on the target. It must remove rows above the fork
point and return the cursor to resume from. A target that commits only finalized data should instead
set `requiresFinalizedStream: true`, which puts it on a stream no fork can reach.

### E1002 · Fork with no canonical blocks

The portal answered a request with a fork (HTTP 409) but sent no canonical blocks (`previousBlocks`),
so the pipe cannot find the block to roll back to. The pipe stopped without rolling anything back.
The message quotes the portal's own error text when the answer has one.

**Fix** — none in user code; please
[report it](https://github.com/subsquid-labs/pipes-sdk/issues) against the portal. A restart resumes
from the target's persisted cursor.

### E1003 · resolveFork() returned no cursor

The target's `resolveFork()` returned nothing instead of a cursor. A built-in target returns nothing
in two cases: none of the blocks it retained is on the canonical chain, or the fork reaches below the
finalized block. Finalized data is never rolled back, so the pipe stops instead.

**Fix** — in a custom target, return the cursor to resume from after rolling back. With a built-in
target, the fork is deeper than the target's retained history or reaches finalized blocks:
[report it](https://github.com/subsquid-labs/pipes-sdk/issues), then index again from a block below
the fork.

### E1005 · Fork reported on the finalized stream

The pipe reads `/finalized-stream`, where every delivered block is already final, and the portal
answered a request with a fork. The target commits only finalized data and has no rollback path by
design, so the pipe stopped without changing anything it had already written.

**Fix** — [report it](https://github.com/subsquid-labs/pipes-sdk/issues) against the portal. To
restart, rewind (or clear) the target's persisted cursor to a block the portal still considers
canonical — for the Parquet target that is the `_sqd_parquet_state.<pipe-id>.json` file in its
output directory.

### E1006 · Portal delivered a block out of order

The portal delivered a block the request does not allow: one at or below a block it already delivered
(a duplicate or an out-of-order block), one below the requested start, or one above the requested end.
The message names the block and which of the three it is. Written as it came, the block would duplicate
rows or store them out of order, so the pipe stops before the block reaches any transformer or target.
Blocks with no matching data are skipped, so a gap between block numbers is not this error.

**Fix** — none in user code; please
[report it](https://github.com/subsquid-labs/pipes-sdk/issues) against the portal. A restart resumes
from the target's persisted cursor.

### E1007 · Malformed portal response

A stream response holds a line the pipe cannot read as a block: a line that is not valid JSON, or a
block without a number. The pipe also raises this when a response ends inside a block twice in a row
at the same block; after the first such cut, it requests the response again from that block. The
message names the block that was due and shows the start of the line. The pipe stops before the line
reaches any transformer or target.

**Fix** — none in user code; please
[report it](https://github.com/subsquid-labs/pipes-sdk/issues) against the portal. A restart resumes
from the target's persisted cursor.

### E1008 · Block does not match the selected fields

A block from the portal has a value that the schema of the selected fields does not allow, for example
a string where the block timestamp must be a number. The message names the block and the path of the
field (`/header/timestamp`). The pipe stops before the block reaches any output or target.

On an EVM stream, the message names each field of the block that does not match, and one schema rule
for all the values that a rule can accept. If no rule accepts a value, the list stops at that field, because the SDK cannot
check the fields after it. The message then says that the block can stop the pipe again.

Some datasets have such values. On Arbitrum One, Cronos, Etherlink, Hedera, Mantle, Metis, and the OP
Stack chains OP Mainnet, Unichain, Ink and Soneium with their testnets, the stream relaxes the
affected fields by itself, so you need no option. `evmSchemaDatasets` lists these datasets, and
`evmSchemas` has their rules.

**Fix** — if the chain really has this value, relax the field with the `schema` option of
`evmPortalStream` or `evmStream`. Copy the rule from the message:

```ts
evmPortalStream({
  id: 'my-chain-transactions',
  portal: 'https://portal.sqd.dev/datasets/my-chain',
  outputs,
  schema: { transaction: { effectiveGasPrice: { optional: true } } },
})
```

- `{ optional: true }` accepts `null` or a missing value. The field is optional in the block type.
- `{ decimal: true }` accepts a decimal string such as `"1"` in a `bigint` field.

When the stream already has a `schema`, the message shows only the rules for the fields. Merge them
into your rules, and keep the flags that the fields already have.

On a dataset with built-in rules, the `schema` option adds to them. A flag that you set wins, also
`false`, and the other built-in rules stay. For example,
`schema: { transaction: { type: { optional: false } } }` on Mantle keeps `effectiveGasPrice` relaxed.

The built-in rules apply to a portal URL that names the dataset, such as
`'https://portal.sqd.dev/datasets/mantle-mainnet'`. When the URL is a literal string, the block
type follows the rules of its dataset. When the URL is in a variable, the block type shows the
fields that any built-in rule relaxes as optional. To keep these fields strict, set their flags to
`false` in `schema`, or give the URL a literal type.

A client, an RPC or a custom source, and a portal URL without the dataset name, such as a proxy
URL, get no built-in rules. Set `schema: evmSchemas.mantle` for such a source on Mantle.

Declare rules in a variable with `as const satisfies EvmSchemaRules`. With the annotation
`: EvmSchemaRules`, the type can relax any field, and the call does not compile.

The stream rejects a section other than `block`, `log` or `transaction`, a rule that is not an
object, an unknown flag, and a flag that is not `true` or `false`, when it is created.

Otherwise, please [report it](https://github.com/subsquid-labs/pipes-sdk/issues) with the block
number and the field. Either the portal sent a wrong value, or the SDK schema rejects a value the
chain really has.

---

## ClickHouse target

### E2001 · Invalid `maxRows`

The `maxRows` batching option is not a positive number.

**Fix** — set `maxRows` to a value greater than 0 (or omit it for the default).

### E2002 · Unparseable table name

A table identifier could not be parsed as `table` or `database.table`.

**Fix** — pass `table` or `database.table`; quote identifiers that themselves contain dots.

### E2003 · Cannot roll back a Distributed table

Rollback targeted a `Distributed` table. Multi-shard rollback is not supported.

**Fix** — point the rollback at the underlying local table instead.

### E2004 · Rollback engine collapses on the wrong column

The table's collapsing engine collapses on a column other than `sign`. Rollback inserts cancel rows
with `sign = -1`, so the collapse column must be named `sign`.

**Fix** — rename the collapse column to `sign`.

### E2005 · Rollback table has no `sign` column

The table has no `sign` column, so cancel-row rollback cannot work.

**Fix** — add a `sign` column and use a `CollapsingMergeTree`-family engine for tables you roll back.

### E2006 · Invalid rollback index column

The column passed to `ensureRollbackIndex` or `removeRowsAfter` is not a plain identifier.

**Fix** — pass a plain identifier (letters, digits, underscores; no spaces or expressions).

### E2007 · Chain fork with no rollback handler

A chain fork was detected, but the ClickHouse target has no `onRollback` handler, so the rows
written above the fork point cannot be removed. Returning a rewound cursor without removing them
would leave diverged data, so the target refuses instead. On the hot stream a startup warning
announces this risk before a fork ever arrives.

**Fix** — configure `onRollback` on the ClickHouse target. The typical implementation is
`store.removeRowsAfter(safeCursor, { tables })`. A pipe reading `/finalized-stream` never forks
and does not need one.

### E2008 · Rollback table does not exist

A rollback (`removeRowsAfter` in `onRollback`) named a table that does not exist in the database, so
its rows cannot be removed.

**Fix** — check the table names `onRollback` passes, and that the table is created in the database
the client uses (or qualify it as `database.table`).

### E2009 · SQL file statement failed

A statement from a file that `store.executeFiles(dir)` runs failed. The message names the file, quotes
ClickHouse's error and shows the statement; the original error is the `cause`. Statements before it in
the same run were already executed.

**Fix** — correct the statement in the named file. Write statements that can run again
(`CREATE TABLE IF NOT EXISTS`), because a restart executes the files from the start.

### E2010 · Rollback table metadata unavailable

Rollback cannot determine the table engine and columns from `system.tables` and `system.columns`.
The target refuses to guess because the wrong cancel mechanism can duplicate or corrupt rows.

**Fix** — grant `SELECT` on `system.tables` and `system.columns`, then run the pipe again.

---

### E2011 · Persisted cursor state invalid

The target cannot interpret a stored cursor. Recovery stops before changing data.
Restore a valid checkpoint together with its corresponding data, or use a fresh
state and destination for a deliberate reindex.

### E2012 · Sync timestamps misread by ClickHouse 26.8+

The sync table holds cursor rows with timestamps far in the future. `@subsquid/pipes` versions up to
`1.0.0-beta.11` sent each timestamp as a number of milliseconds, and ClickHouse 26.8 and later read
such a number as seconds. A pipe cannot resume from these rows, so it stops at its start and changes
nothing.

**Fix** — stop every pipe that uses the id the message names, then run the two statements the message
gives. The first copies the newest rows of that id, as many as `maxRows` keeps, to the present time
and keeps their order. The second removes the misread rows. Start the pipe again: it resumes from the
newest row. When several pipe ids share the table, each pipe reports its own id and gives its own
statements.

## Postgres (Drizzle) target

### E2101 · Drizzle client missing

The `db` passed to `drizzleTarget` has no underlying client (`$client`).

**Fix** — pass a Drizzle instance created with a real driver, e.g. `drizzle(pool)`.

### E2102 · Invalid retention

`unfinalizedBlocksRetention` is not a positive integer.

**Fix** — set it to an integer greater than 0, or remove it to use the default of 1000 blocks.

### E2103 · Advisory lock not acquired

Another process is holding the PostgreSQL advisory lock for this state id.

**Fix** — ensure only one process writes to a given pipe `id` at a time.

### E2104 · Untracked table

A write targeted a table that isn't registered for rollback tracking.

**Fix** — include the table in the `tables` array passed to `drizzleTarget`.

### E2105 · Missing primary key

A snapshot trigger cannot be built for a tracked table without primary key columns.

**Fix** — declare a primary key on the tracked table.

### E2106 · Circular foreign keys

The tracked tables' foreign keys form a cycle, so no safe delete order can be determined.

**Fix** — break the foreign-key cycle among the tracked tables.

### E2107 · Column name unresolved

A column declared without an explicit database name (`integer()`) keeps its JS property key
until the Drizzle dialect's casing cache resolves the real one, and that lookup returned
nothing — so the snapshot trigger and rollback SQL cannot name the column.

**Fix** — name the column explicitly, e.g. `integer('item_id')`, or pass a `casing` option to
`drizzle(..., { casing: 'snake_case' })` so the dialect can resolve it.

---

### E2108 · Persisted cursor state invalid

The target cannot interpret a stored cursor. Recovery stops before changing data.
Restore a valid checkpoint together with its corresponding data, or use a fresh
state and destination for a deliberate reindex.

### E2109 · Snapshot table has a different primary key

The `<table>__snapshots` table of a tracked table has a different set of primary key columns than the
tracked table needs, and it holds undo data for unfinalized blocks. The target makes the snapshot
table again only when it holds no undo data, because that deletes the data. The pipe stops at its
start and changes nothing.

The undo data of each other pipe that writes the table also counts, for final blocks too. This includes
a pipe that does not run any more.

**Fix** — restore the previous primary key of the tracked table. As an alternative, delete all rows of
the snapshot table and start the pipe again. After the delete, a fork cannot undo the writes of the
unfinalized blocks.

### E2110 · Before-image has no value for a NOT NULL column

A before-image in the `<table>__snapshots` table holds `NULL` in a column that is `NOT NULL` in the
tracked table, so a rollback cannot restore that row. This occurs when a column gets `NOT NULL`
while the undo data of unfinalized blocks has no value for it: a new `NOT NULL` column on a table with
a deleted row, or `NOT NULL` set on a column that held `NULL`. The pipe stops at its start and changes
nothing.

**Fix** — remove `NOT NULL` from the columns that the message names, in the database and in the
Drizzle schema, and start the pipe. Set `NOT NULL` again when the block that the message names is
final.

### E2111 · Column change is ambiguous

The `<table>__snapshots` table holds undo data for unfinalized blocks, and the tracked table has a
column change that the target cannot follow: a new column together with a lost column, or a column that
was removed and added again with the same name before one start. Each snapshot column records the
`attnum` of its tracked column, so the target sees a column that came back under an old name. The pipe
stops at its start and changes nothing.

**Fix** — if you renamed the column, rename it in the snapshot table too:
`ALTER TABLE "<table>__snapshots" RENAME COLUMN "<old>" TO "<new>"`. Otherwise, drop each lost and each
replaced column from the snapshot table: `ALTER TABLE "<table>__snapshots" DROP COLUMN "<old>"`. Then
start the pipe again. As an alternative, delete all rows of the snapshot table. After the delete, a fork
cannot undo the writes of the unfinalized blocks.

A logical restore of the database (`pg_dump`) gives a column a new `attnum`, but it replaces no column.
After a restore, do not drop the snapshot columns that the message names: clear their comments, and
the target takes each one by its name again:
`COMMENT ON COLUMN "<table>__snapshots"."<column>" IS NULL`.

A snapshot table that an older SDK version made has no comments, so the target takes each of its
columns by its name. If a migration removed a column and added it again with the same name before the
first start after the SDK upgrade, drop that column from the snapshot table before that start.

The comment needs the owner of the snapshot table. When the pipe role only has `INSERT`, `UPDATE`,
`DELETE` and `SELECT` on it, the target cannot write the comments and also takes each column by its
name. Such a role also cannot change the snapshot table after a schema change. Before the next start
after a schema change:

1. Make the pipe role the owner of the snapshot table:
   `ALTER TABLE "<table>__snapshots" OWNER TO "<pipe role>"`.
2. If the migration removed a column and added it again with the same name, drop that column from
   the snapshot table.
3. Start the pipe. The target adds the column again, fills it, and writes the comments.

The first start on an SDK version that records the pipe of each undo record adds the column
`___sqd__pipe_id` to the snapshot table. This start also needs the owner of the snapshot table. If
several pipes write one table, upgrade all of them together.

### E2112 · Snapshot table name finds a different table

The name `<table>__snapshots` finds a table that is not a snapshot table. Postgres cuts a name at
63 bytes, so for a tracked table with a name of 63 bytes or more, the snapshot table name is the name
of the tracked table. The pipe stops at its start and changes nothing.

**Fix** — give the tracked table a shorter name. If a table of your own has the snapshot table name,
rename that table.

The snapshot table and the trigger function of a `pgSchema()` table are in the schema of that table. An
older SDK version put them in the first schema of the `search_path`. The first start after the SDK
upgrade moves that snapshot table, with its undo data, to the schema of the tracked table. For this, the
pipe role must own the snapshot table and have `CREATE` on that schema.

An old trigger does not tell which snapshot table it wrote, and two tables with the same name, in two
schemas, can share one. The pipe stops at its start and changes nothing when the target cannot be sure
which undo data is from which table:

- The old trigger of a second table calls the trigger function in the schema of the tracked table, or can
  write the snapshot table there.
- The snapshot table needs the move, but a second table with the same name still has a trigger from an
  older SDK version, or its trigger writes the same snapshot table.
- The snapshot table needs the move, but it is not in the schema of the old trigger function.
- The schema of the tracked table already has a snapshot table, the old trigger function is in another
  schema, and there is a second snapshot table with this name.

**Fix** — when the last blocks that the pipes of these tables wrote are final, drop the trigger that the
message names, from the table that the message names:
`DROP TRIGGER <table>_snapshot_trigger ON "<schema>"."<table>"`. Start the pipe of that table, and then
this pipe: each table gets its undo data in a snapshot table in its own schema. If the message then names
a different table, do the same for it. If several pipes write one table, upgrade all of them together.

### E2113 · Drizzle schema lacks a column of the snapshot table

The `<table>__snapshots` table has a column that the tracked table has, but the Drizzle schema of the
pipe does not. An older build of the pipe gives this, for example after a deploy is rolled back. A
trigger from this schema writes no value for the column, so a fork cannot undo a change of it, and a
start would drop the undo data of the column. The pipe stops at its start and changes nothing.

**Fix** — start the pipe with a Drizzle schema that has the columns that the message names. If you
removed them from the Drizzle schema on purpose, drop them from the snapshot table:
`ALTER TABLE "<table>__snapshots" DROP COLUMN "<column>"`. After that, a fork does not restore these
columns.

## BigQuery target

### E2201 · Cannot determine GCP project id

`bigqueryTarget` could not resolve a project id at construction.

**Fix** — pass `projectId` explicitly, or construct `new BigQuery({ projectId })` so
`client.bigquery.projectId` is set.

### E2202 · Partition column missing from schema

A tracked table's declared `schema` omits its block-number / partition column.

**Fix** — add the column to `tables[].schema` as `INT64 NOT NULL`. The target forces that type and
mode, but the column itself must be declared.

### E2203 · Partition column has the wrong type

The partition column is not `INT64`. `FLOAT64`/`NUMERIC` lose precision above 2^53 (Solana slot
numbers exceed this) and non-integer types break `RANGE_BUCKET` pruning, so reorg-cleanup `BETWEEN`
predicates become inexact.

**Fix** — type the partition column as `INT64`.

### E2204 · Partition column is nullable

The partition column is `NULLABLE`. Under SQL three-valued logic, rows with a `NULL` block number
never match the fork `DELETE` predicate and would linger forever.

**Fix** — make the column `REQUIRED` (`NOT NULL`).

### E2205 · Table is not range-partitioned

An existing live table is not range-partitioned on the declared column. A reorg `DELETE` without
partition pruning scans the whole table — unaffordable at scale.

**Fix** — recreate the table with `RANGE_BUCKET` partitioning on the column (the error prints
suggested DDL).

### E2206 · Unsupported field shape for auto-create

Auto-creation cannot emit DDL for `REPEATED` (array) or `RECORD`/`STRUCT` fields.

**Fix** — pre-create the table manually with the proper `ARRAY<...>` / `STRUCT<...>` column and
re-run; the target validates it without recreating.

### E2207 · Declared column missing from live table

A column declared in the schema does not exist in the live table.

**Fix** — add the column to the table, or drop it from the declared schema.

### E2208 · Column type or mode mismatch

A declared column's type or mode (`NULLABLE`/`REQUIRED`/`REPEATED`) differs from the live table.

**Fix** — align the declared schema with the live table, or migrate the table to match.

### E2209 · Write to an unregistered table

Data was written to a table that isn't listed in `tables[]`, so its rows can't be cleaned up on a
reorg.

**Fix** — add the table to `bigqueryTarget({ tables: [...] })`.

### E2210 · Internal schema-map mismatch

Internal invariant violation (schema map and allowlist disagree).

**Fix** — none; please [report it as a bug](https://github.com/subsquid-labs/pipes-sdk/issues).

### E2211 · Corrupt in-flight sync row

A sync row left in `IN_FLIGHT` state has missing or invalid `range_low`/`range_high` bounds.
Each bound must represent a non-negative safe integer; malformed strings, fractional or
negative values, and unsafe integers are rejected before recovery changes data.

**Fix** — manual intervention: inspect the sync table row for this pipe `id` and repair or clear the
in-flight state.

### E2212 · Orphaned tracked data

The sync table has no row for this pipe `id`, but tracked tables still hold data from a prior run.
Restarting from the initial cursor would re-process every block and duplicate every row, so the
target refuses to start.

**Fix** — if you deliberately reset the sync table, also `TRUNCATE`/drop the tracked tables it names.
If you're upgrading from a pre-`id`-keyed cursor, keep the old cursor by pinning
`settings: { state: { id: 'stream' } }`.

### E2213 · BigQuery rejected rows in AppendRows

`AppendRows` returned per-row errors (proto-schema mismatch, `NOT NULL` violation, value out of
range). The affected rows are **not** written.

**Fix** — compare the live table schema against the descriptor the writer uses and fix the offending
column or values.

---

### E2214 · Persisted cursor state invalid

The target cannot interpret a stored cursor. Recovery stops before changing data.
Restore a valid checkpoint together with its corresponding data, or use a fresh
state and destination for a deliberate reindex.

### E2215 · Row encoder returned a wrong number of rows

The `encodeRows` of a custom `rowEncoderFactory` encoder returned more or fewer encoded rows than it
received. The target stops before it sends the rows, and the cursor does not move.

**Fix** — return exactly one `Uint8Array` per input row, in the same order. Filter rows in `onData`,
not in the encoder.

### E2216 · Table schema changed between writes

One `BigQueryWriter` received two different schemas for the same table. The open write stream maps
columns by the first schema, so the second write is refused.

**Fix** — pass the same schema on every write, or create a new `BigQueryWriter` for the new schema.

## Parquet target

### E2301 · No tables declared

`parquetTarget` was given an empty `tables` list — nothing to write.

**Fix** — declare at least one table in `parquetTarget({ tables: [...] })`.

### E2302 · Duplicate table name

Two declared tables share a name.

**Fix** — make each table name unique.

### E2303 · Empty schema

A table declared no columns.

**Fix** — declare at least one column.

### E2304 · Block-number column missing

A table's schema omits the block-number column.

**Fix** — add it as an integer column (`INT64`), or set `blockNumberColumn` to the column that
carries the block number.

### E2305 · Block-number column has the wrong type

The block-number column is not an integer type.

**Fix** — declare it `INT64` (or `INT32`).

### E2306 · Unsupported compression codec

A column declared a compression codec the target doesn't support.

**Fix** — use one of the supported codecs (the message lists them).

### E2307 · Unsupported column type

A column declared a type the target doesn't support.

**Fix** — use a supported leaf type, or `LIST` / `STRUCT` (the message lists the supported set).

### E2308 · Write to an unregistered table

Data was written to a table that isn't declared in `tables[]`.

**Fix** — add the table to `parquetTarget({ tables: [...] })`.

### E2309 · File collision

`publish()` would overwrite an existing Parquet file for a block range — a sign of overlapping
segments or a dirty output directory.

**Fix** — write to a clean output directory and don't point two writers at the same one.

### E2310 · Corrupt state file

The persisted state file exists but could not be parsed.

**Fix** — inspect or remove the state file to recover.

### E2311 · Block-number column is optional

The block-number column is declared `optional`, but every row must be attributable to a block for
file-range reasoning and crash recovery. Null or missing values are rejected before append.

**Fix** — declare the block-number column required (remove `optional`).

### E2312 · Invalid block-number value

A row's block-number column held a missing or non-finite value.

**Fix** — ensure every row carries a finite integer block number.

### E2313 · Row value does not match column type

A dev-mode value check failed: a required value was null, a `STRUCT` column got a non-object, a
`LIST` column got a non-array, or a leaf value didn't match its declared type.

**Fix** — correct the row so it matches the declared schema.

### E2314 · Crash recovery could not delete an over-cursor file

After a crash, a Parquet file whose blocks exceed the committed cursor could not be deleted; leaving
it would duplicate data on resume.

**Fix** — clear the filesystem error (permissions, locks) and remove the file so recovery can finish.

### E2315 · Invalid nested schema

A nested column declaration is malformed — an empty `STRUCT`, a `LIST` without `element`, a
non-object column declaration, or nesting too deep (possibly cyclic).

**Fix** — a `STRUCT` needs at least one field and a `LIST` needs an `element`; correct the
declaration.

### E2316 · Invalid segment coverage range

Files are named `<from>-<to>.parquet` for the block window they cover, and a segment was about to be
named for a range that could not be formed — inverted (`from` above `to`), or with no coverage start
recorded for the table. This is an internal invariant; it should not be reachable from user code.

**Fix** — not user-serviceable. Please report it with the surrounding logs.

### E2317 · State file disagrees with the data files

The data files were written by a run that committed further than the state file records — typically a
restored older state file, or a cursor rewound by hand. A published `<from>-<to>.parquet` file
straddles the committed cursor (`from <= cursor < to`) *and* does not start where the persisted
coverage says that table was next due to publish from. Such a file holds committed data (blocks at or
below the cursor) that a resume would never re-fetch, so deleting it as an incomplete-checkpoint
remnant would lose data. The refusal happens **before** anything is deleted or published, so the data
files are intact.

A straddling file whose `from` *does* match the table's persisted coverage start is not this error:
that is the file an interrupted checkpoint was publishing, and a sparse table's stretched file
straddles the cursor as a matter of course. It is deleted and re-derived like any other remnant.

**Fix** — restore the state file that matches the data files, or delete both the state file and the
affected table directories to re-index that range from scratch.

**Upgrading from a version that kept no coverage record**: if the previous version's last run
crashed, its checkpoint remnant can itself straddle the cursor (a row keyed below the cursor puts a
row-min/max name's `from` at or below it), and with no coverage to explain the straddle this error
fires on the first post-upgrade start. That remnant is an ordinary incomplete-checkpoint leftover:
deleting just that file and restarting is enough — recovery re-fetches and regenerates it. To avoid
the manual step entirely, restart the pipe once on the old version (letting its own recovery run)
before upgrading.

A related condition is *not* fatal: if the persisted coverage for a table starts ahead of the
furthest block a file could consistently cover from for the resume cursor, it is clamped back to
that block and logged as a warning. The usual cause is an edit to the configured query ranges
(a gap the recorded start referred to no longer exists), and clamping keeps the blocks after the
cursor claimed by a file.

### E2320 · Engine output is not a Parquet file

A segment writer engine (`settings.engine`) finished a segment file that fails the Parquet
envelope check. The refusal names which condition failed:

- the file is smaller than any valid Parquet file (12 bytes);
- it does not start **and** end with the `PAR1` magic bytes;
- its footer length field — the little-endian uint32 immediately before the trailing magic —
  claims a footer that cannot fit inside the file (this is what rejects arbitrary bytes merely
  wrapped in `PAR1`);
- or the file could not be opened or read at all during verification.

The target refuses to publish at the checkpoint, before the file gets a published name, so
downstream readers never see it and the run is fully recoverable (the cursor never advanced
past the affected rows). This is an envelope check, not a decode: a structurally valid Parquet
file with wrong contents is beyond it.

**Fix** — the engine implementation is broken: it must write a complete Parquet file (including
the footer) to the temp path it was given before resolving `finish()`. The built-in
`parquetjsEngine` cannot produce this error.

### E2321 · Output directory belongs to another pipe

A Parquet output directory belongs to one pipe. Data files carry no pipe id, so crash recovery
cannot tell another pipe's files from its own: it would delete that pipe's temp files and its
published files above this pipe's cursor. At startup, before it touches any file, the target refuses
a directory that holds a state file under a key other than its own — `_sqd_parquet_state.<other>.json`
or the id-less `_sqd_parquet_state.json`. The message names the files it found and the one this pipe
expects.

**Fix** — give each pipe its own `dir`. To split a directory that two pipes already share, stop both
and move one pipe's state file and its table directories to a new directory; if both wrote the same
table, its files cannot be told apart, so re-index that pipe into its new directory instead. If the
state file is this pipe's own under an old key — the source `id` or `settings.id` changed, or the
state predates pipe ids — rename it to the name the message gives, and the pipe resumes from it.

### E2322 · Published data files with no state file

The output directory holds published `<from>-<to>.parquet` files, but this pipe's state file
`_sqd_parquet_state.<id>.json` is missing. The state file records which blocks were committed;
without it the target cannot tell committed data from leftovers, and starting over would write
the same blocks a second time. A crash cannot leave this shape: the target writes its state file
before it publishes its first file. So the state file was deleted, lost in a copy or restore, or the
files came from somewhere else. The target refuses at startup, before it touches any file. The
message names the first files it found.

**Fix** — restore the state file to resume. To re-index from the start instead, delete the table
directories along with any state file. If the previous run used an SDK version that did not write
its state file first and crashed before its first checkpoint completed, the files are that run's
leftovers: delete them and restart.

---

## Google PubSub target

PubSub is append-only: a published message cannot be read back, updated, or deleted. Most of the
codes below fire *before* anything is published, because after that there is nothing to take back.

### E2401 · Topic does not exist

A configured route names a topic that is missing from the project. The default `topicSetup:
'validate'` checks this once at start, before any data is accepted.

**Fix** — create the topic, or set `topicSetup: 'create'` (dev convenience; needs admin IAM).
`topicSetup: 'none'` skips topic administration entirely for least-privilege deployments.

### E2402 · Reserved attribute name

A user attribute collides with a reserved namespace: names starting with `_` belong to the target
(`_finalized`, `_uid`), names starting with `goog` to Google Cloud. The CDC fields `_id`, `_CHANGE_TYPE`, and
`_CHANGE_SEQUENCE_NUMBER` belong in the message body and are added by the target.

**Fix** — rename the attribute. Every unprefixed name is free, deliberately including common
business names like `id` and `op`.

### E2403 · Attribute budget exceeded

The message exceeds PubSub's per-message attribute limits: 100 attributes (99 for the user beside
`_finalized`, or 98 with `publish.uidAttribute`), 256 bytes per key, 1024 bytes per value. Non-string values are
refused here too — PubSub attributes are strings, and filters compare them as strings.

**Fix** — publish the value in the payload instead, or shorten it. Filter attributes should stay
short and low-cardinality.

### E2404 · Message too large

The encoded data exceeds PubSub's 10 MB message limit, or the data plus attributes, ordering
key, topic resource name, and protobuf framing exceeds the 10 MB publish-request limit.

**Fix** — split the row, shorten its attributes, or use a smaller route-level encoding.

### E2405 · Canonical codec cannot encode this value

The canonical codec met a value outside the protocol: an unsafe integer, `NaN`/`±Infinity`, a
`Map`/`Set`/`RegExp`/class instance, a function or symbol, an `undefined` inside an array, or an
invalid `Date`. The message names the exact path (`$.swap.amounts[1]`).

The codec is deliberately total rather than lenient: "same operation ⇒ same bytes" is a protocol
guarantee, and a silent coercion (an unsafe integer rounding, an `undefined` becoming `null`) would
break it invisibly.

**Fix** — pass a `bigint` or a string for large integers, a number for sub-second timestamps, and a
plain object/array for structures. A route-level `encode` receives the complete CDC row.

### E2406 · Canonical codec met a cycle

The payload references itself.

**Fix** — break the cycle.

### E2407 · Dataset reports no finalized head

The dataset never reports a finalized watermark, so the target cannot keep a rollback manifest —
and nothing it publishes could be compensated if the chain forked.

**Fix** — read the finalized stream, or set `assumeNoForks: true` to assert that this dataset
cannot fork. The absence of a watermark is not evidence that forks cannot happen, which is why the
assertion has to be explicit.

### E2408 · Fork reported under `assumeNoForks`

A chain fork arrived on a pipe that declared the dataset fork-free. Nothing was recorded to
compensate with, and the affected operations are already published.

**Fix** — remove `assumeNoForks`, and re-bootstrap the consumers of the affected topics.

### E2409 · Block has no hash

A fork-capable dataset delivered a block without a hash, and the route relies on generated ids.
Bare block numbers repeat after a fork, so the generated id would alias an orphaned row with a
canonical one.

**Fix** — supply a string `_id` in `MessageDraft.data`, set `MessageDraft.id`, or include block
hashes in the source data.

### E2410 · State file is locked

Another process holds the state file. Exactly one producer may own one: it is the authoritative
sequencer for every id it publishes, and a second writer would hand consumers change sequence
numbers they already hold.

**Fix** — run one instance per state path.

### E2411 · State schema version mismatch

The state file was written by a schema version of the target that this build cannot open. A
schema 3 file, written by `1.0.0-beta.4`, is migrated in place on first open and keeps its change
sequence. It is refused only while its outbox still holds signal operations, because signal routes
no longer exist. Other schema versions are not migrated.

**Fix** — for a schema 3 file with pending signal operations, let the SDK version that wrote it
drain the outbox, then upgrade. For any other version, run the SDK version that owns the state, or
start a fresh state and re-bootstrap the destination. A new state file is a new sequencer; see the
cold-start warning in the target's logs.

### E2412 · Ordering key while message ordering is disabled

A route set a per-draft `orderingKey`, but `publish.messageOrdering` is disabled.

**Fix** — set `publish.messageOrdering: true`, or drop the key. With ordering enabled, the topic
name is the default key and a draft can override it to create a separate ordered partition.

### E2413 · Materialized id moved

A materialized route changed how it resolves ids between `data._id`, `MessageDraft.id`, its
`deriveId` callback, and the generated fallback; or an existing id changed its topic, ordering key,
or filter attributes between revisions. Either change can leave an old row behind or make a
subscription filter stop receiving the row mid-life.

**Fix** — use one id source throughout a materialized route, and keep each row's resolved identity
and attributes stable for its whole lifetime.

### E2414 · Delete-free window route without an empty value

`windowTopic({ emptyWindows: 'upsert' })` was declared without `emptyValues`. The two go together: a
fork can orphan every revision of a window id, and the compensation for that has no row behind it —
the target must synthesize one, and only the route knows what an empty window looks like.

**Fix** — supply `emptyValues`. Without it the route would be delete-free in normal operation but
emit a `delete` on a fork, which is the worst of both: its consumers skipped tombstone retention on
the strength of the guarantee.

### E2415 · Draft without a usable block

A route produced an operation with no `block.number`. Every operation is attributed to its block —
that attribution is what makes fork compensation possible.

**Fix** — carry the row's block through `map`.

### E2416 · `publishFrom: 'latest'` cannot be resolved

The dataset reports neither a chain head nor a finalized head, so there is no head to go live at.

**Fix** — pass an explicit `publishFrom` block.

### E2417 · State file unavailable

The state file could not be opened. It is the producer's sequencer, so it must live on a persistent
volume — not ephemeral container storage.

**Fix** — check the path and its permissions, and mount it on durable storage.

### E2418 · Two drafts with the same id in one batch

An `event` route produced two operations sharing an id in one batch. On an event route every id is
write-once, so the second would silently overwrite the first for every consumer.

**Fix** — make the id unique per row, or declare `mode: 'materialized'` if the row is meant to be
revised.

### E2419 · State file belongs to another producer

The state file records a different cursor key than the one this pipe binds. Only the cursor row
is keyed — the outbox, the manifest and the sequence counters are producer-wide — so adopting
another producer's file would report a clean warm start while publishing its pending operations
under this pipe's identity.

**Fix** — one state file per producer. Give this pipe its own `state.path`, or pin
`settings.id` to the key the file was written under if this pipe really is that producer
renamed.

### E2420 · Cold start refused

The run started with no state at the configured path, so it would restart the producer's change
sequence at zero. If that namespace has already published, BigQuery discards the republished lower
numbers as stale and every affected row freezes at its old value — with no error on either side.
That is why recovery from lost state is not a restart.

**Fix** — to bootstrap a namespace that has never published, set `allowColdStart: true`. To recover
a namespace whose state was lost, publish under a fresh namespace and re-bootstrap every
destination; restoring the state file from a backup reintroduces the same failure.

### E2421 · State wire configuration changed

The `namespace`, `attributes`, `publish.uidAttribute`, or `publish.messageOrdering` setting changed
while reusing PubSub state. Those settings determine published metadata and ordering keys. Continuing could
rebuild an unconfirmed outbox row differently during crash recovery. The same error is raised when
a route switches between the canonical and a custom encoder while that route still has pending
outbox rows.

**Fix** — restore the settings and encoder kind used to create the pending rows, drain the outbox,
and then change the encoder; or treat the change as a new feed with fresh state and a fresh
namespace.

### E2422 · Invalid BigQuery CDC row

A draft's `data` is not a plain object, its `_id` is not a non-empty string, or it owns
`_CHANGE_TYPE` or `_CHANGE_SEQUENCE_NUMBER`. The target must add the change fields to produce a
valid CDC message.

**Fix** — wrap primitive, array, or binary values in an object field; use a non-empty string `_id`
(or omit it to let the target derive one); and remove the target-owned change fields from the row.

### E2423 · Route missing during recovery

The durable outbox contains an operation for a route that is no longer configured. The route is
needed to encode the final CDC message during recovery.

**Fix** — restore the route configuration, drain the state, and only then remove the route.

### E2424 · Change sequence exhausted

The producer-wide BigQuery CDC sequence reached the largest integer the state can increment without
precision loss, or a sequence outside that supported range reached the encoder. Reusing a sequence
would make later changes look stale to BigQuery.

**Fix** — start a new feed with fresh state and a fresh namespace, then re-bootstrap its destination.

### E2425 · No routes configured

The target was constructed with no `topics` entry, so it would open a state file, take its
exclusive lock, and publish nothing.

**Fix** — configure at least one topic route.

### E2426 · State write failed

A write to the producer's state file failed because the volume that holds it is full, gone,
unreadable, or has been remounted read-only. The transaction was rolled back; the message says
whether the batch had already been published, which decides whether anything needs redelivering.

**Fix** — free space on the volume that holds the state file, or check its health, and restart.
The state is the producer's sequencer: it must live on a persistent volume sized for the outbox
backlog, not on ephemeral container storage.

### E2428 · Producer feeds more than one topic

The change sequence is one producer-wide counter, so a producer that feeds several topics leaves
none of them with a contiguous run — and a consumer reading a gap-free run as a completeness
barrier would see holes it cannot distinguish from lost messages.

**Fix** — run one producer per topic, or set `sequenceBarrier: false` to declare that no consumer
of this producer relies on a contiguous sequence run.

Several routes may name the same topic, but with the barrier on only one of them can span more
than one block per batch: routes are mapped one after another, so the second restarts at the
batch's first block and is refused by E2429. Merge such streams into one route's `map`.

### E2429 · Operations step backwards in block order

A batch mapped an operation for a lower block than one already sequenced. Operations take their
numbers in the order they are mapped, and consumers read a contiguous run reaching block *N+1* as
proof that block *N* is complete — a backwards step makes that reading wrong.

**Fix** — emit drafts in block order. A fork's rewind is not a backwards step: the target resets
the check when it resolves one. Set `sequenceBarrier: false` if no consumer relies on block
boundaries.

Note that the check walks the batch in sequencing order, which is route by route rather than
block by block. A second route on the same topic therefore restarts at the batch's first block
and lands here on any batch spanning more than one block, with no ordering the mapper can supply
to avoid it — the barrier admits one multi-block route per producer. Merge the streams into one
`map`, or turn the barrier off.

### E2430 · Route mode not supported by the state

A route has a mode that the configured state cannot store. `ChunkedSqlitePubsubState` stores only
`event` routes; a `materialized` route needs the default SQLite state. The target refuses the route
when it is built, before it opens the state file.

**Fix** — use the default state (`state: { path }`) for a producer with `materialized` routes, or
change the route to `mode: 'event'`.

### E2431 · State chunk codec not configured

A `ChunkedSqlitePubsubState` file holds chunks that were written with a `codec` other than the one
the state was opened with. Each chunk records the name of its codec, and the state can only read
chunks of the configured codec and uncompressed ones. The state refuses to open, so the mismatch
does not surface later, at the first fork or outbox recovery that reads such a chunk.

**Fix** — open the state with the codec that wrote the chunks. To change the codec, keep the old one
until the outbox is empty and every block the old chunks cover is final, or start a fresh state.

### E2432 · State chunk codec name reserved

A `ChunkedSqlitePubsubState` was given a custom `codec` with the name `raw`. That name marks the
uncompressed chunks of the built-in `rawPayloadCodec`, so chunks of the two codecs could not be told
apart.

**Fix** — give the custom codec another name.

---

## Graceful shutdown

See [Graceful shutdown](./graceful-shutdown.md) for options and shutdown behavior.

### E3001 · Pipe stopped by a signal

A SIGTERM or SIGINT stopped the pipe and its shutdown succeeded: the batch in flight is committed,
resources are closed and `onShutdown` has run. This is not a failure, but the range may be incomplete,
so `pipeTo` rejects to keep code after `await pipeTo(...)` from treating it as finished. The error has
a `signal` property.

**Fix** — nothing is wrong. A restart resumes after the last committed batch. To exit with code 0
instead of the code 1 of an unhandled rejection, catch it:

```ts
try {
  await stream.pipeTo(target)
} catch (error) {
  if (!(error instanceof PipelineStoppedError)) throw error
}
```

### E3002 · Shutdown timed out

The shutdown outlasted its `timeout`. The `step` property says what was still running: `drain` (a
target commit or a hook) or `onShutdown`. That work cannot be cancelled and may still be running. A
drain failure that came first is in `cause`.

If the timeout expires during draining, `onShutdown` waits until draining and cleanup settle.
It does not run if the drain never settles.

**Fix** — the persisted cursor never passes unconfirmed data, so a restart is safe. If this repeats, raise
the `timeout`, and keep it below the deadline of whatever sends the signal. Exit the process when you
catch this error, because the unfinished work may keep it alive.
