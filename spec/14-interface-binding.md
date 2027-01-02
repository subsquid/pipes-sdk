# 14 — Interface binding (IB-n)

The only normative doc naming concrete surfaces. Bands: 1–19 portal wire protocol,
20–39 persisted state formats, 40–49 observability HTTP surface, 50–59 error registry.

## Portal wire protocol

**IB-1 — Routes.** Relative to a per-dataset base URL:
`GET metadata?expand[]=metadata` (dataset info: `real_time`, `start_block`, kind) ·
`GET head` / `GET finalized-head` → `{hash, number}` ·
`GET timestamps/{seconds}/block` → `{block_number}` ·
`POST stream` / `POST finalized-stream` (the data stream). Full mode uses `GET head` +
`POST stream`; finalized-only mode uses `GET finalized-head` +
`POST finalized-stream` (IB-11). The base URL MAY embed basic credentials
(`user:pass@`), forwarded as an `Authorization: Basic` header; requests carry a client
`User-Agent`.

**IB-2 — Stream request.** JSON body:
`{ type, fields, fromBlock, toBlock?, parentBlockHash?, ...requests }` where `type` is
a network tag (IB-10), `fields` the per-entity boolean selection tree, and request
arrays are per-entity filter lists (IB-8).

**IB-3 — Anchor advance.** After each received block: `fromBlock ← number+1`,
`parentBlockHash ← hash`. The anchor is the fork-detection mechanism; the first request
of a resumed run carries the recovered cursor's hash — but only on the range that
continues directly from it (`fromBlock = cursor.number+1`). A later disjoint range starts
unanchored (no `parentBlockHash`) and re-establishes the anchor from its own first block;
carrying the cursor's hash across the gap would fault a 409 against a block it never
precedes (ADR-20).

**IB-4 — Fork signal.** HTTP **409** on stream requests; body key `previousBlocks`: the
canonical chain as `[{number, hash}, …]` (spec name: DEF-10). The wire key is frozen —
renames happened SDK-side only.

**IB-5 — Stream response.** **200**: NDJSON — one JSON block per `\n`-delimited line;
lines may split across transport chunks; a trailing unterminated line flushes at
end-of-stream. **204**: at head, no data and no head headers (head-only signal; re-poll
per WP-13).
**200 with empty body**: range has no data upstream (range end). Compression:
gzip/zstd, transparent to content (the reference client negotiates zstd only on
runtimes supporting it, Node ≥ 24.4).

**IB-6 — Head headers.** Each stream response carries
`X-Sqd-Finalized-Head-Number` + `X-Sqd-Finalized-Head-Hash` (→ `head.finalized`) and
`X-Sqd-Head-Number` (→ `head.latest`, number only).

**IB-7 — Retry surface.** Retryable statuses: 429, 502, 503, 504, 521–524, 529, plus any
response bearing `Retry-After` (seconds or HTTP-date; server pacing wins over the
local schedule P-RETRY-SCHEDULE-MS).

**IB-8 — Per-network request families.** Closed per-network filter/entity sets
(illustrative, authoritative source = the reference query schemas): evm — `logs`
(address, topic0–3, relational inclusions `transaction`/`transactionTraces`/
`transactionLogs`/`transactionStateDiffs`), `transactions` (to/from/sighash/type),
`traces`, `stateDiffs`, `includeAllBlocks`; solana — `instructions` (programId,
discriminators d1/d2/d4/d8 — one width per instruction request, an ABI is single-width
(ADR-17); the wire has no d0 — account slots a0–a9), `transactions`, `logs`, `balances`,
`tokenBalances`, `rewards`; bitcoin/tron/hyperliquidFills — their reference sets.
A conforming implementation reproduces these request JSON shapes byte-compatibly.

**IB-9 — Block payload schemas.** Per network: the entity shapes (header, transaction,
log, trace, instruction, …) with numeric-width rules (values exceeding 2^53 are decoded
as arbitrary-precision integers, e.g. nonce). The selection tree projects these shapes:
selected keys present, unselected absent, absent collections decode as `[]`.

**IB-10 — Network tags (closed set).** `evm` · `solana` · `substrate` · `bitcoin` ·
`tron` · `hyperliquidFills` (exact casing; the last is deliberately camel-case).

**IB-11 — Finalized-only route selection.** A target may declare that it accepts only
finalized-stream delivery (the TypeScript reference binding names the capability
`requiresFinalizedStream`; other language APIs may differ). Before resolving symbolic
ranges, the pipe selects the effective finalized mode for `GET finalized-head`,
transformer startup context, cache access, and `POST finalized-stream`. Caches and
start hooks receive the original client with explicit `finalized` and `signal`
settings, which they must forward to additional portal reads. The target receives the effective
mode, not merely the configured one. Overriding configured full mode emits one warning;
already-finalized mode is quiet. A target without the capability keeps the configured
mode. Decision: ADR-22.

**IB-12 — Usage headers.** A portal that enforces a data allowance adds these to each stream
response, 204 included: `x-sqd-usage-state` (`within` · `over` · `unmetered`),
`x-sqd-usage-used-bytes`, `x-sqd-usage-limit-bytes`, `x-sqd-usage-floor-bytes-per-sec` (the
speed of each slowed stream), `x-sqd-usage-reset` and `x-sqd-usage-as-of` (RFC 3339), and
`x-sqd-usage-paced-sources`, the sources whose responses the portal slows (`network`, or
`network, real_time`). A header with no value is omitted. A stream is slowed only when the
state is `over`, the floor is present, and `x-sqd-usage-paced-sources` lists its
`x-sqd-data-source`. A portal that does not send the list slows only `network`: a `real_time`
response carries `over` too, at full speed. Replicas answer with usage of different ages,
which `x-sqd-usage-as-of` orders.
The headers never change what is read.

## Persisted state formats

Cross-implementation contract: any conforming implementation MUST read and write these
formats (CN-45). JSON cursor encoding everywhere: `{"number": ℕ, "hash": string?,
"timestamp": ℕ?}`, the timestamp being the portal header value verbatim, in a
network-dependent unit (DEF-1).

**IB-20 — ClickHouse binding (class A).** Sync table (default `<db>.sync`):
`id String, current String (cursor JSON), finalized String (cursor JSON | '' when
absent), rollback_chain String (JSON array), timestamp DateTime(3), sign Int8`,
`ENGINE = CollapsingMergeTree(sign) ORDER BY (timestamp, id)`. Cursor rows append with
`sign=+1`, each stamped at least a millisecond after the process's previous row and the newest
row stored for its id, so a clock set back across a restart cannot reorder them; retention
cancels with `sign=-1`; newest row per id = resume state. A pipe with no row appends a **start
cursor** before its first batch's data:
`current` = `{"kind": "start", "number": <range start − 1>, "batchEnd": <the batch's last
block>}`, `finalized` '', `rollback_chain` `[]`; `kind` tells it from a batch cursor. The batch's
own cursor row supersedes it by being newer; until then a restart resumes from it like from any
cursor, calling the repair hook with `{ number, upTo: batchEnd }` (ADR-15). The replayed first
batch may end later, so that run appends a start cursor of its own, in the same insert as the
cancel row of the one it resumed from. On a fork the hook gets the ancestor with `upTo` set to
the cursor the fork rolls back from. The documented removal, `store.removeRowsAfter`, writes the
block condition itself and, given `upTo`, removes no block past it. Rollback mechanism by engine
family:
Collapsing-family engines → net-cancel rows computed via `sum(sign)` grouping (with
insert-dedup and pre-merge-collapse disabled on those inserts); other engines →
lightweight DELETE (materialized views keep rolled-back rows — warned);
`Distributed` engines → refused (coded). A minmax skip index on the block-number
column is auto-created for rollback pruning. Repair (recovery + fork) is delegated to
an author `onRollback` handler (RP-42; the binding is schema-blind and cannot enumerate
the tables to clean — ADR-15). When it is absent, the binding logs a startup warning
(the recovery crash window applies to any restart, finalized stream included); and on the
hot stream a fork that actually arrives is refused (coded, E2007) rather than silently
returning an un-rolled-back cursor *(the no-hook recovery window is warned, not repaired —
an accepted deviation, ADR-15)*.

**IB-21 — Postgres binding (class T).** Sync table (default `public.sync`):
`id text, current_number numeric, current_hash text, "current_timestamp" timestamptz,
finalized jsonb ('{}' when absent), rollback_chain jsonb, PRIMARY KEY (id,
current_number)`. `"current_timestamp"` holds wall-clock time: the portal unit is detected
(seconds on evm/solana/bitcoin, milliseconds on tron/substrate/hyperliquid fills), an
untrustworthy value (absent, out of range, a unit no client Date can hold) stores NULL
rather than failing the batch, and the resumed cursor timestamp is normalized epoch
seconds — which recovers the true instant from rows stored before this normalization.
Data + cursor commit in one transaction, serializable by default.
The operator MAY choose a weaker level. The batch commit stays atomic at every level.
A weaker level does not guarantee serial equivalence with other writers. Statements in
one batch can observe different snapshots. Concurrent updates can be lost. The undo log
can then record a history that has no serial equivalent. Undo log: per tracked
table a `<table>__snapshots` before/after-image table + row trigger, gated per
transaction to unfinalized blocks; the snapshot table and the trigger function are in the
schema of a `pgSchema()` table, and `search_path` resolves them for a `pgTable()`; fork replays images newest-first. Each record carries
the cursor key of its pipe (`___sqd__pipe_id`, first in the primary key), and fork
and retention act on the bound key only (INV-35). The set-up keeps the records of other keys:
it rebuilds the table only when it holds none of them. A record from before
this column has an empty key, and every pipe on the table treats it as its own. Pipes on
one table must write disjoint rows: a fork resets each row that its pipe wrote. A legacy
cursor migration moves the records of the legacy key in the same statement. Retention:
P-PG-UNFINALIZED-RETENTION blocks of snapshots, a positive integer; it never removes the
cursor of the current commit. Legacy migration: single guarded
`UPDATE` (atomic).

**IB-22 — Parquet binding (class K).** State sidecar `_sqd_parquet_state.<id>.json`
(id-less form `_sqd_parquet_state.json` — written only when the target is configured
without an id, unreachable through a source-connected pipe, WP-3): `{id?, cursor,
finalized?, coverage: {<table>: next-window-start}}`, written temp-file → fsync →
rename → dir-fsync. A pipe with no state writes a **start state** before its first
checkpoint publishes: `{id?, cursor: {"kind": "start", "number": <stream start − 1>}}`,
with no hash, finalized head or coverage; `kind` tells it from a commit. Recovery from a
start state deletes every published file and starts cold; the first commit replaces it.
The output directory belongs to one cursor key (ADR-16): before it
touches any file, startup refuses a directory that holds a state sidecar under another
key, the id-less form included (coded), and published data files with no state sidecar
(coded, CN-44). Two first runs started together on an empty
directory both pass; the next start of either refuses. Data files
`<table>/<from>-<to>.parquet`, names zero-padded to 12 digits, window = coverage (DEF-14)
not row min/max; publish refuses to overwrite (coded). Recovery deletes `*.tmp-*` always
and any file with `to > cursor`; a file straddling the cursor is a coded refusal unless
its `from` equals the table's recorded coverage start, which makes it the interrupted
checkpoint's own file. A recorded coverage start ahead of what the cursor allows is
clamped with a warning, not refused. Column types: INT64/INT32/UTF8/BYTE_ARRAY/BOOLEAN/DOUBLE/
TIMESTAMP(millis)/DATE/JSON/LIST/STRUCT; DECIMAL deliberately unsupported; block
column INT64/INT32 required non-null. Compression: SNAPPY (default), GZIP, BROTLI,
UNCOMPRESSED. The target declares IB-11 finalized-only delivery, appends every delivered
row directly, and exposes no fork-resolution operation (CN-32).

**IB-23 — BigQuery binding (class W).** Sync/WAL table `<dataset>.sync`:
`id, op ('commit'|'rollback'), current (cursor JSON), finalized (cursor JSON),
rollback_chain (JSON), range_low, range_high, committed BOOL, timestamp (client µs, at
least a microsecond after the process's previous row and the newest row stored for its id)`.
States: in-flight-commit → committed;
in-flight-rollback → rolled-back; recovery of an in-flight record deletes
`[range_low, range_high]` from every tracked table and appends a rolled-back marker
with an **empty** chain. Appends: committed-stream cumulative offsets (server
dedupe), requests ≤ P-BQ-APPEND-MAX-BYTES. Tracked tables: range-partitioned on an
INT64 NOT NULL block column (refusals coded); partitioning MAY be explicitly disabled
by the operator — the partition check is then skipped, the INT64 NOT NULL check
remains. Orphan guard: tracked data without sync rows → coded refusal *(probed
table-wide rather than per key, so a first run into a table a co-resident pipe populates
is refused — GAP-20)*.

**IB-28 — Google Pub/Sub binding (class C).** Combined local state schema v4, one SQLite
file per pipe (`synchronous = FULL`, exclusive locking mode as the single-writer lock):
`meta(key, value)` (schema version, cursor key, go-live block, producer-wide sequence,
wire configuration, and materialized-route id sources), `cursor(id, latest, finalized,
updated_at)`, `outbox(row_id AUTOINCREMENT, route, topic, op, id, ordering_key, seq,
attributes, payload, block_number)`, `ledger_blocks(number, hash, timestamp)` — the
rollback chain for ancestor resolution — `manifest(route, topic, ordering_key, seq,
block_number, mode, op, id, attributes, payload)`, `materialized_baseline(route, topic,
ordering_key, id, op, attributes, payload, block_number)`, `materialized_identity(id,
route, topic, ordering_key, attributes)`, and `rollback_inverse(route, topic,
ordering_key, id, op, payload)`. Schema 3 is migrated in place on open, keeping the
producer-wide sequence, unless its outbox still holds signal operations (E2411); any other
schema version is refused, and a state file that started empty is refused unless `allowColdStart` declares the
bootstrap (E2420, CN-46).

The `meta` key `folded_through` holds the highest finalized block that the producer folded
into the baselines. The CN-17 prune does not delete rows. It only moves this key up. An
implementation MUST ignore these pruned rows until it deletes them:

- a `manifest` or `ledger_blocks` row at or below `folded_through`
- a `rollback_inverse` row whose id has no `manifest` row above `folded_through`.

A new `rollback_inverse` row for such an id replaces the pruned one.

Each payload is a plain-object BigQuery CDC row containing the author's columns plus
target-owned `_id`, `_CHANGE_TYPE` (`UPSERT` | `DELETE`), and
`_CHANGE_SEQUENCE_NUMBER` (the producer-wide integer sequence in uppercase hexadecimal,
because BigQuery compares matching primary-key changes as unsigned hexadecimal values; see
[BigQuery CDC custom ordering](https://cloud.google.com/bigquery/docs/change-data-capture#manage_custom_ordering)).
`_id` resolves in order from `data._id`, `MessageDraft.id`, the route's `deriveId`, or the
block-derived fallback. `DELETE` retains the supplied row columns so every destination
primary-key column is present. The default encoder is normative canonical JSON (bigint →
decimal string, byte views → lowercase `0x` hex, `Date` → RFC 3339, keys sorted by
UTF-16 code unit, unrepresentable values refused — RP-24); a route may encode the complete
CDC row itself; the destination column types the encoding implies are normative for a
BigQuery subscription and are tabulated in `docs/pubsub-bigquery.md`. Nothing but such a row
is published on a topic (RP-45). User attributes remain attributes; the protocol attributes
are `_finalized` — the source's finalized block number in decimal, on every message, absent
only on a dataset that reports no finalized head — and optional `_uid`, a canonical JSON
tuple `[namespace, topic, orderingKey, seq]` with decimal `seq`.

One producer feeds one topic: `_CHANGE_SEQUENCE_NUMBER` is producer-wide, so a second topic
is refused (E2428) and a batch whose operations step backwards in block order is refused
(E2429), unless `sequenceBarrier: false` declares that no consumer reads the barrier. The
order checked is the sequencing order, which is route by route, so the barrier admits one
multi-block route per producer — a second route on the same topic restarts at the batch's
first block and is refused (GAP-40).

`publish.messageOrdering` is false by default. When enabled, the topic name is the default
ordering key and a draft may override it; the subscription must also enable ordered
delivery. Route modes are `event` (write-once ids) and `materialized` (revisable ids). A
materialized route uses one id source, and each id keeps its route, topic, ordering key,
and attributes across revisions. Go-live block (`publishFrom`, default: the head at first
start, then persisted) gates publishing and recording, so a pipe may read deeper history
than it publishes. Topic administration is validate-only by default. Codes E24xx.

**IB-24 — Lock declarations.** Postgres: per-batch advisory transaction lock on the
cursor key — dual instance fails coded. ClickHouse and Parquet: **no lock** (NG2 applies).
BigQuery: **no lock and no dual-instance detection**; exactly one writer per cursor key is
an operator precondition because sync rows use client-assigned monotonic timestamps. Two
writers can interleave those timestamps and corrupt fork ordering, so dual-instance execution
is undefined under NG2, not a supported or detected configuration. Pub/Sub: an exclusive lock
on the local state file for the process lifetime — a second producer fails coded (E2410).

**IB-25 — Cache store.** SQLite table `data(query_hash TEXT, block_from INTEGER,
block_to INTEGER, value BLOB, PRIMARY KEY(block_from, block_to, query_hash))`; `value`
= compressed (zstd, else gzip) JSON of the finalized-narrowed batch, or plain JSON when
compression is off; query hash = SHA-256 hex of the query JSON minus positional fields
(RS-21). The codec is not marked in the store. Readers MUST find it from the content
magic: `1F 8B` gzip, `28 B5 2F FD` zstd, other bytes plain JSON. Readers MUST NOT use
their runtime or their own compression option to find it.

**IB-26 — Legacy cursor key.** The literal `stream` (DEF-9, RP-31).

**IB-27 — Binding declarations.** Per-binding enforcement, indexed here; the cited
entries remain authoritative for detail. *Exclusivity* = whether a binding's tracked
tables are declared to belong to a single cursor key; it is the precondition that lets
the orphan-data guard run at all (CN-44). Over tables not declared exclusive, a removal
is scoped to the cursor key by whoever makes it (ADR-16).

| Binding | Class | Lock (IB-24) | Legacy migration (RP-31) | Tracked-table exclusivity |
|---|---|---|---|---|
| ClickHouse | A | none | yes | not declared — guard off; the repair hook scopes its removal to the pipe's rows (RP-42) |
| Postgres | T | advisory, per batch | yes | not declared — guard off |
| Parquet | K | none | no | declared per output directory; startup refuses another key's state sidecar and published data with no state (IB-22) — guard on |
| BigQuery | W | none; single writer required, no detection | no | assumed exclusive — guard on, probed table-wide *(GAP-20)* |
| Pub/Sub | C | exclusive state-file lock, process-lifetime | no | n/a — the sink owns no tables; ids are namespaced per producer |

A binding MAY expose exclusivity as operator configuration; where it does, the declared
value governs whether CN-44 applies. Declaring exclusivity over tables that co-resident
pipes in fact share is an operator error the spec does not detect.

*Decision index.* Applying to every binding: ADR-2 (cursor keyed by pipe id), ADR-4
(coded error taxonomy), ADR-5 (durability classes), ADR-16 (tracked-table exclusivity).
Binding-specific, with the entry carrying each one's detail:

- **ClickHouse** — IB-20, IB-24 · ADR-7 (sign-netting rollback), ADR-15 (class-A repair
  hook)
- **Postgres** — IB-21, IB-24 · none binding-specific
- **Parquet** — IB-22 · ADR-6 (coverage-window naming), ADR-18 (pluggable engine seam),
  ADR-19 (duckdb engine), ADR-22 (finalized-only source selection)
- **BigQuery** — IB-23 · none binding-specific
- **Pub/Sub** — IB-28 · ADR-21 (compensating append-only class), ADR-23 (one payload
  shape, finality on metadata)

Source- and decoder-side decisions (ADR-1, ADR-3, ADR-9…ADR-12) are out of scope here —
they bind the ingestion path, not a sink.

## Observability HTTP surface

**IB-40 — Server.** Default port P-METRICS-PORT; JSON endpoints wrap payloads as
`{"payload": …}`; by default, CORS allows only an origin whose host is `localhost`,
`127.0.0.1` or `[::1]` (remote dashboards proxy); the operator can set the allowed
origins or turn CORS off; no authentication; read-only.

**IB-41 — `GET /stats`.** `{payload: {sdk: {version}, runtime: {name, version},
entrypoint, pipes: [{id, dataset, portal: {url, query}, progress: {from, current, to,
percent, etaSeconds}, speed: {blocksPerSecond, bytesPerSecond}}], usage: {memory}}}`.
Pre-first-batch: progress/speed fields read 0 (indistinguishable from block 0 on this
surface; the −1 sentinel exists only on /metrics, IB-46).

**IB-42 — `GET /metrics`.** Prometheus text exposition. Required names (all labeled
`id`): `sqd_processed_block` (gauge, −1 sentinel = not started, IB-46),
`sqd_end_block`, `sqd_progress_ratio`, `sqd_eta_seconds`,
`sqd_blocks_processed_total`, `sqd_bytes_downloaded_total`, `sqd_forks_total`,
`sqd_portal_requests_total` (+ labels `classification` ∈ success|rate_limited|error,
`status`), `sqd_batch_size_blocks` (histogram), `sqd_batch_size_bytes` (histogram).
Per-sink metric sets (`sqd_parquet_*` with a `table` label, `sqd_bigquery_*` with a
`kind` label, `sqd_pubsub_*`) and the runtime's default process metrics MAY
additionally be present; consumers MUST tolerate them.

**IB-43 — `GET /profiler?id=&from=`.** `{payload: {enabled, profiles: [{name,
totalTime, startOffset, children[]}…]}}` — per-batch span trees; retention
P-PREVIEW-HISTORY snapshots.

**IB-44 — `GET /preview/transformation?id=`.** `{payload: {transformation: {name,
data, elapsed?, startOffset?, dataSize?, labels?, children[]}, batch?: {from, to,
blocksCount, bytesSize}}}`. Truncation rules (normative — dashboards depend on them):
arrays longer than P-PREVIEW-ARRAY-LIMIT collapse to `[first, "... N more ..."]`;
big integers serialize with an `n` suffix; dates as ISO strings. `transformation.data`
is a pre-serialized JSON **string**; `dataSize` is its length.

**IB-45 — `GET /health`.** Text `ok` while the server lives.

**IB-46 — Sentinels.** `sqd_processed_block = −1` means "no batch processed yet";
consumers MUST NOT read it as a block number.

**IB-47 — Fallback metrics.** A pipe with a source list (16) adds these gauges to
`GET /metrics`. A single-source pipe does not have them. All carry the label `id`:

- `sqd_fallback_active` (+ label `source`): 1 for the active source, 0 for a standby (OB-60).
- `sqd_fallback_source_health` (+ labels `source`, `state` ∈ healthy|unhealthy|unknown,
  `check`, `reason`, `code`): 1 for the current state, 0 for the others. Only the
  `unhealthy` series carries the cause labels. The other series carry empty values (OB-61).
- `sqd_fallback_switches`: the cumulative switch count. It is a gauge, so it has no
  `_total` suffix (OB-62).
- `sqd_fallback_lag_blocks` (OB-63) and `sqd_fallback_staleness_ms` (OB-64). A pipe has no
  series for a value that is not available.
- `sqd_fallback_chain_stalled`: 1 while the chain stalls, 0 at other times (OB-65).

*(This whole surface currently lacks golden fixtures and version markers — GAP-16.)*

## Error registry

**IB-50 — Code bands.** `PipeError` carries a stable code + docs URL suffix
`/errors/<code>`; match on code or type, never message text (ADR-4).

| Band | Area | Codes in use |
|---|---|---|
| E0xxx | pipe configuration | E0001 blank pipe id, E0002 invalid range/date (a bound that is not a block number, an invalid date, a date after the dataset's head), E0003 unusable instruction set (an instruction outside the decoder's `program`, a `program` with no address, mixed widths across the decoder, shared discriminator, or an instruction with none or several), E0004 event-decoder entries that can match one log, E0005 invalid shutdown option, E0006 factory store that does not hold the factory events up to the saved cursor |
| E1xxx | fork handling, portal contract | E1001 sink lacks fork support, E1002 empty or absent canonical chain, E1003 ancestor unresolvable, E1005 fork reported on the finalized-only route, E1006 block outside the request window (duplicate, out of order or out of range), E1007 unreadable stream line (invalid JSON, no block number, a second cut at one block), E1008 block violating the schema of the selected fields |
| E20xx | ClickHouse binding | E2001–E2012 (retention, table name, distributed-rollback, collapse-column, missing sign, rollback-index, fork-without-rollback-handler, rollback of a missing table, failed SQL file statement, unavailable rollback-table metadata, corrupt cursor, sync timestamps misread by ClickHouse 26.8+) |
| E21xx | Postgres binding | E2101–E2113 (client, config, advisory lock, untracked table, missing PK, FK cycle, unresolved column name, corrupt cursor; snapshot-table guards at start: key mismatch E2109, before-image with no value for a NOT NULL column E2110, ambiguous column change E2111, snapshot table name that finds a different table E2112, Drizzle schema that lacks a column of the snapshot table E2113) |
| E22xx | BigQuery binding | E2201–E2216 (schema/partition guards, orphan data E2212, append rejection E2213, corrupt cursor E2214, encoded row count E2215, schema changed between writes E2216) |
| E23xx | Parquet binding | E2301–E2317 and E2320–E2322 in use (schema/config; file collision E2309, state corrupt E2310, recovery delete failure E2314, nested-schema E2315; coverage guards E2316 invalid range, E2317 state/data disagreement; engine-output verification E2320 non-Parquet segment refused; E2321 output directory claimed by another cursor key; E2322 published data with no state). E2318–E2319 retired, unassigned |
| E24xx | Pub/Sub binding | E2401–E2432, with E2427 unassigned (topic/attribute/request guards E2401–E2404, checked pre-commit and again after recovery encoding; canonical-codec refusals E2405–E2406; finality guards E2407–E2409; state guards E2410–E2411, E2417, state write failure E2426, state identity/wire binding E2419/E2421, cold-start refusal E2420, sequence exhaustion E2424, E2431 a state chunk whose codec is not configured, and E2432 a custom codec with the reserved name `raw`; row-identity guards E2412–E2413, E2418, E2422; route configuration E2414–E2416, E2423, E2425, and E2430 a route mode the state cannot store; sequence barrier E2428 one topic per producer, E2429 forward block order) |
| E3xxx | graceful shutdown | E3001 run stopped by a signal, shutdown succeeded; E3002 shutdown budget expired |

**IB-51 — Transport errors.** Non-coded, typed: HTTP error (with response), request
timeout, body-stall timeout. Retryability: request timeouts and connection-class errors
are retryable in addition to IB-7's statuses; the body-stall timeout is currently
**not** retried. The fork signal is internal (consumed by T-FORK), never surfaced to
authors.

**IB-52 — Registry sync.** The set of codes an implementation can emit MUST equal this
registry; CI enforces the source ↔ `docs/errors.md` ↔ IB-50 sync on specification,
error-source and error-document changes.

## Input-side binding (simulator obligations)

The CT portal simulator MUST implement: IB-1 routes, including IB-11 mode selection;
NDJSON framing with adversarial
chunk splits; 200/204/empty-body/409 semantics; head headers per batch; retry-after
pacing; scripted fork signals with canonical chains; scripted head regressions.
Responses MUST be derived from the request anchor (IB-3) against a held chain, never
selected by request ordinal — a restarted SUT re-requests from its recovered cursor,
which an ordinal script cannot answer, making CT-2 unimplementable against it.
Sink-store probes MUST read state via IB-20…IB-28 formats directly.

## Versioning

A change to any surface in this doc updates this file and the CT-5 fixtures in the
same change. Anything not specified here is unspecified — conformance tests and
consumers MUST NOT pin it.
