import type { BigQuery } from '@google-cloud/bigquery'
import { managedwriter } from '@google-cloud/bigquery-storage'

import {
  type BlockCursor,
  type Counter,
  type Histogram,
  type HookContext,
  type Logger,
  type Metrics,
  type PortalBatch,
  createTarget,
  formatBlock,
  formatNumber,
  humanBytes,
} from '~/core/index.js'
import { toEpochSeconds } from '~/internal/time.js'

import { type BigQueryStateOptions, BigQuerySyncState } from './bigquery-state.js'
import { BigQueryWriter, type DetachedBatch } from './bigquery-store.js'
import { BigQueryTableRegistry, type TrackedTableLocation } from './bigquery-tracker.js'
import { BIGQUERY_ERROR_CODES, BigQueryTargetError } from './errors.js'
import { type PartitioningSetting, type TrackedTable, ensureTrackedTable, partitioningWithDefaults } from './tables.js'
import { classifyBqError } from './utils.js'

export type BigQuerySettings = {
  state?: Omit<BigQueryStateOptions, 'projectId' | 'dataset'>
  /**
   * `false` disables partitioning DDL emission for tracked tables. Production must keep
   * partitioning enabled (default) — without it, fork DELETEs scan the whole table on every
   * reorg. The sync table is always unpartitioned (small enough that pruning buys nothing).
   */
  partitioning?: PartitioningSetting
  /**
   * Optional proto Writer factory passed through to BigQueryWriter. Tests inject a fake here
   * to avoid the fragile vi.mock-on-Storage-Write-API path under v8 coverage.
   */
  protoWriterFactory?: import('./bigquery-store.js').ProtoWriterFactory
  /**
   * Overlap preparation of batch N+1 (Portal read, transformers, `onData`, and protobuf encoding)
   * with BigQuery's `AppendRows` + WAL post-commit of batch N. WAL writes and per-stream offsets
   * remain strictly sequential per pipe.
   *
   * Opt in only when `onData` is stateless and interacts with `store` exclusively via
   * `store.insert()` — `onData(N+1)` runs while batch N's commit is still in flight, so reading
   * BigQuery or mutating cross-batch state inside `onData` is unsafe when enabled. Because
   * `progressTracker` runs as a transformer before commit, `sqd_processed_block` may lead the
   * committed cursor by up to two batches. Default `false`.
   */
  pipeline?: boolean
}

export type BigQueryClients = {
  bigquery: BigQuery
  /**
   * Storage Write API client. Optional — if omitted, the target constructs one with the
   * same `projectId` and the default `bigquerystorage.googleapis.com` endpoint. Pass an
   * explicit instance when you need custom credentials, a non-default endpoint (e.g.
   * non-default endpoint, or retry settings.
   */
  writer?: managedwriter.WriterClient
}

/**
 * Creates a BigQuery target with fork-aware reorg handling.
 *
 * The target uses the Storage Write API with **Committed streams**: one long-lived stream
 * per table, opened lazily on first write and reused for every batch. Rows are immediately
 * visible after `AppendRows` acks (the 2025 GA closed the streaming-buffer DML lockout that
 * would otherwise block fork DELETEs on freshly streamed rows). Cumulative per-stream
 * offsets give exactly-once semantics — a retried AppendRows resends the same offset and
 * BQ server-dedupes.
 *
 * Atomicity model: the Storage Write API has no atomic flush across tables, so atomicity
 * lives at the WAL level. The `sync` table records every batch's intent (`IN_FLIGHT_COMMIT`)
 * before any data write and the completion marker (`COMMITTED`) only after every tracked
 * table has acked its AppendRows. Forks follow the same shape: `IN_FLIGHT_ROLLBACK` →
 * per-table DELETEs → `ROLLED_BACK`. A crash mid-batch leaves the cursor unmoved; the next
 * `getCursor()` re-runs the bounded DELETE on every tracked table, idempotently cleaning
 * any partial write before resuming.
 *
 * @param options.tables - Tracked tables. Auto-created with RANGE_BUCKET partitioning on
 *   `blockNumberColumn` if missing; existing tables validated against the declared schema
 *   on every restart. Writes to any non-listed table from `onData` throw.
 * @param options.onData - Per-batch handler. Use `store.insert(table, rows)` to buffer rows;
 *   they flush when `onData` returns successfully and the WAL marks the batch COMMITTED.
 * @param options.onBeforeRollback / onAfterRollback - Hooks around the fork DELETE phase.
 *   These receive only the safe cursor (no `store`) — the fork path has no commit point,
 *   so writes would either be lost or sit outside the WAL recovery range.
 */
export function bigqueryTarget<T>(options: {
  client: BigQueryClients
  /** GCP project id; defaults to `client.bigquery.projectId`. */
  projectId?: string
  /** BQ dataset that hosts both tracked tables and the sync table. */
  dataset: string
  tables: TrackedTable[]
  settings?: BigQuerySettings
  onStart?: (ctx: { store: BigQueryWriter; logger: Logger }) => Promise<unknown> | unknown
  onData: (ctx: { store: BigQueryWriter; data: T; ctx: HookContext }) => Promise<unknown> | unknown
  onBeforeRollback?: (ctx: { cursor: BlockCursor }) => Promise<unknown> | unknown
  onAfterRollback?: (ctx: { cursor: BlockCursor }) => Promise<unknown> | unknown
}) {
  const { client, dataset, tables, settings = {}, onStart, onData, onBeforeRollback, onAfterRollback } = options

  const projectId = options.projectId ?? (client.bigquery.projectId as string | undefined)
  if (!projectId) {
    throw new BigQueryTargetError(
      BIGQUERY_ERROR_CODES.PROJECT_ID,
      `bigqueryTarget: cannot determine GCP project id. Pass options.projectId explicitly or ` +
        `construct BigQuery({ projectId }) so client.bigquery.projectId is set.`,
    )
  }

  const partitioning = partitioningWithDefaults(settings.partitioning)
  const stateTableName = settings.state?.table ?? 'sync'

  // BQ REST (`bigquery.googleapis.com`) and Storage Write API (`bigquerystorage.googleapis.com`)
  // are separate services; do not forward the REST `apiEndpoint` to the writer. For
  // non-default endpoints the user must pass `client.writer` themselves.
  const writer = client.writer ?? new managedwriter.WriterClient({ projectId })
  // We own the writer only when we constructed it. User-supplied writers are their
  // responsibility to shut down; closing them inside write()'s finally would yank a long-lived
  // gRPC handle out from under any other code holding a reference.
  const ownsWriter = !client.writer

  const store = new BigQueryWriter(client.bigquery, writer, {
    projectId,
    dataset,
    trackedTables: tables,
    syncTable: { dataset, table: stateTableName },
    protoWriterFactory: settings.protoWriterFactory,
  })

  const trackedLocations: TrackedTableLocation[] = tables.map((t) => ({
    table: t.table,
    fqn: `${projectId}.${dataset}.${t.table}`,
    blockNumberColumn: t.blockNumberColumn,
  }))

  const tracker = new BigQueryTableRegistry({ store, tables, dataset, projectId })

  const state = new BigQuerySyncState({
    store,
    bigquery: client.bigquery,
    trackedTables: trackedLocations,
    options: { projectId, dataset, ...settings.state },
  })

  const pipelineEnabled = settings.pipeline === true
  let inFlightCommit: Promise<void> | undefined
  let inFlightFailed = false

  const drainInFlight = async (): Promise<void> => {
    const pending = inFlightCommit
    inFlightCommit = undefined
    inFlightFailed = false

    if (pending) {
      await pending
    }
  }

  const launchCommit = (fn: () => Promise<void>): void => {
    const task = fn()
    inFlightFailed = false
    // Mark handled immediately so a rejection while `iter.next()` awaits Portal never surfaces as
    // an unhandledRejection; `drainInFlight()` and `nextOrCommitFailure()` still rethrow it.
    task.catch(() => {
      inFlightFailed = true
    })
    inFlightCommit = task
  }

  return createTarget<T>({
    write: async ({ read, logger, id }) => {
      // Key the WAL by the pipe's source id (unless an explicit settings.state.id was given), so
      // progress is isolated per pipe. Must run before getCursor so recovery and writes agree.
      state.bindCursorKey(id)
      store.bindLogger(logger)

      // Lazy: registered on the first batch from `ctx.metrics`. The slot is local to
      // `write()`, but the metrics-server registry caches by name — every call to `write()`
      // (including re-entries after a crash) resolves to the same Histogram/Counter handles
      // for a given pipe id, so the in-process state stays consistent across restarts.
      let metrics: BqTargetMetrics | undefined

      // The try/finally wraps the ENTIRE write() body — including ensureTrackedTable,
      // onStart, and getCursor — so the internally-constructed WriterClient is closed
      // even if startup throws. fork() runs inside read()'s generator while this
      // for-await is suspended; once we exit the for-await (normally or via throw) no
      // more forks fire, so close-in-finally is race-free.
      //
      // Drop any rows the previous invocation buffered without committing — if `onData`
      // threw between `insert` and `commitBatch`, those rows would leak into our first
      // commit on this re-entry and duplicate.
      inFlightCommit = undefined
      inFlightFailed = false
      store.resetBuffer()
      try {
        // Validate / auto-create tracked tables BEFORE accepting any data so schema
        // mismatches surface at startup, not deep in the first batch. projectId is
        // passed explicitly so validation runs against the same project as writes/deletes.
        for (const table of tables) {
          await ensureTrackedTable({
            bigquery: client.bigquery,
            projectId,
            dataset,
            trackedTable: table,
            partitioning,
          })
        }

        await onStart?.({ store, logger })

        // Recovery: getCursor re-executes any outstanding IN_FLIGHT operation before returning.
        const resumeState = await state.getCursor({ logger })

        if (!pipelineEnabled) {
          for await (const { data, ctx } of read(resumeState)) {
            if (!metrics) metrics = registerBqTargetMetrics(ctx.metrics)
            const span = ctx.profiler.start({ name: 'bigquery', labels: 'db' })
            try {
              const next = ctx.stream.state.current
              // The source has already clamped the finalized head + rollback chain through the
              // pipe's monotonic watermark; feed the same values to both WAL writes so the
              // IN_FLIGHT and COMMITTED rows agree.
              const finalized = ctx.stream.head.finalized
              const rollbackChain = ctx.stream.state.rollbackChain
              // Pre-batch cursor = the last durably persisted position. `state` is the single source
              // of truth: saveCommitPost advances it, saveRollbackPost rewinds it on a fork, so after
              // a reorg it already points at the safe cursor — no separate copy in write() to drift.
              const previousCursor = state.lastCommittedCursor
              // Range of new blocks this batch is about to write: [low, next.number].
              //   - Subsequent batches: low = previousCursor.number + 1.
              //   - Very first batch (no previousCursor): low = stream.state.initial — the
              //     stream's configured starting block. Hardcoding 0 here would tell recovery
              //     to DELETE everything from block 0 to the crash point, destroying any rows
              //     written by a prior run (or by a backfill starting at a non-zero block).
              const low = previousCursor ? previousCursor.number + 1 : ctx.stream.state.initial
              const high = next.number

              await trackBqErrors(metrics, ctx.id, () =>
                span.measure('wal pre-commit', () =>
                  state.saveCommitPre({ cursor: previousCursor, finalized, rollbackChain, range: { low, high } }),
                ),
              )

              await span.measure('user onData', () =>
                Promise.resolve(onData({ store, data, ctx: { logger, profiler: span } })),
              )

              // `getBufferStats` encodes rows lazily and caches the result so the eventual
              // `commitBatch` doesn't re-encode — single source of truth for both logs.
              const tableStats = store.getBufferStats()
              const totalRows = Object.values(tableStats).reduce((s, t) => s + t.rows, 0)
              const totalBytes = Object.values(tableStats).reduce((s, t) => s + t.bytes, 0)
              const range =
                low === high ? `block ${formatBlock(low)}` : `blocks ${formatBlock(low)} → ${formatBlock(high)}`

              logger.debug({
                message: `in-flight batch: ${formatNumber(totalRows)} rows / ${humanBytes(totalBytes)}, ${range}`,
                tables: tableStats,
              })

              // `commit_duration` measures only the parallel AppendRows phase, not the WAL
              // bracket — the help text claims this scope, and a wider timer would conflate
              // commit latency with WAL/onData latency on the dashboard.
              const commitStartMs = Date.now()
              await trackBqErrors(metrics, ctx.id, () => span.measure('commit data tables', () => store.commitBatch()))
              const commitEndMs = Date.now()

              await trackBqErrors(metrics, ctx.id, () =>
                span.measure('wal post-commit', () =>
                  state.saveCommitPost({ logger, cursor: next, finalized, rollbackChain }),
                ),
              )

              // Observe AFTER post-commit so a failed WAL post-commit (which leaves the batch
              // uncommitted from the recovery POV) doesn't emit phantom success observations.
              // commitEndMs was captured before post-commit so the duration / lag still reflect
              // the AppendRows ack moment, not the post-commit delay.
              metrics.commitDuration.observe({ id: ctx.id }, (commitEndMs - commitStartMs) / 1000)
              // Portal block times are per-network (tron and substrate report ms), so they are
              // normalized here rather than trusted verbatim; an unusable one is skipped, not
              // observed as a wildly wrong value derived from `0`.
              const blockTimestamp = toEpochSeconds(next.timestamp)
              if (blockTimestamp !== undefined) {
                metrics.blockToCommitLag.observe({ id: ctx.id }, commitEndMs / 1000 - blockTimestamp)
              }

              logger.info({
                message: `committed batch: ${formatNumber(totalRows)} rows / ${humanBytes(totalBytes)} across ${Object.keys(tableStats).length} tables, ${range}`,
                tables: tableStats,
                totalRows,
                totalBytes,
              })
            } finally {
              span.end()
            }
          }
        } else {
          await writePipelined({
            iter: read(resumeState, { deferBatchEnd: true })[Symbol.asyncIterator](),
            store,
            state,
            logger,
            onData,
            inFlight: {
              get: () => inFlightCommit,
              hasFailed: () => inFlightFailed,
              launch: launchCommit,
              drain: drainInFlight,
            },
          })
        }
      } finally {
        // Wait for any in-flight commit to settle before tearing down streams/WriterClient so a
        // failure during preparation of batch N+1 never yanks gRPC out from under batch N.
        if (inFlightCommit) {
          await drainInFlight().catch(() => {})
        }

        store.closeStreams()

        if (ownsWriter) {
          writer.close()
        }
      }
    },
    resolveFork: async (canonicalBlocks) => {
      // Wait for any in-flight commit to finish before reading the rollback boundary so `upper`
      // includes that batch's blocks and fork DELETEs never race its AppendRows or sync writes.
      await drainInFlight()

      const { safeCursor, upper } = await state.fork(canonicalBlocks)
      if (!safeCursor) return null

      // The rollback rows keep the floor of the last commit: getCursor seeds the source
      // watermark from the latest WAL row, so a null floor here would drop it across a
      // mid-fork restart (INV-12).
      const finalized = state.lastCommittedFinalized

      await state.saveRollbackPre({
        cursor: safeCursor,
        finalized,
        rollbackChain: [],
        range: { low: safeCursor.number + 1, high: upper },
      })

      await onBeforeRollback?.({ cursor: safeCursor })

      // Per-table parallel DELETEs.
      await tracker.fork(safeCursor.number, upper)

      // WAL post-rollback: marks the rollback complete; restart will not re-execute.
      await state.saveRollbackPost({ cursor: safeCursor, finalized, rollbackChain: [] })

      await onAfterRollback?.({ cursor: safeCursor })

      return safeCursor
    },
  })
}

type BqTargetMetrics = {
  blockToCommitLag: Histogram<'id'>
  commitDuration: Histogram<'id'>
  appendErrors: Counter<'id' | 'kind'>
}

function registerBqTargetMetrics(metrics: Metrics): BqTargetMetrics {
  // Buckets cover the operational range per stage — sub-second commits on a healthy pipeline
  // up to a 10-minute lag where an alert should already be firing. Long tail beyond 10m goes
  // into the +Inf bucket; count/sum still capture SLO violations.
  const blockToCommitLagBuckets = [0.5, 1, 2, 5, 10, 30, 60, 120, 300, 600]
  const commitDurationBuckets = [0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30]

  return {
    blockToCommitLag: metrics.histogram({
      name: 'sqd_bigquery_block_to_commit_lag_seconds',
      help: 'Per-batch lag (seconds) between the last block timestamp and the BQ AppendRows ack. PRIMARY commit-stage SLO.',
      labelNames: ['id'] as const,
      buckets: blockToCommitLagBuckets,
    }),
    commitDuration: metrics.histogram({
      name: 'sqd_bigquery_commit_duration_seconds',
      help: 'Wallclock duration (seconds) of one batch commit (parallel AppendRows across tracked tables).',
      labelNames: ['id'] as const,
      buckets: commitDurationBuckets,
    }),
    appendErrors: metrics.counter({
      name: 'sqd_bigquery_append_errors_total',
      help: 'AppendRows failures classified by kind. Kind ∈ {not_found, invalid_argument, resource_exhausted, transient, unknown}.',
      labelNames: ['id', 'kind'] as const,
    }),
  }
}

// BQ errors from any of pre/data/post AppendRows go through this classifier so
// `append_errors_total{kind}` represents end-to-end commit-stage failures, not just the
// data-table phase. `onData` is excluded — those are user-code throws, not BQ.
async function trackBqErrors<R>(metrics: BqTargetMetrics, id: string, op: () => Promise<R>): Promise<R> {
  try {
    return await op()
  } catch (error) {
    metrics.appendErrors.inc({ id, kind: classifyBqError(error) }, 1)
    throw error
  }
}

type InFlightSlot = {
  get: () => Promise<void> | undefined
  hasFailed: () => boolean
  launch: (fn: () => Promise<void>) => void
  drain: () => Promise<void>
}

async function writePipelined<T>({
  iter,
  store,
  state,
  logger,
  onData,
  inFlight,
}: {
  iter: AsyncIterator<PortalBatch<T>>
  store: BigQueryWriter
  state: BigQuerySyncState
  logger: Logger
  onData: (ctx: { store: BigQueryWriter; data: T; ctx: HookContext }) => Promise<unknown> | unknown
  inFlight: InFlightSlot
}): Promise<void> {
  let metrics: BqTargetMetrics | undefined
  let iterPending = false
  let iterClosed = false

  try {
    while (true) {
      iterPending = true
      const step = await nextOrCommitFailure(iter, inFlight.get())
      iterPending = false

      if (step.done) {
        iterClosed = true

        break
      }

      const batch = step.value
      if (inFlight.hasFailed()) {
        await inFlight.drain()
      }

      const { data, ctx } = batch
      if (!metrics) metrics = registerBqTargetMetrics(ctx.metrics)
      const activeMetrics = metrics
      const span = ctx.profiler.start({ name: 'bigquery', labels: 'db' })

      let commitLaunched = false

      try {
        const prepared = await prepareDetachedBatch({ store, data, logger, span, onData })

        // Serialize WAL + AppendRows commits strictly per pipe (CN-11, CN-15, CN-16): batch N-1
        // must finish wal post-commit before batch N reads lastCommittedCursor or writes pre-commit.
        if (inFlight.get()) {
          await span.measure('wait previous commit', () => inFlight.drain())
        }

        const next = ctx.stream.state.current
        const finalized = ctx.stream.head.finalized
        const rollbackChain = ctx.stream.state.rollbackChain
        const previousCursor = state.lastCommittedCursor
        const low = previousCursor ? previousCursor.number + 1 : ctx.stream.state.initial
        const high = next.number
        const range = low === high ? `block ${formatBlock(low)}` : `blocks ${formatBlock(low)} → ${formatBlock(high)}`

        // Await WAL pre-commit BEFORE launching the overlapped phase so `commitDetached` dispatches
        // AppendRows onto the socket immediately instead of starving behind batch N+1's CPU.
        await trackBqErrors(activeMetrics, ctx.id, () =>
          span.measure('wal pre-commit', () =>
            state.saveCommitPre({ cursor: previousCursor, finalized, rollbackChain, range: { low, high } }),
          ),
        )

        logger.debug({
          message: `in-flight batch: ${formatNumber(prepared.totalRows)} rows / ${humanBytes(prepared.totalBytes)}, ${range}`,
          tables: prepared.stats,
        })

        commitLaunched = true
        inFlight.launch(() =>
          finishDetachedCommit({ batch, prepared, store, state, logger, span, metrics: activeMetrics, range }),
        )
      } finally {
        if (!commitLaunched) {
          span.end()
        }
      }
    }

    // Normal end-of-stream or signal-managed stop (WP-33): commit the last in-flight batch whole
    // before closing streams, and surface any commit failure.
    await inFlight.drain()
  } catch (err) {
    if (!iterClosed) {
      iterClosed = true
      if (iterPending) {
        // `iter.next()` is still suspended waiting on Portal; queue close without blocking on a
        // potentially idle upstream stream.
        iter.return?.().catch(() => {})
      } else {
        await iter.return?.().catch(() => {})
      }
    }

    throw err
  }
}

async function prepareDetachedBatch<T>({
  store,
  data,
  logger,
  span,
  onData,
}: {
  store: BigQueryWriter
  data: T
  logger: Logger
  span: HookContext['profiler']
  onData: (ctx: { store: BigQueryWriter; data: T; ctx: HookContext }) => Promise<unknown> | unknown
}): Promise<DetachedBatch> {
  try {
    await span.measure('user onData', () => Promise.resolve(onData({ store, data, ctx: { logger, profiler: span } })))

    return await span.measure('encode rows', () => store.detachBatchAsync())
  } catch (err) {
    store.resetBuffer()
    throw err
  }
}

async function finishDetachedCommit<T>({
  batch,
  prepared,
  store,
  state,
  logger,
  span,
  metrics,
  range,
}: {
  batch: PortalBatch<T>
  prepared: DetachedBatch
  store: BigQueryWriter
  state: BigQuerySyncState
  logger: Logger
  span: HookContext['profiler']
  metrics: BqTargetMetrics
  range: string
}): Promise<void> {
  const { ctx } = batch
  const next = ctx.stream.state.current
  const finalized = ctx.stream.head.finalized
  const rollbackChain = ctx.stream.state.rollbackChain

  try {
    const commitStartMs = Date.now()
    await trackBqErrors(metrics, ctx.id, () => span.measure('commit data tables', () => store.commitDetached(prepared)))
    const commitEndMs = Date.now()

    await trackBqErrors(metrics, ctx.id, () =>
      span.measure('wal post-commit', () => state.saveCommitPost({ logger, cursor: next, finalized, rollbackChain })),
    )

    metrics.commitDuration.observe({ id: ctx.id }, (commitEndMs - commitStartMs) / 1000)
    const blockTimestamp = toEpochSeconds(next.timestamp)
    if (blockTimestamp !== undefined) {
      metrics.blockToCommitLag.observe({ id: ctx.id }, commitEndMs / 1000 - blockTimestamp)
    }

    logger.info({
      message: `committed batch: ${formatNumber(prepared.totalRows)} rows / ${humanBytes(prepared.totalBytes)} across ${Object.keys(prepared.stats).length} tables, ${range}`,
      tables: prepared.stats,
      totalRows: prepared.totalRows,
      totalBytes: prepared.totalBytes,
    })

    span.end()
    batch.ack?.()
  } finally {
    span.end()
  }
}

/**
 * Pulls the next batch from `iter` while surfacing a rejection from an in-flight commit
 * immediately (so a BigQuery failure wakes an idle head-waiting stream without hanging).
 * A normal resolution of `inFlight` is ignored here so waiting continues for `iter.next()`.
 */
function nextOrCommitFailure<T>(
  iter: AsyncIterator<PortalBatch<T>>,
  inFlight: Promise<void> | undefined,
): Promise<IteratorResult<PortalBatch<T>>> {
  const next = iter.next()
  if (!inFlight) return next

  return new Promise<IteratorResult<PortalBatch<T>>>((resolve, reject) => {
    let settled = false

    next.then(
      (result) => {
        if (settled) return
        settled = true
        resolve(result)
      },
      (err) => {
        if (settled) return
        settled = true
        reject(err)
      },
    )

    inFlight.then(
      () => {},
      (err) => {
        if (settled) return
        settled = true
        reject(err)
      },
    )
  })
}
