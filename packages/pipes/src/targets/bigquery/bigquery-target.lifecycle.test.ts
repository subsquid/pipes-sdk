import type { BigQuery } from '@google-cloud/bigquery'
import { managedwriter } from '@google-cloud/bigquery-storage'
import * as protobuf from 'protobufjs'
import { type Mock, afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import {
  type BatchContext,
  type BlockCursor,
  type Logger,
  PipelineShutdownTimeoutError,
  PipelineStoppedError,
  type Target,
} from '~/core/index.js'
import { evmPortalStream, evmQuery } from '~/evm/index.js'
import { mockBlock } from '~/testing/evm/index.js'
import { mockMetricsServer, testLogger } from '~/testing/index.js'
import { withPortal } from '~/testing/portal-fixture.js'

import { BigQuerySyncState } from './bigquery-state.js'
import { BigQueryWriter, type ProtoWriterFactory } from './bigquery-store.js'
import { bigqueryTarget } from './bigquery-target.js'
import { BIGQUERY_ERROR_CODES } from './errors.js'
import type { TrackedTable } from './tables.js'

/** Decode pre-encoded proto rows back to JSON for assertion-side inspection. */
function decodeProtoRows(
  serializedRows: Uint8Array[],
  descriptor: Parameters<ProtoWriterFactory>[0]['protoDescriptor'],
) {
  const Type = protobuf.Type.fromDescriptor(descriptor as Parameters<typeof protobuf.Type.fromDescriptor>[0])
  return serializedRows.map((b) => Type.decode(b).toJSON() as Record<string, unknown>)
}

/**
 * A fake proto Writer factory for tests. Avoids the real `managedwriter.Writer`, which
 * needs a live gRPC StreamConnection. The store never inspects the writer's return values,
 * so a no-op resolve is enough — what tests assert is what flows to `WriterClient` (mocked
 * via `makeWriter`) and to `BigQuery` (mocked via `makeBigQuery`).
 */
const fakeProtoWriterFactory: ProtoWriterFactory = () => ({
  appendRows: () => ({ getResult: async () => ({ acked: true }) }),
  close: () => {},
})

// -----------------------------------------------------------------------------
// Mock factories for the @google-cloud clients
// -----------------------------------------------------------------------------

type StreamConnectionStub = {
  finalize: ReturnType<typeof vi.fn>
  close: ReturnType<typeof vi.fn>
  on: ReturnType<typeof vi.fn>
}

function makeWriter() {
  const calls = {
    createWriteStream: [] as string[],
    createStreamConnection: [] as string[],
    finalize: [] as string[],
    batchCommitWriteStream: [] as { parent: string; writeStreams: string[] }[],
    close: 0,
  }
  let nextStreamId = 0

  const writer = {
    createWriteStream: vi.fn(async ({ destinationTable }: { destinationTable: string }) => {
      calls.createWriteStream.push(destinationTable)
      return `${destinationTable}/streams/${++nextStreamId}`
    }),
    createStreamConnection: vi.fn(async ({ streamId }: { streamId: string }) => {
      calls.createStreamConnection.push(streamId)
      const conn: StreamConnectionStub = {
        finalize: vi.fn(async () => {
          calls.finalize.push(streamId)
          return {}
        }),
        close: vi.fn(),
        on: vi.fn(),
      }
      return conn
    }),
    batchCommitWriteStream: vi.fn(async (req: { parent: string; writeStreams: string[] }) => {
      calls.batchCommitWriteStream.push(req)
      return {}
    }),
    close: vi.fn(() => {
      calls.close++
    }),
  }

  return { writer: writer as unknown as managedwriter.WriterClient, calls }
}

function makeBigQuery(
  opts: { metadata?: unknown; metadataError?: unknown; queryRows?: unknown[]; numDmlAffectedRows?: string } = {},
) {
  const dmlCalls: { sql: string; params: Record<string, unknown> }[] = []
  const queryCalls: { sql: string; params: Record<string, unknown> }[] = []

  // Default metadata satisfies the schema diff for all fields TABLES declares.
  const defaultMetadata = {
    rangePartitioning: { field: 'block_number' },
    schema: {
      fields: [
        { name: 'block_number', type: 'INT64', mode: 'REQUIRED' },
        { name: 'tx_hash', type: 'STRING' },
        { name: 'value', type: 'STRING' },
      ],
    },
  }

  const bq = {
    projectId: 'p',
    query: vi.fn(async ({ query, params }: { query: string; params?: Record<string, unknown> }) => {
      queryCalls.push({ sql: query, params: params ?? {} })
      return [opts.queryRows ?? []]
    }),
    createQueryJob: vi.fn(async ({ query, params }: { query: string; params?: Record<string, unknown> }) => {
      dmlCalls.push({ sql: query, params: params ?? {} })
      const job = {
        getQueryResults: vi.fn(async () => [[]]),
        metadata: { statistics: { query: { numDmlAffectedRows: opts.numDmlAffectedRows ?? '0' } } },
      }
      return [job]
    }),
    dataset: vi.fn(() => ({
      table: vi.fn(() => ({
        getMetadata: vi.fn(async () => {
          if (opts.metadataError) throw opts.metadataError
          return [opts.metadata ?? defaultMetadata, undefined]
        }),
      })),
    })),
  }

  return { bq: bq as unknown as BigQuery, dmlCalls, queryCalls }
}

const TABLES: TrackedTable[] = [
  {
    table: 'events',
    blockNumberColumn: 'block_number',
    schema: [
      { name: 'block_number', type: 'INT64', mode: 'REQUIRED' },
      { name: 'tx_hash', type: 'STRING' },
    ],
  },
  {
    table: 'transfers',
    blockNumberColumn: 'block_number',
    schema: [
      { name: 'block_number', type: 'INT64', mode: 'REQUIRED' },
      { name: 'value', type: 'STRING' },
    ],
  },
]

const cursor = (number: number, hash = `0x${number}`): BlockCursor => ({ number, hash })

/** Drives the target the way `pipeTo` does, with a source id to key the cursor by. */
function writeAll<T>(target: Target<T>, read: () => AsyncGenerator<unknown>) {
  return target.write({ read: read as never, logger: testLogger(), id: 'test-pipe' })
}

function makeBatchContext(
  current: BlockCursor,
  rollbackChain: BlockCursor[] = [],
  initial = 0,
  metrics?: ReturnType<typeof mockMetricsServer>,
): BatchContext {
  const profilerStub: Record<string, unknown> = {
    start: () => profilerStub,
    measure: async (_: unknown, fn: () => unknown) => fn(),
    end: () => {},
  }
  return {
    id: 'test-pipe',
    logger: testLogger(),
    profiler: profilerStub,
    metrics: (metrics ?? mockMetricsServer()).server.metrics,
    stream: {
      state: { current, rollbackChain, initial },
      head: { finalized: undefined, latest: current },
    },
  } as unknown as BatchContext
}

// -----------------------------------------------------------------------------
// BigQueryWriter — Pending pipeline (covers the SDK-mocked path)
// -----------------------------------------------------------------------------

describe('BigQueryWriter — Committed stream pipeline', () => {
  afterEach(() => vi.restoreAllMocks())

  it('reuses one long-lived proto Writer per table across batches (no per-batch churn)', async () => {
    // Committed streams are opened once per table and reused — every batch uses the same
    // Writer so we don't hit GFE with `CreateWriteStream` storms and don't leak per-batch
    // schema-update listeners on the underlying connection.
    let writersConstructed = 0
    let writersClosed = 0
    const { writer } = makeWriter()
    const { bq } = makeBigQuery()
    const store = new BigQueryWriter(bq, writer, {
      projectId: 'p',
      dataset: 'd',
      trackedTables: TABLES,
      syncTable: { dataset: 'd', table: 'sync' },
      protoWriterFactory: () => {
        writersConstructed++
        return {
          appendRows: () => ({ getResult: async () => ({}) }),
          close: () => {
            writersClosed++
          },
        }
      },
    })
    store.insert('events', [{ block_number: 1 }])
    await store.commitBatch()
    store.insert('events', [{ block_number: 2 }])
    await store.commitBatch()

    // Same table written twice → exactly one writer constructed, none closed yet.
    expect(writersConstructed).toBe(1)
    expect(writersClosed).toBe(0)

    // Closing the store tears the cached writer down.
    store.close()
    expect(writersClosed).toBe(1)
  })

  it('passes a cumulative per-stream offset to Writer.appendRows across batches', async () => {
    // Committed streams use the cumulative offset for exactly-once semantics: a retry that
    // resends the same offset is server-deduped, so a lost ack never produces a duplicate
    // row. The offset MUST keep climbing across batches against the same long-lived stream
    // — resetting to 0 each batch would let server-side dedup mistake new rows for retries.
    const appendCalls: { rowCount: number; offset: number | string | null | undefined }[] = []
    const { writer } = makeWriter()
    const { bq } = makeBigQuery()
    const store = new BigQueryWriter(bq, writer, {
      projectId: 'p',
      dataset: 'd',
      trackedTables: TABLES,
      syncTable: { dataset: 'd', table: 'sync' },
      protoWriterFactory: () => ({
        appendRows: ({ serializedRows }, offset) => {
          appendCalls.push({ rowCount: serializedRows.length, offset })
          return { getResult: async () => ({}) }
        },
        close: () => {},
      }),
    })

    store.insert('events', [{ block_number: 1 }, { block_number: 2 }])
    await store.commitBatch()
    store.insert('events', [{ block_number: 3 }, { block_number: 4 }, { block_number: 5 }])
    await store.commitBatch()

    expect(appendCalls).toHaveLength(2)
    expect(appendCalls[0].offset).toBe(0)
    expect(appendCalls[0].rowCount).toBe(2)
    // Second batch picks up where the first left off — 0 + 2 = 2.
    expect(appendCalls[1].offset).toBe(2)
    expect(appendCalls[1].rowCount).toBe(3)
  })

  it('opens one Committed stream per table on first write, reuses it for subsequent batches', async () => {
    const { writer, calls } = makeWriter()
    const { bq } = makeBigQuery()
    const store = new BigQueryWriter(bq, writer, {
      projectId: 'p',
      dataset: 'd',
      trackedTables: TABLES,
      syncTable: { dataset: 'd', table: 'sync' },
      protoWriterFactory: fakeProtoWriterFactory,
    })

    store.insert('events', [{ block_number: 1, tx_hash: '0xa' }])
    await store.commitBatch()
    store.insert('events', [{ block_number: 2, tx_hash: '0xb' }])
    await store.commitBatch()

    // One create per table across both batches — no per-batch CreateWriteStream churn.
    expect(calls.createWriteStream).toHaveLength(1)
    expect(calls.createWriteStream[0]).toBe('projects/p/datasets/d/tables/events')
    expect(calls.createStreamConnection).toHaveLength(1)
    // No finalize / batchCommit on Committed streams — rows are visible immediately.
    expect(calls.finalize).toHaveLength(0)
    expect(calls.batchCommitWriteStream).toHaveLength(0)
  })

  it('opens a separate Committed stream per tracked table', async () => {
    const { writer, calls } = makeWriter()
    const { bq } = makeBigQuery()
    const store = new BigQueryWriter(bq, writer, {
      projectId: 'p',
      dataset: 'd',
      trackedTables: TABLES,
      syncTable: { dataset: 'd', table: 'sync' },
      protoWriterFactory: fakeProtoWriterFactory,
    })

    store.insert('events', [{ block_number: 1 }])
    store.insert('transfers', [{ block_number: 1 }])
    await store.commitBatch()

    const targets = calls.createWriteStream.sort()
    expect(targets).toEqual(['projects/p/datasets/d/tables/events', 'projects/p/datasets/d/tables/transfers'])
  })

  it('dispatches per-table pipelines in parallel via Promise.all (N3)', async () => {
    const { writer, calls } = makeWriter()
    let inFlightAppends = 0
    let maxInFlight = 0

    // Slow down createWriteStream so we can observe overlap.
    writer.createWriteStream = vi.fn(async ({ destinationTable }) => {
      calls.createWriteStream.push(destinationTable)
      inFlightAppends++
      maxInFlight = Math.max(maxInFlight, inFlightAppends)
      await new Promise((r) => setTimeout(r, 5))
      inFlightAppends--
      return `${destinationTable}/streams/x`
    }) as typeof writer.createWriteStream

    const { bq } = makeBigQuery()
    const store = new BigQueryWriter(bq, writer, {
      projectId: 'p',
      dataset: 'd',
      trackedTables: TABLES,
      syncTable: { dataset: 'd', table: 'sync' },
      protoWriterFactory: fakeProtoWriterFactory,
    })

    store.insert('events', [{ block_number: 1 }])
    store.insert('transfers', [{ block_number: 1 }])
    await store.commitBatch()

    expect(maxInFlight).toBe(2)
  })

  it('commitBatch is a no-op when buffer is empty', async () => {
    const { writer, calls } = makeWriter()
    const { bq } = makeBigQuery()
    const store = new BigQueryWriter(bq, writer, {
      projectId: 'p',
      dataset: 'd',
      trackedTables: TABLES,
      syncTable: { dataset: 'd', table: 'sync' },
      protoWriterFactory: fakeProtoWriterFactory,
    })
    await store.commitBatch()
    expect(calls.createWriteStream).toHaveLength(0)
  })

  it('commitSyncRow uses the sync table FQN and bypasses the allowlist', async () => {
    const { writer, calls } = makeWriter()
    const { bq } = makeBigQuery()
    const store = new BigQueryWriter(bq, writer, {
      projectId: 'p',
      dataset: 'd',
      trackedTables: TABLES,
      syncTable: { dataset: 'd', table: 'sync' },
      protoWriterFactory: fakeProtoWriterFactory,
    })
    await store.commitSyncRow([{ name: 'id', type: 'STRING', mode: 'REQUIRED' }], { id: 'stream' })
    expect(calls.createWriteStream[0]).toBe('projects/p/datasets/d/tables/sync')
  })

  it('executeDml calls createQueryJob and parses numDmlAffectedRows', async () => {
    const { writer } = makeWriter()
    const { bq, dmlCalls } = makeBigQuery({ numDmlAffectedRows: '42' })
    const store = new BigQueryWriter(bq, writer, {
      projectId: 'p',
      dataset: 'd',
      trackedTables: TABLES,
      syncTable: { dataset: 'd', table: 'sync' },
      protoWriterFactory: fakeProtoWriterFactory,
    })
    const result = await store.executeDml('DELETE FROM x WHERE id = @id', { id: 1 })
    expect(result.rowCount).toBe(42)
    expect(dmlCalls).toHaveLength(1)
    expect(dmlCalls[0].params).toEqual({ id: 1 })
  })

  it('query passes params and returns rows from the BQ client', async () => {
    const { writer } = makeWriter()
    const { bq, queryCalls } = makeBigQuery({ queryRows: [{ a: 1 }, { a: 2 }] })
    const store = new BigQueryWriter(bq, writer, {
      projectId: 'p',
      dataset: 'd',
      trackedTables: TABLES,
      syncTable: { dataset: 'd', table: 'sync' },
      protoWriterFactory: fakeProtoWriterFactory,
    })
    const rows = await store.query('SELECT * FROM x WHERE id = @id', { id: 'stream' })
    expect(rows).toEqual([{ a: 1 }, { a: 2 }])
    expect(queryCalls[0].params).toEqual({ id: 'stream' })
  })

  it('close() invokes WriterClient.close()', () => {
    const { writer, calls } = makeWriter()
    const { bq } = makeBigQuery()
    const store = new BigQueryWriter(bq, writer, {
      projectId: 'p',
      dataset: 'd',
      trackedTables: TABLES,
      syncTable: { dataset: 'd', table: 'sync' },
      protoWriterFactory: fakeProtoWriterFactory,
    })
    store.close()
    expect(calls.close).toBe(1)
  })

  it('attaches an error listener on StreamConnection so transient gRPC errors do not crash the process', async () => {
    // Regression for the production crash: SDK StreamConnection re-emits transport errors
    // via emit('error', err) even after the matching getResult() promise has been rejected.
    // For RESOURCE_EXHAUSTED (code 8) the SDK's own suppress branch is bypassed (code 8 not
    // in StreamConnection.isRetryableError), so the second emit ALWAYS runs. Without a
    // listener attached, Node EventEmitter throws synchronously → uncaught exception →
    // process exits before doWithRetry sees the rejected promise. The store must attach a
    // no-op listener so the emit is safely consumed.
    const { EventEmitter } = await import('node:events')
    const realConnections: import('node:events').EventEmitter[] = []

    const writerFake = {
      createWriteStream: vi.fn(async ({ destinationTable }: { destinationTable: string }) => {
        return `${destinationTable}/streams/1`
      }),
      createStreamConnection: vi.fn(async () => {
        const conn = new EventEmitter()
        realConnections.push(conn)
        // The store doesn't call finalize/close on the connection in the happy path covered
        // here, but include them so the type cast still works if call-paths change.
        ;(conn as unknown as { close: () => void }).close = () => {}
        return conn
      }),
      close: vi.fn(),
    }

    const { bq } = makeBigQuery()
    const store = new BigQueryWriter(bq, writerFake as unknown as managedwriter.WriterClient, {
      projectId: 'p',
      dataset: 'd',
      trackedTables: TABLES,
      syncTable: { dataset: 'd', table: 'sync' },
      protoWriterFactory: fakeProtoWriterFactory,
    })

    // Trigger stream creation by writing a row.
    store.insert('events', [{ block_number: 1, tx_hash: '0xa' }])
    await store.commitBatch()

    expect(realConnections).toHaveLength(1)
    const conn = realConnections[0]

    // Without an attached 'error' listener, Node EventEmitter throws synchronously here
    // (see https://nodejs.org/api/events.html#error-events). The store must have attached
    // a listener inside #getOrCreateStream — assert that this emit is safely consumed.
    expect(() =>
      conn.emit('error', { code: 8, message: 'RESOURCE_EXHAUSTED: Bandwidth exhausted or memory limit exceeded' }),
    ).not.toThrow()

    // The error listener must be present on the connection (proof of contract, not just
    // accidental absence of throw — the listener should be from our store, not the SDK).
    expect(conn.listenerCount('error')).toBeGreaterThan(0)

    // Store remains usable after the transient stream error — next batch goes through
    // the same cached stream (SDK auto-reconnects internally on send()).
    store.insert('events', [{ block_number: 2, tx_hash: '0xb' }])
    await expect(store.commitBatch()).resolves.toMatchObject({ events: { rows: 1 } })
  })
})

// -----------------------------------------------------------------------------
// bigqueryTarget — write/fork lifecycle orchestration
// -----------------------------------------------------------------------------

describe('bigqueryTarget — write lifecycle', () => {
  let writerSetup: ReturnType<typeof makeWriter>
  let bqSetup: ReturnType<typeof makeBigQuery>

  beforeEach(() => {
    writerSetup = makeWriter()
    bqSetup = makeBigQuery()
  })

  afterEach(() => vi.restoreAllMocks())

  function buildTarget(opts?: {
    onData?: (ctx: { store: BigQueryWriter; data: unknown; ctx: unknown }) => void | Promise<void>
    onStart?: (ctx: { store: BigQueryWriter; logger: unknown }) => void | Promise<void>
    onBeforeRollback?: (ctx: { cursor: BlockCursor }) => void | Promise<void>
    onAfterRollback?: (ctx: { cursor: BlockCursor }) => void | Promise<void>
  }) {
    return bigqueryTarget<unknown>({
      client: { bigquery: bqSetup.bq, writer: writerSetup.writer },
      dataset: 'd',
      tables: TABLES,
      settings: { protoWriterFactory: fakeProtoWriterFactory },
      onStart: opts?.onStart,
      onData: opts?.onData ?? (() => {}),
      onBeforeRollback: opts?.onBeforeRollback,
      onAfterRollback: opts?.onAfterRollback,
    })
  }

  it('throws if projectId cannot be inferred', () => {
    expect(() =>
      bigqueryTarget<unknown>({
        client: { bigquery: { query: vi.fn() } as unknown as BigQuery, writer: writerSetup.writer },
        dataset: 'd',
        tables: TABLES,
        onData: () => {},
      }),
    ).toThrow(/cannot determine GCP project id/i)
  })

  it('calls onStart before reading the first batch', async () => {
    const onStart = vi.fn()
    const target = buildTarget({ onStart })
    async function* read() {
      // empty
    }
    await writeAll(target, read)
    expect(onStart).toHaveBeenCalledTimes(1)
  })

  it('validates / auto-creates each tracked table during onStart phase', async () => {
    const target = buildTarget()
    async function* read() {}
    await writeAll(target, read)
    // dataset().table() should have been called for each tracked table.
    expect(bqSetup.bq.dataset).toHaveBeenCalled()
  })

  it('per batch: writes IN_FLIGHT_COMMIT sync row → onData → commitBatch → COMMITTED sync row', async () => {
    const onData = vi.fn(async ({ store, data }) => {
      store.insert('events', [data as Record<string, unknown>])
    })
    const target = buildTarget({ onData })

    async function* read() {
      yield { data: { block_number: 10, tx_hash: '0xa' }, ctx: makeBatchContext(cursor(10)) }
    }

    await writeAll(target, read)

    // Committed streams: one CreateWriteStream per table per process, then long-lived. So a
    // single batch over one tracked table opens TWO streams: sync + events. The two sync
    // rows (IN_FLIGHT_COMMIT + COMMITTED) flow through the same long-lived sync stream.
    const syncCreates = writerSetup.calls.createWriteStream.filter((p) => p.endsWith('/sync'))
    expect(syncCreates).toHaveLength(1)
    const dataCreates = writerSetup.calls.createWriteStream.filter((p) => p.endsWith('/events'))
    expect(dataCreates).toHaveLength(1)

    expect(onData).toHaveBeenCalledTimes(1)
  })

  it('first batch uses ctx.stream.state.initial (not 0) as the IN_FLIGHT_COMMIT range_low', async () => {
    // If we hardcoded `low = 0` when no previousCursor exists, recovery on a first-batch
    // crash for a backfill starting at block 12_345_678 would issue
    // `DELETE WHERE block_number BETWEEN 0 AND 12_345_678` across every tracked table —
    // wiping out any rows from a prior run. The fix uses ctx.stream.state.initial as the
    // lower bound for the very first batch.
    //
    // We assert by decoding the proto rows handed to the writer: the first sync-table
    // append must carry range_low = 12_345_678 (initial), not 0.
    const syncRowsAppended: Record<string, unknown>[] = []
    const target = bigqueryTarget<unknown>({
      client: { bigquery: bqSetup.bq, writer: writerSetup.writer },
      dataset: 'd',
      tables: TABLES,
      settings: {
        protoWriterFactory: ({ protoDescriptor }) => ({
          appendRows: ({ serializedRows }) => {
            const decoded = decodeProtoRows(serializedRows, protoDescriptor)
            // Sync rows carry the WAL `op` field; data rows don't — distinguish by descriptor
            // shape rather than table FQN since the factory call doesn't carry the table.
            for (const row of decoded) if ('op' in row) syncRowsAppended.push(row)
            return { getResult: async () => ({}) }
          },
          close: () => {},
        }),
      },
      onData: async ({ store, data }) => {
        store.insert('events', [data as Record<string, unknown>])
      },
    })

    async function* read() {
      yield {
        data: { block_number: 12_345_678, tx_hash: '0xa' },
        ctx: makeBatchContext(cursor(12_345_678), [], 12_345_678 /* initial */),
      }
    }
    await writeAll(target, read)

    const inFlightRow = syncRowsAppended[0] as { range_low: string | number; committed: boolean }
    expect(inFlightRow.committed).toBe(false)
    // INT64 fields decode as strings via protobufjs (Long-safety) — coerce to compare.
    expect(Number(inFlightRow.range_low)).toBe(12_345_678) // NOT 0 — would over-delete on recovery
  })

  it('opens sync stream first (saveCommitPre), then data stream (commitBatch); reuses sync for COMMITTED', async () => {
    // Committed streams: each table's stream is opened on first write and reused. The WAL
    // ordering pre-sync → data → post-sync still holds, but we observe it via stream-create
    // order, not via per-batch commit calls (Committed has none).
    const onData = vi.fn(async ({ store, data }) => {
      store.insert('events', [data as Record<string, unknown>])
    })
    const target = buildTarget({ onData })

    async function* read() {
      yield { data: { block_number: 10 }, ctx: makeBatchContext(cursor(10)) }
    }

    await writeAll(target, read)

    // First create: sync (from saveCommitPre). Second: events (from commitBatch). The
    // post-commit sync row writes through the existing sync stream — no third create.
    expect(writerSetup.calls.createWriteStream).toEqual([
      'projects/p/datasets/d/tables/sync',
      'projects/p/datasets/d/tables/events',
    ])
  })

  it('does not close the writer in write() finally (avoids race with concurrent fork())', async () => {
    // fork() runs inside the read() generator that this for-await consumes; closing the
    // writer at end-of-write would race with any in-flight fork that needs to write WAL
    // sync rows. The WriterClient is owned by the user — explicit shutdown is their job.
    const target = buildTarget({
      onData: async () => {
        throw new Error('user code blew up')
      },
    })
    async function* read() {
      yield { data: {}, ctx: makeBatchContext(cursor(10)) }
    }
    await expect(writeAll(target, read)).rejects.toThrow(/user code blew up/)
    expect(writerSetup.calls.close).toBe(0)
  })

  it('closes an internally-constructed writer even when onStart throws (startup-failure leak guard)', async () => {
    // The writer-close finally must wrap the ENTIRE write() body, including
    // ensureTrackedTable, onStart, and getCursor. Otherwise a startup throw leaks the
    // gRPC handle for the rest of the process lifetime.
    const desc = Object.getOwnPropertyDescriptor(managedwriter, 'WriterClient')!
    let closed = 0
    Object.defineProperty(managedwriter, 'WriterClient', {
      configurable: true,
      get: () =>
        function (this: unknown) {
          return { close: () => closed++ } as unknown as managedwriter.WriterClient
        },
    })
    try {
      const target = bigqueryTarget<unknown>({
        client: { bigquery: bqSetup.bq },
        dataset: 'd',
        tables: TABLES,
        settings: { protoWriterFactory: fakeProtoWriterFactory },
        onStart: async () => {
          throw new Error('startup blew up')
        },
        onData: () => {},
      })
      async function* read() {}
      await expect(writeAll(target, read)).rejects.toThrow(/startup blew up/)
      expect(closed).toBe(1) // writer closed despite startup throw
    } finally {
      Object.defineProperty(managedwriter, 'WriterClient', desc)
    }
  })

  it('closes the writer when WE constructed it internally (no leak on the docs path)', async () => {
    // When the user passes only `client.bigquery` and we allocate the WriterClient
    // internally, write()'s finally must close it — otherwise the gRPC channel leaks
    // for the lifetime of the process. fork() can no longer fire after write() exits, so
    // close-in-finally is safe here.
    //
    // managedwriter.WriterClient is exposed as a getter, so we redefine it temporarily
    // via Object.defineProperty (the descriptor is configurable per the SDK's namespace).
    const desc = Object.getOwnPropertyDescriptor(managedwriter, 'WriterClient')!
    let constructed = 0
    let closed = 0
    Object.defineProperty(managedwriter, 'WriterClient', {
      configurable: true,
      get: () =>
        function (this: unknown) {
          constructed++
          return { close: () => closed++ } as unknown as managedwriter.WriterClient
        },
    })
    try {
      const target = bigqueryTarget<unknown>({
        client: { bigquery: bqSetup.bq }, // no writer — internal construction
        dataset: 'd',
        tables: TABLES,
        settings: { protoWriterFactory: fakeProtoWriterFactory },
        onData: () => {},
      })
      async function* read() {}
      await writeAll(target, read)
      expect(constructed).toBe(1)
      expect(closed).toBe(1)
    } finally {
      Object.defineProperty(managedwriter, 'WriterClient', desc)
    }
  })
})

// -----------------------------------------------------------------------------
// bigqueryTarget — Track 2 metrics (commit lag / commit duration / append errors)
// -----------------------------------------------------------------------------

describe('bigqueryTarget — graceful shutdown', () => {
  afterEach(() => vi.restoreAllMocks())

  function setup({ appendResult }: { appendResult?: () => Promise<unknown> } = {}) {
    const { writer, calls } = makeWriter()
    const { bq } = makeBigQuery()
    const syncRows: { committed: boolean }[] = []
    let writersClosed = 0

    const settings = {
      protoWriterFactory: (({ protoDescriptor }) => ({
        appendRows: ({ serializedRows }) => {
          for (const row of decodeProtoRows(serializedRows, protoDescriptor)) {
            if ('op' in row) {
              syncRows.push({ committed: Boolean(row['committed']) })
            }
          }

          return { getResult: appendResult ?? (async () => ({})) }
        },
        close: () => {
          writersClosed++
        },
      })) as ProtoWriterFactory,
    }

    return {
      bq,
      writer,
      calls,
      settings,
      syncRows,
      writersClosed: () => writersClosed,
    }
  }

  function blockStream(url: string) {
    return evmPortalStream({
      id: 'test-pipe',
      portal: { url, maxBytes: 1 },
      logger: 'silent',
      outputs: evmQuery()
        .addRange({ from: 1, to: 5 })
        .addFields({ block: { number: true, hash: true, timestamp: true } })
        .build()
        .pipe((blocks) => blocks.map((block) => block.header)),
    })
  }

  const chainOf = (count: number) => Array.from({ length: count }, (_, i) => mockBlock({ number: i + 1 }))

  withPortal(
    'commits the batch in flight, closes its streams, and leaves the writer of the caller open',
    async ({ portal }) => {
      const chain = await portal({ blocks: chainOf(5), blocksPerResponse: 1 })
      const { bq, writer, calls, settings, syncRows, writersClosed } = setup()
      const batches: number[] = []
      const onShutdown = vi.fn(() => {
        expect(writersClosed()).toBeGreaterThan(0)
      })

      const target = bigqueryTarget<{ number: number }[]>({
        client: { bigquery: bq, writer },
        dataset: 'd',
        tables: TABLES,
        settings,
        onData: async ({ store, data }) => {
          batches.push(data[0].number)
          store.insert(
            'events',
            data.map((block) => ({ block_number: block.number })),
          )

          process.emit('SIGTERM', 'SIGTERM')
          await new Promise((resolve) => setTimeout(resolve, 20))
        },
      })

      const run = blockStream(chain.url).pipeTo(target, { shutdown: onShutdown })

      await expect(run).rejects.toBeInstanceOf(PipelineStoppedError)

      expect(batches).toEqual([1])
      // IN_FLIGHT_COMMIT, then COMMITTED: the cursor moved, and only over what the tables acked.
      expect(syncRows.map((row) => row.committed)).toEqual([false, true])
      expect(onShutdown).toHaveBeenCalledTimes(1)
      expect(writersClosed()).toBe(2)
      expect(calls.close).toBe(0)
    },
  )

  withPortal('lets a commit retry through a transient failure during the drain', async ({ portal }) => {
    const chain = await portal({ blocks: chainOf(5), blocksPerResponse: 1 })
    let attempts = 0
    const { bq, writer, settings, syncRows } = setup({
      appendResult: async () => {
        attempts++
        if (attempts === 2) {
          throw Object.assign(new Error('unavailable'), { code: 14 })
        }

        return {}
      },
    })

    const target = bigqueryTarget<{ number: number }[]>({
      client: { bigquery: bq, writer },
      dataset: 'd',
      tables: TABLES,
      settings,
      onData: ({ store, data }) => {
        store.insert(
          'events',
          data.map((block) => ({ block_number: block.number })),
        )

        process.emit('SIGTERM', 'SIGTERM')
      },
    })

    await expect(blockStream(chain.url).pipeTo(target)).rejects.toBeInstanceOf(PipelineStoppedError)

    expect(attempts).toBeGreaterThan(3)
    expect(syncRows.map((row) => row.committed).slice(-1)).toEqual([true])
  })

  withPortal('reports a commit that outlasts the budget, with no COMMITTED row', async ({ portal }) => {
    const chain = await portal({ blocks: chainOf(5), blocksPerResponse: 1 })
    let appends = 0
    const { bq, writer, settings, syncRows } = setup({
      appendResult: () => {
        appends++

        return appends === 1 ? Promise.resolve({}) : new Promise(() => {})
      },
    })

    const target = bigqueryTarget<{ number: number }[]>({
      client: { bigquery: bq, writer },
      dataset: 'd',
      tables: TABLES,
      settings,
      onData: ({ store, data }) => {
        store.insert(
          'events',
          data.map((block) => ({ block_number: block.number })),
        )

        process.emit('SIGTERM', 'SIGTERM')
      },
    })

    const run = blockStream(chain.url).pipeTo(target, { shutdown: { timeout: '50ms' } })

    await expect(run).rejects.toBeInstanceOf(PipelineShutdownTimeoutError)
    expect(syncRows.map((row) => row.committed)).toEqual([false])
  })

  withPortal('stops during startup without reading the portal', async ({ portal }) => {
    const chain = await portal({ blocks: chainOf(5) })
    const { bq, writer, settings, syncRows } = setup()

    const target = bigqueryTarget<{ number: number }[]>({
      client: { bigquery: bq, writer },
      dataset: 'd',
      tables: TABLES,
      settings,
      onStart: () => {
        process.emit('SIGTERM', 'SIGTERM')
      },
      onData: () => {},
    })

    await expect(blockStream(chain.url).pipeTo(target)).rejects.toBeInstanceOf(PipelineStoppedError)

    expect(chain.requests).toEqual([])
    expect(syncRows).toEqual([])
  })

  it('closes its streams on a natural end too, and the writer of the caller stays open', async () => {
    const { bq, writer, calls, settings, writersClosed } = setup()

    const target = bigqueryTarget<unknown>({
      client: { bigquery: bq, writer },
      dataset: 'd',
      tables: TABLES,
      settings,
      onData: ({ store, data }) => {
        store.insert('events', [data as Record<string, unknown>])
      },
    })

    async function* read() {
      yield { data: { block_number: 10, tx_hash: '0xa' }, ctx: makeBatchContext(cursor(10)) }
    }

    await writeAll(target, read)

    expect(writersClosed()).toBe(2)
    expect(calls.close).toBe(0)
  })
})

describe('bigqueryTarget — commit metrics', () => {
  let writerSetup: ReturnType<typeof makeWriter>
  let bqSetup: ReturnType<typeof makeBigQuery>

  beforeEach(() => {
    writerSetup = makeWriter()
    bqSetup = makeBigQuery()
  })

  afterEach(() => {
    // Restore real timers BEFORE clearing other mocks — `vi.restoreAllMocks` doesn't undo
    // `vi.useFakeTimers()`. Without this, the lag test below leaves frozen Date.now() in
    // place and any subsequent test that relies on real wallclock (e.g. the duration test
    // asserting `>= 0` only by accident) silently degrades.
    vi.useRealTimers()
    vi.restoreAllMocks()
  })

  function buildTarget(opts?: {
    onData?: (ctx: { store: BigQueryWriter; data: unknown; ctx: unknown }) => void | Promise<void>
    protoWriterFactory?: ProtoWriterFactory
  }) {
    return bigqueryTarget<unknown>({
      client: { bigquery: bqSetup.bq, writer: writerSetup.writer },
      dataset: 'd',
      tables: TABLES,
      settings: { protoWriterFactory: opts?.protoWriterFactory ?? fakeProtoWriterFactory },
      onData: opts?.onData ?? (() => {}),
    })
  }

  it('observes block_to_commit_lag using commit-ack wallclock minus block.timestamp (seconds)', async () => {
    // Pin wallclock so commit_end_ms is deterministic; the lag observation is
    // commit_end_seconds - cursor.timestamp_seconds. Setting commit_end at epoch 1_700_000_005 and
    // the block timestamp at 1_700_000_000 should yield exactly 5s of lag.
    vi.useFakeTimers()
    vi.setSystemTime(new Date(1_700_000_005 * 1000))

    const metrics = mockMetricsServer()
    const target = buildTarget({
      onData: async ({ store, data }) => {
        store.insert('events', [data as Record<string, unknown>])
      },
    })

    async function* read() {
      yield {
        data: { block_number: 10, tx_hash: '0xa' },
        ctx: makeBatchContext({ number: 10, hash: '0xa', timestamp: 1_700_000_000 }, [], 0, metrics),
      }
    }
    await writeAll(target, read)

    const histogram = metrics.histogram('sqd_bigquery_block_to_commit_lag_seconds')
    expect(histogram.observations).toEqual([5])
  })

  it('skips block_to_commit_lag observation when cursor.timestamp is missing', async () => {
    // Cursor timestamp is optional — emitting `now − 0` would put a 50+ year lag into the
    // histogram and ruin the rate(...) bucket counts. Better to skip the observation.
    const metrics = mockMetricsServer()
    const target = buildTarget({
      onData: async ({ store, data }) => {
        store.insert('events', [data as Record<string, unknown>])
      },
    })

    async function* read() {
      // cursor() helper returns { number, hash } — no timestamp by design.
      yield { data: { block_number: 10, tx_hash: '0xa' }, ctx: makeBatchContext(cursor(10), [], 0, metrics) }
    }
    await writeAll(target, read)

    const histogram = metrics.histogram('sqd_bigquery_block_to_commit_lag_seconds')
    expect(histogram.observations).toEqual([])
  })

  it('normalizes millisecond and rejects out-of-range block timestamps', async () => {
    vi.useFakeTimers()
    vi.setSystemTime(new Date(1_700_000_005 * 1000))

    const metrics = mockMetricsServer()
    const target = buildTarget({
      onData: async ({ store, data }) => {
        store.insert('events', [data as Record<string, unknown>])
      },
    })

    async function* read() {
      // tron and substrate declare epoch ms; verbatim subtraction would read ~-1.7e12.
      yield {
        data: { block_number: 10, tx_hash: '0xa' },
        ctx: makeBatchContext({ number: 10, hash: '0xa', timestamp: 1_700_000_000_000 }, [], 0, metrics),
      }
      // Above 2^53 — tron's portal emits these, and one would freeze `_sum` permanently.
      yield {
        data: { block_number: 11, tx_hash: '0xb' },
        ctx: makeBatchContext({ number: 11, hash: '0xb', timestamp: Number('639208360527210660') }, [], 0, metrics),
      }
    }
    await writeAll(target, read)

    expect(metrics.histogram('sqd_bigquery_block_to_commit_lag_seconds').observations).toEqual([5])
  })

  it('observes commit_duration once per batch', async () => {
    // Two batches → two observations on the same registered histogram. We don't pin values
    // (that's wallclock-dependent and brittle); we just assert count and non-negativity.
    const metrics = mockMetricsServer()
    const target = buildTarget({
      onData: async ({ store, data }) => {
        store.insert('events', [data as Record<string, unknown>])
      },
    })

    async function* read() {
      yield { data: { block_number: 10, tx_hash: '0xa' }, ctx: makeBatchContext(cursor(10), [], 0, metrics) }
      yield { data: { block_number: 11, tx_hash: '0xb' }, ctx: makeBatchContext(cursor(11), [], 0, metrics) }
    }
    await writeAll(target, read)

    const histogram = metrics.histogram('sqd_bigquery_commit_duration_seconds')
    expect(histogram.observations).toHaveLength(2)
    for (const v of histogram.observations) expect(v).toBeGreaterThanOrEqual(0)
  })

  it('classifies AppendRows failures into append_errors_total{kind}', async () => {
    // Inject a fake writer that rejects with a gRPC RESOURCE_EXHAUSTED (code 8). The
    // classifier must label this as "resource_exhausted" and the counter must increment by 1.
    // Using doWithRetry's transient retry: code 8 is retried up to 8 times before bubbling —
    // we want a NON-transient code here so the failure surfaces immediately to the metric path.
    // Use code 3 (INVALID_ARGUMENT) which is non-retried and maps to "invalid_argument".
    const metrics = mockMetricsServer()
    const failingFactory: ProtoWriterFactory = () => ({
      appendRows: () => ({
        getResult: async () => {
          const err = new Error('schema mismatch') as Error & { code: number }
          err.code = 3
          throw err
        },
      }),
      close: () => {},
    })

    const target = buildTarget({
      onData: async ({ store, data }) => {
        store.insert('events', [data as Record<string, unknown>])
      },
      protoWriterFactory: failingFactory,
    })

    async function* read() {
      yield {
        data: { block_number: 10, tx_hash: '0xa' },
        ctx: makeBatchContext({ number: 10, hash: '0xa', timestamp: 1_700_000_000 }, [], 0, metrics),
      }
    }
    await expect(writeAll(target, read)).rejects.toThrow(/schema mismatch/)

    const counter = metrics.counter('sqd_bigquery_append_errors_total')
    // Exactly one increment, labeled with the pipe id and the classified kind.
    expect(counter.calls).toHaveLength(1)
    expect(counter.calls[0]).toEqual({ labels: { id: 'test-pipe', kind: 'invalid_argument' }, value: 1 })

    // The success-path observations must NOT fire when the commit threw.
    expect(metrics.histogram('sqd_bigquery_commit_duration_seconds').observations).toEqual([])
    expect(metrics.histogram('sqd_bigquery_block_to_commit_lag_seconds').observations).toEqual([])
  })

  it('reuses the same Histogram/Counter handles across batches (lazy registration cached)', async () => {
    // The metrics-server interface returns the same registered metric on duplicate names; we
    // also cache the handles in a closure variable so we don't re-resolve on every batch. Two
    // batches → exactly one registered histogram with two observations on it.
    const metrics = mockMetricsServer()
    const target = buildTarget({
      onData: async ({ store, data }) => {
        store.insert('events', [data as Record<string, unknown>])
      },
    })

    async function* read() {
      yield {
        data: { block_number: 10, tx_hash: '0xa' },
        ctx: makeBatchContext({ number: 10, hash: '0xa', timestamp: 1_700_000_000 }, [], 0, metrics),
      }
      yield {
        data: { block_number: 11, tx_hash: '0xb' },
        ctx: makeBatchContext({ number: 11, hash: '0xb', timestamp: 1_700_000_001 }, [], 0, metrics),
      }
    }
    await writeAll(target, read)

    const lag = metrics.histogram('sqd_bigquery_block_to_commit_lag_seconds')
    expect(lag.observations).toHaveLength(2)
    // Single registered histogram for the metric name (no duplicates from re-registration).
    expect(metrics.keys().filter((k) => k === 'sqd_bigquery_block_to_commit_lag_seconds')).toHaveLength(1)
  })

  it('does not observe duration/lag when WAL post-commit fails (no phantom success)', async () => {
    // Per-batch AppendRows order:
    //   1. saveCommitPre  → IN_FLIGHT_COMMIT row on /sync   (call 1)
    //   2. commitBatch    → data row on /events             (call 2)
    //   3. saveCommitPost → COMMITTED row on /sync          (call 3)
    // Failing call 3 leaves the batch uncommitted from the recovery POV (next getCursor()
    // re-runs the bounded DELETE for the in-flight range). The success metrics MUST NOT
    // observe — otherwise the dashboard shows a happy commit lag for a batch that wasn't.
    const metrics = mockMetricsServer()
    let appendCalls = 0
    // Use a NON-transient code so doWithRetry doesn't retry past the failure — code 3
    // (INVALID_ARGUMENT) is fatal in `isTransientError`, so the first throw on call 3
    // propagates immediately.
    const failOnPostCommit: ProtoWriterFactory = () => ({
      appendRows: () => ({
        getResult: async () => {
          appendCalls++
          if (appendCalls === 3) {
            const err = new Error('post-commit broke') as Error & { code: number }
            err.code = 3
            throw err
          }
          return { acked: true }
        },
      }),
      close: () => {},
    })

    const target = buildTarget({
      onData: async ({ store, data }) => {
        store.insert('events', [data as Record<string, unknown>])
      },
      protoWriterFactory: failOnPostCommit,
    })

    async function* read() {
      yield {
        data: { block_number: 10, tx_hash: '0xa' },
        ctx: makeBatchContext({ number: 10, hash: '0xa', timestamp: 1_700_000_000 }, [], 0, metrics),
      }
    }
    await expect(writeAll(target, read)).rejects.toThrow(/post-commit broke/)

    // Error counter increments — trackBqErrors classifies the post-commit gRPC failure.
    const counter = metrics.counter('sqd_bigquery_append_errors_total')
    expect(counter.calls).toEqual([{ labels: { id: 'test-pipe', kind: 'invalid_argument' }, value: 1 }])

    // Success-path histograms stay empty: post-commit never returned, so we never reached
    // the observe() calls. This is the central regression check — moving observe() before
    // saveCommitPost would silently fail this test.
    expect(metrics.histogram('sqd_bigquery_commit_duration_seconds').observations).toEqual([])
    expect(metrics.histogram('sqd_bigquery_block_to_commit_lag_seconds').observations).toEqual([])
  })
})

// -----------------------------------------------------------------------------
// BigQuerySyncState — crash recovery (the "no permanent corruption" keystone)
// -----------------------------------------------------------------------------

describe('BigQuerySyncState — crash recovery on getCursor', () => {
  // The lifecycle paths above all seed `committed: true` rows. The recovery code path runs
  // when `committed: false` is the latest row — i.e. process crashed between IN_FLIGHT and
  // COMMITTED markers. This block exercises the three branches:
  //   - (op=commit, committed=false)   → re-DELETE the in-flight write range
  //   - (op=rollback, committed=false) → re-DELETE the in-flight rollback range
  //   - range_low/high IS NULL on an in-flight row → CORRUPT_INFLIGHT_ROW

  function makeRecoveryFixture(latestRow: {
    op: 'commit' | 'rollback'
    committed: boolean
    range_low: number | null
    range_high: number | null
    cursorBlock?: number
    finalized?: { number: number; hash: string } | null
  }) {
    const writer = makeWriter().writer
    const { bq, dmlCalls } = makeBigQuery({
      queryRows: [
        {
          id: 'stream',
          op: latestRow.op,
          current: latestRow.cursorBlock != null ? JSON.stringify(cursor(latestRow.cursorBlock)) : null,
          finalized: latestRow.finalized != null ? JSON.stringify(latestRow.finalized) : null,
          rollback_chain: '[]',
          range_low: latestRow.range_low,
          range_high: latestRow.range_high,
          committed: latestRow.committed,
          timestamp: '2025-01-01T00:00:00Z',
          timestamp_micros: 1_735_689_600_000_000,
        },
      ],
    })
    const store = new BigQueryWriter(bq, writer, {
      projectId: 'p',
      dataset: 'd',
      trackedTables: TABLES,
      syncTable: { dataset: 'd', table: 'sync' },
      protoWriterFactory: fakeProtoWriterFactory,
    })
    const state = new BigQuerySyncState({
      store,
      bigquery: bq,
      trackedTables: TABLES.map((t) => ({
        table: t.table,
        fqn: `p.d.${t.table}`,
        blockNumberColumn: t.blockNumberColumn,
      })),
      options: { projectId: 'p', dataset: 'd' },
    })

    return { state, dmlCalls }
  }

  it('on (commit, false): DELETEs [range_low, range_high] from every tracked table and returns pre-batch cursor', async () => {
    const { state, dmlCalls } = makeRecoveryFixture({
      op: 'commit',
      committed: false,
      range_low: 100,
      range_high: 199,
      cursorBlock: 99, // pre-batch cursor recorded in the IN_FLIGHT row
    })

    const cur = await state.getCursor({ logger: testLogger() })

    // Recovery DELETE fired for every tracked table over the in-flight range.
    expect(dmlCalls).toHaveLength(TABLES.length)
    for (const call of dmlCalls) {
      expect(call.sql).toMatch(/DELETE FROM/)
      expect(call.params).toMatchObject({ low: 100, high: 199 })
    }
    // Cursor returned is the PRE-batch position (99), not the in-flight high (199).
    expect(cur?.latest?.number).toBe(99)
    // No finalized head was stored on this in-flight row.
    expect(cur?.finalized).toBeNull()
  })

  it('on (commit, false): hands the persisted finalized head back on the recovery path', async () => {
    const { state } = makeRecoveryFixture({
      op: 'commit',
      committed: false,
      range_low: 100,
      range_high: 199,
      cursorBlock: 99,
      finalized: { number: 90, hash: '0x90' },
    })

    const cur = await state.getCursor({ logger: testLogger() })

    // The recovery branch returns the same TargetState shape as the committed branch, including
    // the persisted finalized head so the source can re-seed its watermark after the crash.
    expect(cur?.latest?.number).toBe(99)
    expect(cur?.finalized).toEqual({ number: 90, hash: '0x90' })
  })

  it('on (rollback, false): re-runs the bounded DELETEs idempotently and returns the safe cursor', async () => {
    const { state, dmlCalls } = makeRecoveryFixture({
      op: 'rollback',
      committed: false,
      range_low: 51,
      range_high: 100,
      cursorBlock: 50, // safe cursor from the original fork
    })

    const cur = await state.getCursor({ logger: testLogger() })

    expect(dmlCalls).toHaveLength(TABLES.length)
    for (const call of dmlCalls) {
      expect(call.params).toMatchObject({ low: 51, high: 100 })
    }
    expect(cur?.latest?.number).toBe(50)
  })

  it('throws CORRUPT_INFLIGHT_ROW when the in-flight row has NULL range_low / range_high', async () => {
    const { state, dmlCalls } = makeRecoveryFixture({
      op: 'commit',
      committed: false,
      range_low: null,
      range_high: null,
    })

    await expect(state.getCursor({ logger: testLogger() })).rejects.toThrow(
      /sync row in commit IN_FLIGHT state has invalid range_low\/range_high/,
    )
    await expect(state.getCursor({ logger: testLogger() })).rejects.toMatchObject({
      code: BIGQUERY_ERROR_CODES.CORRUPT_INFLIGHT_ROW,
    })
    expect(dmlCalls).toEqual([])
  })
})

// -----------------------------------------------------------------------------
// bigqueryTarget — fork lifecycle orchestration
// -----------------------------------------------------------------------------

describe('bigqueryTarget — fork lifecycle', () => {
  let writerSetup: ReturnType<typeof makeWriter>
  let bqSetup: ReturnType<typeof makeBigQuery>

  beforeEach(() => {
    writerSetup = makeWriter()
    bqSetup = makeBigQuery()
  })

  afterEach(() => vi.restoreAllMocks())

  it('returns null when state.fork has no common ancestor (deep fork beyond rollback chain)', async () => {
    const target = bigqueryTarget<unknown>({
      client: { bigquery: bqSetup.bq, writer: writerSetup.writer },
      dataset: 'd',
      tables: TABLES,
      settings: { protoWriterFactory: fakeProtoWriterFactory },
      onData: () => {},
    })

    // No prior sync rows → fork can't resolve a safe cursor.
    const result = await target.resolveFork!([cursor(5, 'BAD')])
    expect(result).toBeNull()
  })

  it('writes IN_FLIGHT_ROLLBACK BEFORE invoking onBeforeRollback (crash-safety ordering)', async () => {
    // The user's onBeforeRollback hook can perform DML; if the WAL row hadn't been written
    // first, a crash inside the hook would leave that DML permanent with no recovery info.
    // We assert: the IN_FLIGHT_ROLLBACK sync row is committed before onBeforeRollback runs.
    bqSetup = makeBigQuery({
      queryRows: [
        {
          id: 'stream',
          op: 'commit',
          current: JSON.stringify(cursor(10, '0x10')),
          finalized: null,
          rollback_chain: JSON.stringify([cursor(10, '0x10')]),
          range_low: null,
          range_high: null,
          committed: true,
          timestamp: '2025-01-01T00:00:00Z',
          timestamp_micros: 1_735_689_600_000_000,
        },
      ],
    })
    let syncStreamOpenedAtHookEntry = false
    const target = bigqueryTarget<unknown>({
      client: { bigquery: bqSetup.bq, writer: writerSetup.writer },
      dataset: 'd',
      tables: TABLES,
      settings: { protoWriterFactory: fakeProtoWriterFactory },
      onData: () => {},
      onBeforeRollback: () => {
        // Committed streams open lazily on first write — by the time the hook fires the
        // sync stream must have been opened (the IN_FLIGHT_ROLLBACK row went through it).
        syncStreamOpenedAtHookEntry = writerSetup.calls.createWriteStream.some((p) => p.endsWith('/sync'))
      },
    })
    await target.resolveFork!([cursor(10, '0x10'), cursor(11, 'BAD11')])
    expect(syncStreamOpenedAtHookEntry).toBe(true) // IN_FLIGHT_ROLLBACK already written when hook fires
  })

  it('on successful fork: IN_FLIGHT_ROLLBACK → onBeforeRollback → DELETEs → ROLLED_BACK → onAfterRollback', async () => {
    const events: string[] = []

    // Seed sync table with a committed row that gives us a common ancestor.
    bqSetup = makeBigQuery({
      queryRows: [
        {
          id: 'stream',
          op: 'commit',
          current: JSON.stringify(cursor(10, '0x10')),
          finalized: null,
          rollback_chain: JSON.stringify([cursor(10, '0x10')]),
          range_low: null,
          range_high: null,
          committed: true,
          timestamp: '2025-01-01T00:00:00Z',
          timestamp_micros: 1_735_689_600_000_000,
        },
      ],
    })

    const target = bigqueryTarget<unknown>({
      client: { bigquery: bqSetup.bq, writer: writerSetup.writer },
      dataset: 'd',
      tables: TABLES,
      settings: { protoWriterFactory: fakeProtoWriterFactory },
      onData: () => {},
      onBeforeRollback: () => {
        events.push('before')
      },
      onAfterRollback: () => {
        events.push('after')
      },
    })

    const result = await target.resolveFork!([cursor(10, '0x10'), cursor(11, 'BAD11')])
    expect(result?.hash).toBe('0x10')

    // The DELETE-then-mark cycle ran:
    //   - IN_FLIGHT_ROLLBACK sync write (creates sync stream on first use)
    //   - per-table DELETEs via createQueryJob
    //   - ROLLED_BACK sync write (reuses the same long-lived sync stream)
    expect(bqSetup.dmlCalls.length).toBe(TABLES.length) // one DELETE per tracked table
    const syncCreates = writerSetup.calls.createWriteStream.filter((p) => p.endsWith('/sync'))
    expect(syncCreates).toHaveLength(1) // sync stream opened once for both rollback rows

    expect(events).toEqual(['before', 'after'])
  })

  it("a fork keeps the last commit's floor in its rollback rows (INV-12)", async () => {
    // getCursor seeds the source's monotonic watermark from the latest WAL row, so a rollback
    // row with a null floor loses the floor across a crash between saveRollbackPost and the
    // next saveCommitPost. The committed row holds the floor at 3; the fork must carry it.
    bqSetup = makeBigQuery({
      queryRows: [
        {
          id: 'stream',
          op: 'commit',
          current: JSON.stringify(cursor(10, '0x10')),
          finalized: JSON.stringify(cursor(3, '0x3')),
          rollback_chain: JSON.stringify([
            cursor(5, '0x5'),
            cursor(6, '0x6'),
            cursor(7, '0x7'),
            cursor(8, '0x8'),
            cursor(9, '0x9'),
            cursor(10, '0x10'),
          ]),
          range_low: null,
          range_high: null,
          committed: true,
          timestamp: '2025-01-01T00:00:00Z',
          timestamp_micros: 1_735_689_600_000_000,
        },
      ],
    })

    const syncRows: Record<string, unknown>[] = []
    const target = bigqueryTarget<unknown>({
      client: { bigquery: bqSetup.bq, writer: writerSetup.writer },
      dataset: 'd',
      tables: TABLES,
      settings: {
        protoWriterFactory: ({ protoDescriptor }) => ({
          appendRows: ({ serializedRows }) => {
            for (const row of decodeProtoRows(serializedRows, protoDescriptor)) {
              if ('op' in row) syncRows.push(row)
            }
            return { getResult: async () => ({}) }
          },
          close: () => {},
        }),
      },
      onData: () => {},
    })

    // The pipe's order: write() runs getCursor — which adopts the persisted floor — before
    // any fork can arrive, so an empty read stands in for the batches before the fork.
    await writeAll(target, async function* () {})
    await target.resolveFork!([cursor(5, '0x5'), cursor(6, '0xB6'), cursor(7, '0xB7')])

    const rollbacks = syncRows.filter((row) => row['op'] === 'rollback')
    expect(rollbacks).toHaveLength(2)
    for (const row of rollbacks) {
      expect(row['finalized']).toBe(JSON.stringify(cursor(3, '0x3')))
    }
  })

  it('does not call onAfterRollback if state.fork returns null', async () => {
    const onAfterRollback = vi.fn()
    const target = bigqueryTarget<unknown>({
      client: { bigquery: bqSetup.bq, writer: writerSetup.writer },
      dataset: 'd',
      tables: TABLES,
      settings: { protoWriterFactory: fakeProtoWriterFactory },
      onData: () => {},
      onAfterRollback,
    })

    await target.resolveFork!([cursor(5, 'BAD')])
    expect(onAfterRollback).not.toHaveBeenCalled()
  })

  it('after a fork, the first reprocessed batch anchors its WAL range/cursor to the safe cursor, not the stale pre-fork cursor', async () => {
    // Regression (data integrity): fork() rewinds the stream to a safe cursor S below the pre-fork
    // committed cursor P and DELETEs (S, upper]. write() tracks previousCursor in a closure fork()
    // cannot reach; if it stays at P, the first reprocessed batch writes an IN_FLIGHT_COMMIT row
    // with current=P and range_low=P+1. On a crash mid-batch, getCursor recovery then rewinds to P
    // and — since range_low > range_high — skips the cleanup DELETE, permanently gapping blocks
    // S+1..P and orphaning the partial write. The fix makes write() adopt the fork's safe cursor,
    // so the row anchors to S (current=S, range_low=S+1, range_low <= range_high).

    // Committed row: getCursor resumes at P=10, and its rollback chain lets the fork resolve a
    // common ancestor at S=5.
    const chain = [
      cursor(5, '0x5'),
      cursor(6, '0x6'),
      cursor(7, '0x7'),
      cursor(8, '0x8'),
      cursor(9, '0x9'),
      cursor(10, '0x10'),
    ]
    bqSetup = makeBigQuery({
      queryRows: [
        {
          id: 'stream',
          op: 'commit',
          current: JSON.stringify(cursor(10, '0x10')),
          finalized: null,
          rollback_chain: JSON.stringify(chain),
          range_low: null,
          range_high: null,
          committed: true,
          timestamp: '2025-01-01T00:00:00Z',
          timestamp_micros: 1_735_689_600_000_000,
        },
      ],
    })

    // Capture every WAL sync row appended (the `op` field is present on sync rows, absent on data
    // rows) so we can inspect the reprocessed batch's IN_FLIGHT_COMMIT row.
    const syncRows: Record<string, unknown>[] = []
    const target = bigqueryTarget<unknown>({
      client: { bigquery: bqSetup.bq, writer: writerSetup.writer },
      dataset: 'd',
      tables: TABLES,
      settings: {
        protoWriterFactory: ({ protoDescriptor }) => ({
          appendRows: ({ serializedRows }) => {
            for (const row of decodeProtoRows(serializedRows, protoDescriptor)) {
              if ('op' in row) syncRows.push(row)
            }
            return { getResult: async () => ({}) }
          },
          close: () => {},
        }),
      },
      onData: async ({ store, data }) => {
        store.insert('events', [data as Record<string, unknown>])
      },
    })

    // The new canonical chain diverges from ours above block 5 (hashes 0xB6..0xB10), so the fork
    // resolves the safe cursor to block 5.
    const canonicalBlocks = [
      cursor(5, '0x5'),
      cursor(6, '0xB6'),
      cursor(7, '0xB7'),
      cursor(8, '0xB8'),
      cursor(9, '0xB9'),
      cursor(10, '0xB10'),
    ]

    async function* read() {
      // The reorg fires while write()'s for-await is suspended, before the first reprocessed batch.
      const safe = await target.resolveFork!(canonicalBlocks)
      expect(safe?.number).toBe(5) // fork resolved to S=5

      // First reprocessed batch on the new chain, ending at block 7 (S=5 < 7 <= P=10).
      yield {
        data: { block_number: 6, tx_hash: '0x6-new' },
        ctx: makeBatchContext(cursor(7, '0x7-new'), [cursor(6, '0x6-new'), cursor(7, '0x7-new')], 0),
      }
    }

    await writeAll(target, read)

    // Among the sync rows (fork's rollback pair, then the batch's commit pair), the first
    // op='commit' row is the reprocessed batch's IN_FLIGHT_COMMIT (pre-commit) row.
    const inFlight = syncRows.find((r) => r['op'] === 'commit') as {
      current: string
      range_low: string | number
      range_high: string | number
    }
    expect(inFlight).toBeDefined()

    // Anchored to the safe cursor S=5, NOT the stale pre-fork P=10.
    expect(JSON.parse(inFlight.current).number).toBe(5)
    // Range floor is S+1=6 (INT64 decodes as a string via protobufjs — coerce to compare).
    expect(Number(inFlight.range_low)).toBe(6)
    expect(Number(inFlight.range_high)).toBe(7)
    // And not inverted: low <= high, so recovery's bounded DELETE actually runs (the bug produced
    // range_low=11 > range_high=7, which recovery skips → the gap).
    expect(Number(inFlight.range_low)).toBeLessThanOrEqual(Number(inFlight.range_high))
  })
})

// -----------------------------------------------------------------------------
// BigQueryWriter — visibility of a slow or failing append
// -----------------------------------------------------------------------------

describe('BigQueryWriter — append reporting', () => {
  /** A logger whose children are itself, so one spy sees every call the store makes. */
  function captureLogger() {
    const logger = {
      warn: vi.fn(),
      info: vi.fn(),
      debug: vi.fn(),
      error: vi.fn(),
      child: () => logger,
    }

    return logger as unknown as Logger & { warn: Mock; info: Mock }
  }

  const EVENTS_TABLE = 'projects/p/datasets/d/tables/events'

  function makeStore(protoWriterFactory: ProtoWriterFactory) {
    const { writer } = makeWriter()
    const { bq } = makeBigQuery()

    const store = new BigQueryWriter(bq, writer, {
      projectId: 'p',
      dataset: 'd',
      trackedTables: TABLES,
      syncTable: { dataset: 'd', table: 'sync' },
      protoWriterFactory,
    })

    return Object.assign(store, { writerClient: writer })
  }

  afterEach(() => {
    vi.useRealTimers()
  })

  it('reports an append that neither succeeds nor fails', async () => {
    // The failure mode that hangs a pipeline forever: `getResult()` has no deadline, so a
    // dropped bidi stream leaves it pending and every layer above just waits on the promise.
    vi.useFakeTimers()

    const logger = captureLogger()
    const store = makeStore(() => ({
      appendRows: () => ({ getResult: () => new Promise(() => {}) }),
      close: () => {},
    }))
    store.bindLogger(logger)

    store.insert('events', [{ block_number: 1, tx_hash: '0xa' }])
    store.commitBatch().catch(() => {})

    await vi.advanceTimersByTimeAsync(15_000)

    expect(logger.warn).toHaveBeenCalledExactlyOnceWith({
      message: `appendRows(${EVENTS_TABLE}, offset=0) has not returned after 15s`,
      table: EVENTS_TABLE,
      offset: 0,
      elapsedMs: 15_000,
    })
  })

  it('says nothing about an append that returns in time', async () => {
    vi.useFakeTimers()

    const logger = captureLogger()
    const store = makeStore(fakeProtoWriterFactory)
    store.bindLogger(logger)

    store.insert('events', [{ block_number: 1, tx_hash: '0xa' }])
    await store.commitBatch()

    await vi.advanceTimersByTimeAsync(60_000)

    expect(logger.warn).not.toHaveBeenCalled()
    expect(logger.info).not.toHaveBeenCalled()
  })

  it('closes out a reported append when it finally returns', async () => {
    vi.useFakeTimers()

    const logger = captureLogger()
    let ack = () => {}
    const store = makeStore(() => ({
      appendRows: () => ({
        getResult: () =>
          new Promise((resolve) => {
            ack = () => resolve({})
          }),
      }),
      close: () => {},
    }))
    store.bindLogger(logger)

    store.insert('events', [{ block_number: 1, tx_hash: '0xa' }])
    const commit = store.commitBatch()

    await vi.advanceTimersByTimeAsync(20_000)
    expect(logger.warn).toHaveBeenCalledOnce()

    ack()
    await commit

    expect(logger.info).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({
        message: `appendRows(${EVENTS_TABLE}, offset=0) returned after 20s`,
        table: EVENTS_TABLE,
        offset: 0,
      }),
    )
  })

  it('does not say an append returned when it failed', async () => {
    // "returned" reads as "succeeded". Logging it on the way out of a failure sends whoever is
    // triaging the hang looking for the next problem instead of at this one.
    vi.useFakeTimers()

    const logger = captureLogger()
    const store = makeStore(() => ({
      appendRows: () => ({
        getResult: () =>
          new Promise((_, reject) => {
            setTimeout(() => reject(Object.assign(new Error('INVALID_ARGUMENT'), { code: 3 })), 20_000)
          }),
      }),
      close: () => {},
    }))
    store.bindLogger(logger)

    store.insert('events', [{ block_number: 1, tx_hash: '0xa' }])
    const commit = store.commitBatch().catch((error) => error)

    await vi.advanceTimersByTimeAsync(20_000)

    expect(await commit).toBeInstanceOf(Error)
    expect(logger.warn).toHaveBeenCalledOnce()
    expect(logger.info).not.toHaveBeenCalled()
  })

  it('does not report an append whose attempts each return in time', async () => {
    // The watchdog is armed per attempt: neither the retry budget's own backoff nor the time
    // spent by earlier attempts may add up into a stall report for a call that is progressing.
    vi.useFakeTimers()

    const logger = captureLogger()
    let attempts = 0
    const store = makeStore(() => ({
      appendRows: () => ({
        getResult: () =>
          new Promise((resolve, reject) => {
            attempts++
            const attempt = attempts

            setTimeout(() => {
              if (attempt < 4) {
                reject(Object.assign(new Error('UNAVAILABLE'), { code: 14 }))
              } else {
                resolve({})
              }
            }, 10_000)
          }),
      }),
      close: () => {},
    }))
    store.bindLogger(logger)

    store.insert('events', [{ block_number: 1, tx_hash: '0xa' }])
    const commit = store.commitBatch()

    await vi.advanceTimersByTimeAsync(60_000)
    await commit

    expect(logger.warn).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({
        message: `appendRows(${EVENTS_TABLE}, offset=0) succeeded after 3 retries`,
      }),
    )
    expect(logger.info).not.toHaveBeenCalled()
  })

  it('reports a transport error the client delivers only as a connection event', async () => {
    // The connection listener exists to keep an EventEmitter throw from killing the process.
    // Swallowing the event as well loses the only signal of a stream that broke without ever
    // rejecting the append.
    const logger = captureLogger()
    const store = makeStore(fakeProtoWriterFactory)
    store.bindLogger(logger)

    store.insert('events', [{ block_number: 1, tx_hash: '0xa' }])
    await store.commitBatch()

    const createStreamConnection = store.writerClient.createStreamConnection as unknown as Mock
    const connection = await createStreamConnection.mock.results[0].value
    const onError = connection.on.mock.calls.find(([event]: [string]) => event === 'error')?.[1]
    onError(Object.assign(new Error('UNAVAILABLE'), { code: 14 }))

    expect(logger.warn).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({
        message: `write stream for ${EVENTS_TABLE} reported a transport error`,
        table: EVENTS_TABLE,
      }),
    )
  })

  it('survives a transport error delivered after the logger has gone', async () => {
    // The listener's whole job is to keep an EventEmitter throw off the process. A write to a
    // log transport already torn down at shutdown throws, and would put it right back.
    const logger = captureLogger()
    const store = makeStore(fakeProtoWriterFactory)
    store.bindLogger(logger)

    store.insert('events', [{ block_number: 1, tx_hash: '0xa' }])
    await store.commitBatch()

    const createStreamConnection = store.writerClient.createStreamConnection as unknown as Mock
    const connection = await createStreamConnection.mock.results[0].value
    const onError = connection.on.mock.calls.find(([event]: [string]) => event === 'error')?.[1]

    logger.warn.mockImplementation(() => {
      throw new Error('log transport is gone')
    })

    expect(() => onError(Object.assign(new Error('UNAVAILABLE'), { code: 14 }))).not.toThrow()
  })

  it('reports a transient append failure once, after the retries have carried it', async () => {
    // One line per call, not per attempt: a commit that spent part of its budget and then
    // succeeded is worth knowing about, eight warnings per hiccup are not.
    let attempts = 0
    const logger = captureLogger()
    const store = makeStore(() => ({
      appendRows: () => ({
        getResult: async () => {
          attempts++
          if (attempts < 3) {
            throw Object.assign(new Error('UNAVAILABLE'), { code: 14 })
          }

          return {}
        },
      }),
      close: () => {},
    }))
    store.bindLogger(logger)

    store.insert('events', [{ block_number: 1, tx_hash: '0xa' }])
    await store.commitBatch()

    expect(logger.warn).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({
        message: `appendRows(${EVENTS_TABLE}, offset=0) succeeded after 2 retries`,
        attempts: 3,
      }),
    )
  })
})

// -----------------------------------------------------------------------------
// bigqueryTarget — opt-in pipelined commits (settings.pipeline = true)
// -----------------------------------------------------------------------------

describe('bigqueryTarget — pipelined commits (settings.pipeline)', () => {
  type SyncWalRow = {
    op: string
    committed: boolean
    current?: string
    range_low?: number | string
    range_high?: number | string
    timestamp?: number | string
  }

  function deferred<T = void>() {
    let resolve!: (value: T) => void
    let reject!: (err: unknown) => void
    const promise = new Promise<T>((res, rej) => {
      resolve = res
      reject = rej
    })

    return { promise, resolve, reject }
  }

  function makePipelinedHarness(
    opts: {
      onDataAppend?: (ctx: {
        call: number
        rows: Record<string, unknown>[]
        offset?: number | string | null
      }) => Promise<unknown>
      onSyncAppend?: (ctx: { call: number; row: SyncWalRow; offset?: number | string | null }) => Promise<unknown>
      queryRows?: unknown[]
    } = {},
  ) {
    const { writer, calls } = makeWriter()
    const { bq, dmlCalls, queryCalls } = makeBigQuery({ queryRows: opts.queryRows })
    const syncRows: SyncWalRow[] = []
    const dataRows: Record<string, unknown>[][] = []
    let dataCall = 0
    let syncCall = 0
    let writersClosed = 0

    const protoWriterFactory: ProtoWriterFactory = ({ protoDescriptor }) => ({
      appendRows: ({ serializedRows }, offset) => {
        const decoded = decodeProtoRows(serializedRows, protoDescriptor)
        const isSync = decoded.length > 0 && 'op' in decoded[0]

        if (isSync) {
          const row = decoded[0] as unknown as SyncWalRow
          syncRows.push(row)
          const call = ++syncCall

          return {
            getResult: () => (opts.onSyncAppend ? opts.onSyncAppend({ call, row, offset }) : Promise.resolve({})),
          }
        }

        dataRows.push(decoded)
        const call = ++dataCall

        return {
          getResult: () =>
            opts.onDataAppend ? opts.onDataAppend({ call, rows: decoded, offset }) : Promise.resolve({}),
        }
      },
      close: () => {
        writersClosed++
      },
    })

    return {
      bq,
      writer,
      calls,
      dmlCalls,
      queryCalls,
      syncRows,
      dataRows,
      protoWriterFactory,
      writersClosed: () => writersClosed,
    }
  }

  it('overlaps batch 2 preparation with batch 1 AppendRows while keeping WAL + commits strictly ordered', async () => {
    const append1Started = deferred()
    const releaseAppend1 = deferred()
    const batch2OnDataDone = deferred()
    const timeline: string[] = []

    const h = makePipelinedHarness({
      onDataAppend: async ({ call }) => {
        timeline.push(`append:start:${call}`)
        if (call === 1) {
          append1Started.resolve()
          await releaseAppend1.promise
        }
        timeline.push(`append:end:${call}`)

        return {}
      },
      onSyncAppend: async ({ row }) => {
        if (!row.committed) {
          // Real WAL pre-commit network RTT: must finish before batch N+1 starts onData so
          // AppendRows(N) is actually dispatched before N+1 occupies the JS thread.
          await new Promise((resolve) => setTimeout(resolve, 10))
        }
        timeline.push(`wal:${row.committed ? 'post' : 'pre'}:${row.range_high ?? row.current}`)

        return {}
      },
    })

    const target = bigqueryTarget<number>({
      client: { bigquery: h.bq, writer: h.writer },
      dataset: 'd',
      tables: TABLES,
      settings: { pipeline: true, protoWriterFactory: h.protoWriterFactory },
      onData: async ({ store, data }) => {
        timeline.push(`onData:${data}`)
        store.insert('events', [{ block_number: data, tx_hash: `0x${data}` }])
        if (data === 20) {
          batch2OnDataDone.resolve()
        }
      },
    })

    const run = writeAll(target, async function* () {
      yield { data: 10, ctx: makeBatchContext(cursor(10), [], 1) }
      // Yield batch 2 immediately after batch 1's commit is launched.
      yield { data: 20, ctx: makeBatchContext(cursor(20), [], 1) }
      yield { data: 30, ctx: makeBatchContext(cursor(30), [], 1) }
    })

    // Wait until batch 1's AppendRows is paused in flight.
    await append1Started.promise
    // Batch 2's onData MUST run BEFORE batch 1's AppendRows finishes (proves overlap!).
    await batch2OnDataDone.promise

    // Batch 2's WAL pre-commit MUST NOT have been issued yet while batch 1 is still committing.
    expect(h.syncRows).toHaveLength(1)
    expect(h.syncRows[0]).toMatchObject({ op: 'commit', committed: false, range_low: '1', range_high: '10' })

    // Release batch 1 and let all 3 batches finish.
    releaseAppend1.resolve()
    await run

    // Exact WAL total order: pre(1), post(1), pre(2), post(2), pre(3), post(3).
    expect(h.syncRows.map((r) => [r.op, r.committed, r.range_low ?? null, r.range_high ?? null])).toEqual([
      ['commit', false, '1', '10'],
      ['commit', true, null, null],
      ['commit', false, '11', '20'],
      ['commit', true, null, null],
      ['commit', false, '21', '30'],
      ['commit', true, null, null],
    ])

    // Monotonic timestamps across all WAL rows.
    const timestamps = h.syncRows.map((r) => Number(r.timestamp))
    for (let i = 1; i < timestamps.length; i++) {
      expect(timestamps[i]).toBeGreaterThan(timestamps[i - 1])
    }

    // Confirm wal:pre:10 finished BEFORE onData:20 started, AND onData:20 ran BEFORE append:end:1.
    expect(timeline.indexOf('wal:pre:10')).toBeLessThan(timeline.indexOf('onData:20'))
    expect(timeline.indexOf('onData:20')).toBeGreaterThan(-1)
    expect(timeline.indexOf('onData:20')).toBeLessThan(timeline.indexOf('append:end:1'))
  })

  it('waits for an in-flight commit before resolveFork computes upper and executes fork DELETEs', async () => {
    const append1Started = deferred()
    const releaseAppend1 = deferred()
    const timeline: string[] = []
    let forkResolved = false

    const h = makePipelinedHarness({
      onDataAppend: async ({ call }) => {
        timeline.push(`append:start:${call}`)
        if (call === 1) {
          append1Started.resolve()
          await releaseAppend1.promise
        }
        timeline.push(`append:end:${call}`)

        return {}
      },
      onSyncAppend: async ({ row }) => {
        timeline.push(`wal:${row.op}:${row.committed ? 'post' : 'pre'}`)

        return {}
      },
    })

    // state.fork queries committed sync rows; return batch 1's rollback chain once committed.
    ;(h.bq.query as unknown as Mock).mockImplementation(async ({ query }: { query: string }) => {
      if (query.includes('FROM `p.d.sync`') && query.includes('committed')) {
        return [
          [
            {
              op: 'commit',
              committed: true,
              current: JSON.stringify(cursor(10)),
              finalized: JSON.stringify(cursor(5)),
              rollback_chain: JSON.stringify([cursor(6), cursor(7), cursor(8), cursor(9), cursor(10)]),
              timestamp: 1000,
            },
          ],
        ]
      }

      return [[]]
    })

    const target = bigqueryTarget<number>({
      client: { bigquery: h.bq, writer: h.writer },
      dataset: 'd',
      tables: TABLES,
      settings: { pipeline: true, protoWriterFactory: h.protoWriterFactory },
      onData: ({ store, data }) => {
        store.insert('events', [{ block_number: data }])
      },
      onBeforeRollback: ({ cursor: safe }) => {
        timeline.push(`beforeRollback:${safe.number}`)
      },
      onAfterRollback: ({ cursor: safe }) => {
        timeline.push(`afterRollback:${safe.number}`)
      },
    })

    const run = writeAll(target, async function* () {
      yield { data: 10, ctx: makeBatchContext(cursor(10), [cursor(6), cursor(7), cursor(8), cursor(9), cursor(10)], 1) }

      // Simulate Portal 409 arriving while batch 1's AppendRows is still in flight.
      await append1Started.promise
      const forkPromise = target.resolveFork!([cursor(5), cursor(6), cursor(7, '0x7b')]).then((safe) => {
        forkResolved = true

        return safe
      })

      // Give microtasks a chance to run: resolveFork MUST stay blocked until batch 1 commits.
      await new Promise((resolve) => setTimeout(resolve, 15))
      expect(forkResolved).toBe(false)
      expect(h.dmlCalls.filter((c) => c.sql.includes('DELETE FROM `p.d.events`'))).toHaveLength(0)

      releaseAppend1.resolve()
      const safe = await forkPromise
      expect(safe).toEqual(cursor(6))

      // Post-fork canonical batch must anchor on safeCursor (6) → range [7, 8].
      yield { data: 8, ctx: makeBatchContext(cursor(8, '0x8b'), [cursor(7, '0x7b'), cursor(8, '0x8b')], 1) }
    })

    await run

    // Batch 1 finished wal post-commit BEFORE rollback started.
    expect(timeline.indexOf('wal:commit:post')).toBeLessThan(timeline.indexOf('wal:rollback:pre'))
    expect(timeline.indexOf('wal:rollback:pre')).toBeLessThan(timeline.indexOf('beforeRollback:6'))

    // Fork DELETE covered up through batch 1's block 10 (not stale 0).
    const eventsDelete = h.dmlCalls.find((c) => c.sql.includes('DELETE FROM `p.d.events`'))
    expect(eventsDelete?.params).toEqual({ safe: 6, upper: 10 })

    // Post-fork batch anchored at low=7, high=8.
    const postForkPre = h.syncRows.find((r) => r.op === 'commit' && !r.committed && r.range_low === '7')
    expect(postForkPre).toMatchObject({ range_low: '7', range_high: '8' })
  })

  it('aborts cleanly without writing WAL pre-commit for batch 2 when batch 1 AppendRows fails', async () => {
    const append1Started = deferred()
    const failAppend1 = deferred()
    const batch2Prepared = deferred()
    let iteratorClosed = false

    const h = makePipelinedHarness({
      onDataAppend: async ({ call }) => {
        if (call === 1) {
          append1Started.resolve()
          await failAppend1.promise
          throw Object.assign(new Error('invalid schema'), { code: 3 })
        }

        return {}
      },
    })

    const target = bigqueryTarget<number>({
      client: { bigquery: h.bq, writer: h.writer },
      dataset: 'd',
      tables: TABLES,
      settings: { pipeline: true, protoWriterFactory: h.protoWriterFactory },
      onData: ({ store, data }) => {
        store.insert('events', [{ block_number: data }])
        if (data === 20) {
          batch2Prepared.resolve()
        }
      },
    })

    const unhandled: unknown[] = []
    const onUnhandled = (reason: unknown) => unhandled.push(reason)
    process.on('unhandledRejection', onUnhandled)

    try {
      const run = writeAll(target, async function* () {
        try {
          yield { data: 10, ctx: makeBatchContext(cursor(10), [], 1) }
          yield { data: 20, ctx: makeBatchContext(cursor(20), [], 1) }
          yield { data: 30, ctx: makeBatchContext(cursor(30), [], 1) }
        } finally {
          iteratorClosed = true
        }
      })

      await append1Started.promise
      await batch2Prepared.promise
      failAppend1.resolve()

      await expect(run).rejects.toThrow('invalid schema')
      // Only batch 1 wrote WAL pre-commit; batch 2 never touched BigQuery.
      expect(h.syncRows).toHaveLength(1)
      expect(h.syncRows[0]).toMatchObject({ range_low: '1', range_high: '10', committed: false })
      expect(iteratorClosed).toBe(true)
      expect(unhandled).toEqual([])
    } finally {
      process.off('unhandledRejection', onUnhandled)
    }
  })

  it('fails fast when an in-flight commit rejects while waiting on an idle Portal stream', async () => {
    const failAppend1 = deferred()

    const h = makePipelinedHarness({
      onDataAppend: async () => {
        await failAppend1.promise
        throw Object.assign(new Error('fatal append failure'), { code: 3 })
      },
    })

    const target = bigqueryTarget<number>({
      client: { bigquery: h.bq, writer: h.writer },
      dataset: 'd',
      tables: TABLES,
      settings: { pipeline: true, protoWriterFactory: h.protoWriterFactory },
      onData: ({ store, data }) => {
        store.insert('events', [{ block_number: data }])
      },
    })

    const run = writeAll(target, async function* () {
      yield { data: 10, ctx: makeBatchContext(cursor(10), [], 1) }
      // Simulate an idle stream at chain head that never yields another batch.
      await new Promise(() => {})
    })

    // Let iter.next() block on the idle generator, then fail batch 1's AppendRows.
    await new Promise((resolve) => setTimeout(resolve, 15))
    failAppend1.resolve()

    await expect(run).rejects.toThrow('fatal append failure')
  })

  it('lets batch 1 finish committing before closing streams when onData(2) throws, and excludes onData from append errors', async () => {
    const append1Started = deferred()
    const releaseAppend1 = deferred()
    let batch1CommittedBeforeStreamClose = false
    const metrics = mockMetricsServer()

    const h = makePipelinedHarness({
      onDataAppend: async ({ call }) => {
        if (call === 1) {
          append1Started.resolve()
          await releaseAppend1.promise
        }

        return {}
      },
    })

    const wrappedFactory: ProtoWriterFactory = (args) => {
      const inner = h.protoWriterFactory(args)

      return {
        appendRows: inner.appendRows,
        close: () => {
          if (h.syncRows.some((r) => r.committed)) {
            batch1CommittedBeforeStreamClose = true
          }
          inner.close()
        },
      }
    }

    const target = bigqueryTarget<number>({
      client: { bigquery: h.bq, writer: h.writer },
      dataset: 'd',
      tables: TABLES,
      settings: { pipeline: true, protoWriterFactory: wrappedFactory },
      onData: ({ store, data }) => {
        if (data === 20) {
          store.insert('events', [{ block_number: 20 }])
          throw new Error('user mapper bug')
        }
        store.insert('events', [{ block_number: data }])
      },
    })

    const run = writeAll(target, async function* () {
      yield { data: 10, ctx: makeBatchContext(cursor(10), [], 1, metrics) }
      await append1Started.promise
      yield { data: 20, ctx: makeBatchContext(cursor(20), [], 1, metrics) }
    })

    // Release batch 1 shortly after onData(2) throws so finally can drain it cleanly.
    setTimeout(() => releaseAppend1.resolve(), 15)

    await expect(run).rejects.toThrow('user mapper bug')
    // Batch 1 completed its WAL post-commit before teardown closed any stream.
    expect(h.syncRows.map((r) => r.committed)).toEqual([false, true])
    expect(batch1CommittedBeforeStreamClose).toBe(true)
    // onData error must NOT be classified as a BigQuery append error.
    expect(metrics.counter('sqd_bigquery_append_errors_total').total).toBe(0)
    expect(h.writersClosed()).toBeGreaterThan(0)
  })

  it('handles empty batches in pipelined mode without stalling or skipping WAL rows', async () => {
    const h = makePipelinedHarness()
    const target = bigqueryTarget<number>({
      client: { bigquery: h.bq, writer: h.writer },
      dataset: 'd',
      tables: TABLES,
      settings: { pipeline: true, protoWriterFactory: h.protoWriterFactory },
      onData: ({ store, data }) => {
        if (data === 20) {
          store.insert('events', [{ block_number: 20 }])
        }
      },
    })

    await writeAll(target, async function* () {
      yield { data: 10, ctx: makeBatchContext(cursor(10), [], 1) }
      yield { data: 20, ctx: makeBatchContext(cursor(20), [], 1) }
      yield { data: 30, ctx: makeBatchContext(cursor(30), [], 1) }
    })

    expect(h.dataRows).toHaveLength(1)
    expect(h.syncRows.map((r) => [r.committed, r.range_low ?? null, r.range_high ?? null])).toEqual([
      [false, '1', '10'],
      [true, null, null],
      [false, '11', '20'],
      [true, null, null],
      [false, '21', '30'],
      [true, null, null],
    ])
  })

  withPortal('commits the batch in flight on SIGTERM without starting the next batch (WP-33)', async ({ portal }) => {
    const blocks = Array.from({ length: 5 }, (_, i) => mockBlock({ number: i + 1 }))
    const chain = await portal({ blocks, blocksPerResponse: 1 })
    const h = makePipelinedHarness()
    const seen: number[] = []

    const target = bigqueryTarget<{ number: number }[]>({
      client: { bigquery: h.bq, writer: h.writer },
      dataset: 'd',
      tables: TABLES,
      settings: { pipeline: true, protoWriterFactory: h.protoWriterFactory },
      onData: async ({ store, data }) => {
        seen.push(data[0].number)
        store.insert(
          'events',
          data.map((block) => ({ block_number: block.number })),
        )
        process.emit('SIGTERM', 'SIGTERM')
        await new Promise((resolve) => setTimeout(resolve, 20))
      },
    })

    const stream = evmPortalStream({
      id: 'test-pipe',
      portal: { url: chain.url, maxBytes: 1 },
      logger: 'silent',
      outputs: evmQuery()
        .addRange({ from: 1, to: 5 })
        .addFields({ block: { number: true, hash: true, timestamp: true } })
        .build()
        .pipe((bs) => bs.map((b) => b.header)),
    })

    await expect(stream.pipeTo(target)).rejects.toBeInstanceOf(PipelineStoppedError)

    expect(seen).toEqual([1])
    expect(h.syncRows.map((r) => r.committed)).toEqual([false, true])
    expect(h.writersClosed()).toBe(2)
    expect(h.calls.close).toBe(0)
  })

  withPortal(
    'delivers complete profiler trees and commit metrics strictly in batch order via deferBatchEnd',
    async ({ portal }) => {
      const blocks = Array.from({ length: 3 }, (_, i) => mockBlock({ number: i + 1, timestamp: 1_700_000_000 + i }))
      const chain = await portal({ blocks, blocksPerResponse: 1 })
      const metrics = mockMetricsServer()
      const snapshots: { block: number; spans: string[] }[] = []

      metrics.server.batchProcessed = (ctx) => {
        const spans: string[] = []
        ctx.profiler.transform((span) => {
          spans.push(span.name)
        })
        snapshots.push({ block: ctx.stream.state.current.number, spans })
      }

      const h = makePipelinedHarness({
        onDataAppend: async () => {
          // Small delay so batch N+1 overlaps with batch N's commit.
          await new Promise((resolve) => setTimeout(resolve, 10))

          return {}
        },
      })

      const target = bigqueryTarget<{ number: number }[]>({
        client: { bigquery: h.bq, writer: h.writer },
        dataset: 'd',
        tables: TABLES,
        settings: { pipeline: true, protoWriterFactory: h.protoWriterFactory },
        onData: ({ store, data }) => {
          store.insert(
            'events',
            data.map((block) => ({ block_number: block.number })),
          )
        },
      })

      await evmPortalStream({
        id: 'test-pipe',
        portal: { url: chain.url, maxBytes: 1 },
        metrics: metrics.server,
        profiler: true,
        logger: 'silent',
        outputs: evmQuery()
          .addRange({ from: 1, to: 3 })
          .addFields({ block: { number: true, hash: true, timestamp: true } })
          .build()
          .pipe((bs) => bs.map((b) => b.header)),
      }).pipeTo(target)

      expect(snapshots.map((s) => s.block)).toEqual([1, 2, 3])
      for (const snap of snapshots) {
        expect(snap.spans).toContain('bigquery')
        expect(snap.spans).toContain('user onData')
        expect(snap.spans).toContain('encode rows')
        expect(snap.spans).toContain('wal pre-commit')
        expect(snap.spans).toContain('commit data tables')
        expect(snap.spans).toContain('wal post-commit')
      }

      expect(metrics.histogram('sqd_bigquery_commit_duration_seconds').observations).toHaveLength(3)
      expect(metrics.histogram('sqd_bigquery_block_to_commit_lag_seconds').observations).toHaveLength(3)
    },
  )
})
