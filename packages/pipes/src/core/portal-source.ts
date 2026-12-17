import {
  ApiDataset,
  BlockStreamClient,
  GetBlock,
  PortalBlockStream,
  PortalClient,
  PortalClientOptions,
  Query,
  StreamData,
  isBlockStreamClient,
  isForkException,
} from '~/portal-client/index.js'

import { last, partition } from '../internal/array.js'
import { StallWatchdog, stallWatchdog } from '../internal/stall-watchdog.js'
import {
  DefaultPipeIdError,
  ForkCursorMissingError,
  ForkOnFinalizedStreamError,
  MissingForkAncestorError,
  TargetForkNotSupportedError,
} from './errors.js'
import { unlessAborted } from './fallback/async.js'
import { FinalizedWatermark } from './finalized-watermark.js'
import { formatBlock, formatDuration } from './formatters.js'
import { LogLevel, Logger, defaultLogger, formatWarning, pipeLogger } from './logger.js'
import { Metrics, MetricsServer, noopMetricsServer } from './metrics-server.js'
import { Profiler, Span, SpanHooks } from './profiling.js'
import { BlockUnit, ProgressEvent, ProgressTrackerOptions, blockUnitOf } from './progress-tracker.js'
import {
  PlannedRangeRequest,
  PlannedRequest,
  QueryBuilder,
  type Range,
  type RangeAnchors,
  hashQuery,
} from './query-builder.js'
import { PipeToOptions, resolveShutdown, withShutdown } from './shutdown.js'
import { ReadOptions, Target, TargetState } from './target.js'
import { QueryAwareTransformer, StartContext, Transformer, TransformerArgs, TransformerOptions } from './transformer.js'
import { BlockCursor, HookContext } from './types.js'

const WAITING_FOR_PORTAL = 'waiting for data from the portal'
// The default body limit of the portal
const MAX_QUERY_BODY = 256 * 1024

/** The index of the largest answer that is not its fallback yet, or -1 when there is none. */
function largestWithFallback(answers: unknown[], planned: PlannedRequest<unknown>[]): number {
  let largest = -1
  let largestSize = 0

  for (let i = 0; i < answers.length; i++) {
    const fallback = planned[i]!.fallback
    if (fallback === undefined || answers[i] === fallback) {
      continue
    }

    const size = JSON.stringify(answers[i]).length
    if (size > largestSize) {
      largest = i
      largestSize = size
    }
  }

  return largest
}

/**
 * How long the pipe may sit in one place before it is reported as stalled.
 *
 * Two minutes, not seconds: a backfill batch that enriches over RPC can legitimately take a
 * minute, and a warning users learn to ignore is worse than no warning.
 */
const STALL_WARNING_MS = 120_000

/** Names the batch a stall report is about, so the log points at a block range, not "a batch". */
function processingPhase(blocks: { header: { number: number } }[], requestedFromBlock: number) {
  const from = blocks[0]?.header?.number ?? requestedFromBlock
  const to = blocks[blocks.length - 1]?.header?.number ?? from

  if (from === to) {
    return `processing block ${formatBlock(from)}`
  }

  return `processing blocks ${formatBlock(from)} → ${formatBlock(to)}`
}

const NOT_REAL_TIME_WARNING = (name: string) => {
  return formatWarning({
    title: `This dataset (${name}) does not provide real-time (head) block streaming`,
    content: [
      'Portal data for this dataset will lag behind the chain head.',
      'This is expected. Do not rely on this dataset for latency-critical workflows.',
    ],
  })
}

/** The last log line of a pipe that a signal stopped. */
function stoppedAt(position: BlockCursor | undefined, unit: BlockUnit) {
  if (!position) {
    return `Stopped before the pipe indexed a ${unit}`
  }

  return `Stopped at ${unit} ${formatBlock(position.number)}`
}

const FORCED_FINALIZED_STREAM_WARNING = formatWarning({
  title: 'This target commits only finalized data, so the pipe was switched to the finalized stream',
  content: [
    'The portal was configured with `finalized: false`, but a hot stream ends as soon as its range',
    'has been delivered — a range ending above the finalized head would leave the target holding an',
    'uncommitted tail and still report success.',
    'Set `finalized: true` on the portal options to silence this.',
  ],
})

export interface PortalCache {
  getStream<Q extends Query>(options: {
    portal: PortalClient
    query: Q
    logger: Logger
    /** Effective stream mode; forward it to the portal on a cache miss. */
    finalized?: boolean
    /** Stop iteration on abort and forward this as `request.abort` on a cache miss. */
    signal?: AbortSignal
  }): PortalBlockStream<GetBlock<Q>>
}

export type StreamInfo = {
  dataset: ApiDataset
  head: {
    finalized?: BlockCursor
    latest?: BlockCursor
  }
  state: {
    initial: number
    last: number
    current: BlockCursor
    /**
     * The configured query ranges, as resolved at startup and BEFORE the resume bound is applied
     * — `initial` is just `ranges[0].from`, and `last` tracks the end of the final range.
     *
     * Kept unbounded on purpose: a target that names files by the range they cover must tell an
     * un-queried gap between two ranges apart from a block that was queried and simply had no
     * data. After a resume the bounded ranges no longer show the gap, so only this list can.
     */
    ranges: Range[]
    /**
     * List of block cursors representing unfinalized blocks in chronological order.
     * Used for handling blockchain forks by tracking alternative chain versions
     * and enabling rollback to a valid chain state when a fork is detected.
     */
    rollbackChain: BlockCursor[]
  }
  progress?: ProgressEvent['progress']
  query: { url: string; hash: string; raw: any }
}

export type BatchMetadata = {
  blocksCount: number
  bytesSize: number
  requests: Record<number, number>
  lastBlockReceivedAt: Date
}

export type BatchContext = {
  id: string
  profiler: Profiler
  metrics: Metrics
  logger: Logger
  stream: StreamInfo
  batch: BatchMetadata
}

/** A head-only response. Before the first block there is no cursor, so there is no `stream`. */
export type HeadContext = Omit<BatchContext, 'stream'> & { stream?: StreamInfo }

export type PortalBatch<T = any> = { data: T; ctx: BatchContext }

type SourceReadOptions = ReadOptions & { finalized?: boolean; signal?: AbortSignal }

type ReadRun = {
  anchors?: RangeAnchors
  metadata?: ApiDataset
}

type PartialBlock = { header: { number: number; hash: string; timestamp?: number } }

export function cursorFromHeader(block: PartialBlock): BlockCursor {
  return { number: block.header.number, hash: block.header.hash, timestamp: block.header.timestamp }
}

function batchMetadata(batch: StreamData<any>): BatchMetadata {
  return {
    blocksCount: batch.blocks.length,
    bytesSize: batch.meta.bytes,
    requests: batch.meta.requests,
    lastBlockReceivedAt: batch.meta.lastBlockReceivedAt,
  }
}

/** @internal */
export function extractRollbackChain({ blocks, head }: { blocks: PartialBlock[]; head?: BlockCursor }): BlockCursor[] {
  if (!head) return []
  if (!blocks.length) return []

  return blocks
    .filter((b) => {
      return b.header.number > head.number
    })
    .map(cursorFromHeader)
}

/**
 * Gives every block above the finalized head its own batch, after the finalized blocks before it.
 * A target that tags its undo records with the batch's last block can then roll back to any of them.
 * With no finalized head, every block counts as finalized: there is no rollback chain to tag (ADR-3).
 */
function splitByFinality<B extends PartialBlock>(batch: StreamData<B>, finalized?: BlockCursor): StreamData<B>[] {
  if (finalized == null) return [batch]

  const [finalizedBlocks, unfinalizedBlocks] = partition(batch.blocks, (b) => b.header.number <= finalized.number)
  const parts = [finalizedBlocks, ...unfinalizedBlocks.map((b) => [b])].filter((blocks) => blocks.length > 0)

  // Bytes and request counts belong to the response, so the first part carries them all.
  return parts.map((blocks, i) => ({
    blocks,
    head: batch.head,
    meta: i === 0 ? batch.meta : { ...batch.meta, bytes: 0, requests: {} },
  }))
}

export type PortalStreamOptions<Query> = {
  /**
   * Globally unique, stable identifier for this pipe.
   * Targets use it as a cursor key to persist progress — two pipes with the
   * same `id` will share (and overwrite) each other's cursor.
   */
  id: string
  /**
   * Where to read blocks from: a portal URL, portal client options, a ready `PortalClient`, or any
   * custom {@link BlockStreamClient} (e.g. the RPC-backed EVM client or a fallback client
   * multiplexing several sources).
   */
  portal: string | PortalClientOptions | BlockStreamClient
  query: Query
  logger?: Logger | LogLevel
  profiler?: boolean | SpanHooks
  cache?: PortalCache
  transformers?: Transformer<any, any>[]
  metrics?: MetricsServer
  progress?: ProgressTrackerOptions
}

export class PortalStream<Q extends QueryBuilder<any>, T = any> {
  readonly #id: string
  readonly #options: {
    profiler: boolean | SpanHooks
    cache?: PortalCache
  }
  readonly #queryBuilder: Q
  readonly #logger: Logger
  readonly #portal: BlockStreamClient
  readonly #metricServer: MetricsServer
  readonly #transformers: Transformer<any, any>[] = []
  // Single monotonic finalized high-watermark for the whole pipe. Owned here (not
  // per-target) so a source-switch reporting a deeper/transiently-missing finalized
  // head can never un-finalize already-committed data, and every target saveCursor path gets one
  // consistent, never-regressing finalized head. Seeded from the target's persisted floor.
  readonly #watermark = new FinalizedWatermark()
  #started = false
  /** The last block that the target took. After a fork it is the common ancestor. */
  #position?: BlockCursor

  constructor({ portal, id, query, logger, progress, ...options }: PortalStreamOptions<Q>) {
    // Targets key their persisted cursor by this id, and every state class treats an empty id as
    // "not bound" and falls back to the shared legacy "stream" key — which would silently put
    // this pipe back into the cross-pipe cursor collision the id exists to prevent.
    if (!id?.trim()) {
      throw new DefaultPipeIdError()
    }

    this.#id = id
    this.#logger = pipeLogger(this.#id, logger)

    this.#portal = isBlockStreamClient(portal)
      ? portal
      : new PortalClient(
          typeof portal === 'string'
            ? {
                url: portal,
                http: {
                  logger: this.#logger,
                  retryAttempts: Number.MAX_SAFE_INTEGER,
                },
              }
            : {
                ...portal,
                http: {
                  logger: this.#logger,
                  retryAttempts: Number.MAX_SAFE_INTEGER,
                  ...portal.http,
                },
              },
        )

    this.#queryBuilder = query

    this.#options = {
      cache: options.cache,
      profiler: typeof options.profiler === 'undefined' ? process.env.NODE_ENV !== 'production' : options.profiler,
    }

    if (this.#options.cache && !(this.#portal instanceof PortalClient)) {
      // The cache both keys and *fetches* through a real portal client; a custom client
      // (RPC-backed, fallback) has no portal to fetch through, so this cannot silently no-op.
      throw new Error('portal cache requires a single Portal source; it cannot wrap a custom block stream client')
    }

    this.#metricServer = options.metrics ?? noopMetricsServer()
    this.#transformers = options.transformers || []

    this.#metricServer.registerPipe(this.#id, { profiler: this.#options.profiler !== false })
  }

  /**
   * Finality belongs to this read, so a finalized-only target does not change the client defaults
   * for other consumers of the same source.
   */
  /**
   * @param run - Portal answers kept across the restarts of one run. A fork restarts the read, and the
   * ranges and the dataset metadata do not change between restarts.
   */
  private async *read(
    state?: TargetState,
    options: SourceReadOptions = {},
    run: ReadRun = {},
  ): AsyncIterable<PortalBatch<T>> {
    const { finalized = this.#portal.finalized, signal: stop } = options
    if (stop?.aborted) {
      return
    }

    // Seed the monotonic finalized watermark from the target's persisted finalized
    // head so it survives an unclean restart mid-fork. Seeding only from the
    // dedicated `finalized` field (never from `latest`) keeps no-finality datasets
    // correct: the floor stays undefined → Infinity-threshold passthrough.
    this.#watermark.seed(state?.finalized ?? undefined)

    const cursor = state?.latest
    const portal = this.#portal

    /*
     Calculates query ranges while excluding blocks that were previously fetched to avoid duplicate processing
     */
    const { bounded, raw, anchors } = await this.#queryBuilder.calculateRanges({
      portal,
      finalized,
      signal: stop,
      resumeFrom: cursor ? cursor.number + 1 : undefined,
      anchors: run.anchors,
    })
    run.anchors = anchors

    const initial = raw[0]?.range.from || 0
    const ranges = raw.map((r) => r.range)

    this.#logger.debug(`${bounded.length} range(s) configured`)

    const rangeComplete = bounded.length === 0

    await this.start({ initial, current: cursor, rangeComplete }, { finalized, signal: stop })
    if (stop?.aborted || rangeComplete) {
      return
    }

    let datasetMetadata = run.metadata
    if (!datasetMetadata) {
      datasetMetadata = await portal.getMetadata({ abort: stop })
      run.metadata = datasetMetadata

      if (!datasetMetadata.real_time) {
        this.#logger.warn(NOT_REAL_TIME_WARNING(datasetMetadata.dataset))
      }
    }

    // A wedged target and a silent portal look identical from the outside: the progress line
    // keeps printing the same numbers and nothing else is logged. The watchdog names which of
    // the two is not returning, and repeats on a doubling interval so a stall lasting hours
    // stays visible without flooding the log.
    const watchdog = stallWatchdog({
      thresholdMs: STALL_WARNING_MS,
      onStall: ({ phase, elapsedMs }) => {
        this.#logger.warn({ message: `stalled: ${phase} for ${formatDuration(elapsedMs)}`, phase, elapsedMs })
      },
      onRecover: ({ phase, elapsedMs }) => {
        this.#logger.info({ message: `recovered: ${phase} took ${formatDuration(elapsedMs)}`, phase, elapsedMs })
      },
    })

    // The newest block handed downstream; a head-only response reports progress at it.
    let processed = cursor

    for (const { range, request, planners } of bounded) {
      // Anchor the cursor's hash only to the range that continues from it; a later disjoint range
      // doesn't border the cursor and would fault a spurious 409, so it starts unanchored (ADR-20).
      let parentBlockHash = cursor?.hash != null && range.from === cursor.number + 1 ? cursor.hash : undefined
      let from = range.from

      // One pass without planners. With planners, one segment per planned request.
      while (true) {
        const segment = await this.planSegment({ from, range, request, planners, watchdog, signal: stop })
        // A stop while the planners waited: the stop hooks of the transformers end them
        if (!segment) {
          return
        }

        const query = {
          ...segment.request,
          type: this.#queryBuilder.getType(),
          fields: this.#queryBuilder.getFields(),
          fromBlock: from,
          toBlock: segment.to,
          parentBlockHash,
        }

        // A cached batch is not cut at the `toBlock` of the query, so a planned segment reads the portal
        const cache = planners?.length ? undefined : this.#options.cache
        const source = cache
          ? // use cache if available
            cache.getStream({
              // The constructor rejects a cache over anything but a PortalClient.
              portal: portal as PortalClient,
              logger: this.#logger,
              query,
              finalized,
              signal: stop,
            })
          : portal.getStream(query, { finalized, request: { abort: stop } })

        const batchContext = async (
          batch: StreamData<any>,
          { finalized, current }: { finalized: BlockCursor | undefined; current: BlockCursor },
          profiler: Profiler,
        ): Promise<BatchContext> => {
          // The last block this run can reach. A configured end bounds it, but never past the
          // chain head: a progress denominator above the head is one the run cannot hit, so the
          // ETA never lands. With no configured end the run just tracks the head. `??` throughout
          // — block 0 is a valid range end and a valid head.
          // A 204 reports no head, but it means the portal holds nothing above `current`.
          const headOnly = batch.blocks.length === 0
          const chainHead = batch.head.latest?.number ?? (headOnly ? current.number : undefined)
          const runEnd = last(bounded)?.range?.to ?? chainHead ?? finalized?.number ?? Infinity
          const lastBlockNumber = Math.max(Math.min(runEnd, chainHead ?? Infinity), current.number)

          return {
            id: this.#id,
            profiler,
            metrics: this.#metricServer.metrics,
            logger: this.#logger,
            stream: {
              dataset: datasetMetadata,
              head: {
                finalized,
                latest: batch.head.latest,
              },
              query: {
                url: portal.getUrl(),
                hash: await hashQuery(query),
                raw: query,
              },
              state: {
                initial,
                ranges,
                current,
                last: lastBlockNumber,
                rollbackChain: extractRollbackChain({
                  blocks: batch.blocks,
                  head: finalized,
                }),
              },
            },
            batch: batchMetadata(batch),
          }
        }

        let lastDelivered: BlockCursor | undefined
        let batchSpan = Span.root('batch', this.#options.profiler).addLabels('core')
        let readSpan = batchSpan.start('fetch data').addLabels('core')
        try {
          watchdog.begin(WAITING_FOR_PORTAL)

          for await (const { batch, finalized } of this.applyFinality(source, options)) {
            readSpan.end()

            // A batch read ahead of the target: nothing committed it, so the restart reads it again.
            if (stop?.aborted) {
              return
            }

            const blocks = batch.blocks

            // Held until the consumer comes back for the next batch, so it covers the transformers
            // and everything the target does with this batch, not just the code in this loop.
            watchdog.begin(processingPhase(blocks as { header: { number: number } }[], batch.meta.requestedFromBlock))

            if (blocks.length > 0) {
              const ctx = await batchContext(batch, { finalized, current: cursorFromHeader(last(blocks)) }, batchSpan)
              processed = ctx.stream.state.current
              lastDelivered = processed

              const data = await this.applyTransformers(ctx, batch.blocks as T)

              if (stop?.aborted) {
                return
              }

              yield { data, ctx }
            } else {
              // A head-only response: no blocks to yield, but its head and request counts still reach
              // the progress tracker and the stats (WP-13).
              if (processed) {
                const ctx = await batchContext(batch, { finalized, current: processed }, batchSpan)
                await this.applyHead(ctx)
                this.#metricServer.headProcessed?.(ctx)
              } else {
                await this.applyHead({
                  id: this.#id,
                  profiler: batchSpan,
                  metrics: this.#metricServer.metrics,
                  logger: this.#logger,
                  batch: batchMetadata(batch),
                })
              }

              // Never yielded, so batchEnd won't run.
              batchSpan.end()
            }

            batchSpan = Span.root('batch', this.#options.profiler).addLabels('core')
            readSpan = batchSpan.start('fetch data').addLabels('core')
            watchdog.begin(WAITING_FOR_PORTAL)
          }

          watchdog.end()
        } finally {
          // The last pair is always armed for a batch that never arrives.
          readSpan.end()
          batchSpan.end()
          // A no-op once the loop has run to completion; on a throw or a cancelled consumer it
          // stops the clock without claiming the phase recovered.
          watchdog.abort()
        }
        if (stop?.aborted) {
          return
        }

        const segmentEnd = segment.to

        // A source can end a stream early. The next request of a planned range starts where it stopped,
        // because a new plan from a later block would skip the blocks between them.
        const reached = lastDelivered?.number ?? from - 1
        if (planners?.length && segmentEnd !== undefined && reached < segmentEnd) {
          if (!lastDelivered) {
            throw new Error(`The source ended the stream for blocks ${from}-${segmentEnd} without a block`)
          }

          parentBlockHash = lastDelivered.hash
          from = reached + 1
          continue
        }

        if (segmentEnd === undefined || segmentEnd === range.to) break

        // Adjacent segments border each other, so the next one is anchored to the last block of this
        // one. The portal delivers the last block of every range it covers, so that hash is known.
        parentBlockHash = lastDelivered?.number === segmentEnd ? lastDelivered.hash : undefined
        from = segmentEnd + 1
      }
    }

    // Cleanup is owned by the callers (pipeTo/[Symbol.asyncIterator]), which run stop() in a
    // finally on every exit path. Calling it here too is what caused the double stop() on normal
    // completion; the idempotency guard in stop() remains as a safety net.
  }

  /**
   * Picks the request for the blocks from `from` on: the range's static request merged with what
   * each of its planners picked, up to the nearest block where one of those answers stops holding.
   */
  private async planSegment({
    from,
    range,
    request,
    planners,
    watchdog,
    signal,
  }: PlannedRangeRequest<any> & {
    from: number
    watchdog: StallWatchdog
    signal?: AbortSignal
  }): Promise<PlannedRequest<any> | undefined> {
    if (!planners?.length) return { request, to: range.to }

    watchdog.begin(`planning the request from block ${formatBlock(from)}`)

    let planned: PlannedRequest<any>[] | undefined
    try {
      const answers = Promise.all(
        planners.map((planner) => planner({ from, to: range.to, portal: this.#portal, logger: this.#logger, signal })),
      )
      planned = await unlessAborted(answers, signal)
    } catch (error) {
      watchdog.abort()

      throw error
    }

    if (!planned) {
      watchdog.abort()

      return undefined
    }

    watchdog.end()

    let to = range.to
    for (const answer of planned) {
      if (answer.to !== undefined) {
        if (answer.to < from) {
          throw new Error(`A request planner asked for block ${from} answered with a request that ends at ${answer.to}`)
        }

        to = to === undefined ? answer.to : Math.min(to, answer.to)
      }
    }

    return { request: this.mergeWithinLimit({ request, planned, from, to }), to }
  }

  /**
   * Each planner keeps its own answer under the body limit of the portal, but the answers together can
   * go over it. Then the largest answers change to their fallback requests until the query fits.
   */
  private mergeWithinLimit({
    request,
    planned,
    from,
    to,
  }: {
    request: any
    planned: PlannedRequest<any>[]
    from: number
    to?: number
  }): any {
    const answers = planned.map((answer) => answer.request)
    const envelope = {
      type: this.#queryBuilder.getType(),
      fields: this.#queryBuilder.getFields(),
      fromBlock: from,
      toBlock: to,
      // The client adds the hash of the block before each request that continues the stream
      parentBlockHash: `0x${'0'.repeat(64)}`,
    }

    while (true) {
      const merged = this.#queryBuilder.mergeDataRequests(request, ...answers)

      const body = JSON.stringify({ ...merged, ...envelope })
      const fits = new TextEncoder().encode(body).length <= MAX_QUERY_BODY
      const largest = fits ? -1 : largestWithFallback(answers, planned)
      if (largest === -1) {
        return merged
      }

      this.#logger.warn(
        `The planned query is over ${MAX_QUERY_BODY} bytes, so a planned request changes to its wider fallback`,
      )
      answers[largest] = planned[largest]!.fallback
    }
  }

  /**
   * Cached and portal batches pass here alike, so the split and the rollback chain see the same
   * finalized head.
   */
  private async *applyFinality(
    source: AsyncIterable<StreamData<any>>,
    options?: ReadOptions,
  ): AsyncIterable<{ batch: StreamData<any>; finalized?: BlockCursor }> {
    for await (const batch of source) {
      // Clamp the portal's finalized head through the monotonic watermark before it
      // reaches any consumer, so a regressed or transiently-missing finalized head can
      // never un-finalize already-committed data. The rollback chain is derived from the
      // CLAMPED head so the two stay consistent (clamp can only raise finalized).
      const finalized = this.#watermark.clamp(batch.head.finalized)

      const headOnly = batch.blocks.length === 0
      if (headOnly || !options?.perBlockUnfinalized) {
        yield { batch, finalized }
        continue
      }

      for (const part of splitByFinality(batch, finalized)) {
        yield { batch: part, finalized }
      }
    }
  }

  pipe<Out>(options: TransformerArgs<T, Out>): PortalStream<Q, Out> {
    if (this.#started) throw new Error('Stream is closed')

    const transformer = options instanceof Transformer ? options : new Transformer(options)

    const id = transformer.id()

    // If there are multiple transformers with the same ID, we append a numeric suffix to make them unique
    // This is important for profiling and logging to avoid confusion between transformers
    // when analyzing performance or debugging issues.
    // A suffix is checked against every current id, since an earlier transformer may already hold `foo 2`.
    let candidate = id
    let n = 2

    while (this.#transformers.some((t) => t.id() === candidate)) {
      candidate = `${id} ${n++}`
    }

    if (candidate !== id) {
      transformer.setId(candidate)
    }

    return new PortalStream<Q, Out>({
      id: this.#id,
      portal: this.#portal,
      query: this.#queryBuilder,
      logger: this.#logger,
      profiler: this.#options.profiler,
      cache: this.#options.cache,
      metrics: this.#metricServer,
      transformers: [...this.#transformers, transformer],
    })
  }

  private async applyTransformers(ctx: BatchContext, data: T) {
    const span = ctx.profiler.start('apply transformers').addLabels('core')

    try {
      for (const transformer of this.#transformers) {
        data = await transformer.run(data, {
          ...ctx,
          profiler: span,
          logger: this.#logger,
        })
      }
    } finally {
      span.end()
    }

    return data
  }

  private async applyHead(ctx: HeadContext) {
    for (const transformer of this.#transformers) {
      await transformer.head({ ...ctx, logger: this.#logger })
    }
  }

  private context<T extends Record<string, any>>(span: Profiler, rest?: T) {
    return {
      logger: this.#logger,
      profiler: span,
      ...rest,
    } as HookContext & T
  }

  private async rollbackTransformers(profiler: Profiler, cursor: BlockCursor) {
    const span = profiler.start({ name: 'transformers_rollback', labels: 'core' })
    const ctx = this.context(span)
    await Promise.all(this.#transformers.map((t) => t.rollback(cursor, ctx)))
    span.end()
  }

  private async configure() {
    await Promise.all(
      this.#transformers
        .filter((t) => t instanceof QueryAwareTransformer)
        .map((t) =>
          t.setupQuery({
            query: this.#queryBuilder,
            logger: this.#logger,
          }),
        ),
    )
  }

  private async start(state: StartContext['state'], options: { finalized: boolean; signal?: AbortSignal }) {
    if (this.#started) {
      this.#logger.debug(`stream has been already started, skipping "start" hook...`)
      return
    }

    // Mark the stream as started before invoking user start hooks. If a transformer `start`
    // hook rejects, the outer finally still calls stop(), and the idempotency guard there must
    // let cleanup run for the partially-started stream instead of skipping it.
    this.#started = true

    this.#logger.debug(`invoking <start> hook...`)

    const profiler = Span.root('start', this.#options.profiler).addLabels('core')

    const span = profiler.start({ name: 'transformers', labels: 'core' })
    const ctx = this.context(span, {
      id: this.#id,
      metrics: this.#metricServer.metrics,
      state,
      portal: this.#portal,
      ...options,
    })
    await Promise.all(this.#transformers.map((t) => t.start(ctx)))
    span.end()

    this.#metricServer.start()

    profiler.end()

    this.#logger.debug(`<start> hook invoked`)
  }

  /** @internal */
  async stop() {
    if (!this.#started) {
      this.#logger.debug(`stream is not started, skipping "stop" hook...`)
      return
    }
    this.#started = false

    const profiler = Span.root('stop', this.#options.profiler).addLabels('core')
    const span = profiler.start({ name: 'transformers', labels: 'core' })

    // A stop hook that throws must not keep the metrics server open.
    try {
      const ctx = this.context(span)
      await Promise.all(this.#transformers.map((t) => t.stop(ctx)))
    } finally {
      span.end()
      profiler.end()

      await this.#metricServer.stop()
    }
  }

  /** Runs the `complete` hooks. Call it only after `stop`, when the range is complete. */
  private async complete() {
    const ctx = { logger: this.#logger }
    await Promise.all(this.#transformers.map((t) => t.complete(ctx)))
  }

  /**
   * Streams into `target`. By default a SIGTERM or SIGINT drains the pipe, and the promise rejects
   * with {@link PipelineStoppedError}: see {@link PipeToOptions}. It resolves only when the range completed.
   */
  async pipeTo(target: Target<T>, options?: PipeToOptions): Promise<void> {
    const shutdown = resolveShutdown(options?.shutdown)

    if (shutdown === false) {
      return this.writeTo(target)
    }

    return withShutdown(shutdown, this.#logger, (stop) => this.writeTo(target, stop))
  }

  private async writeTo(target: Target<T>, stop?: AbortSignal) {
    const self = this

    // Decided before write(), so the flag handed to the target is the stream it will actually read.
    const forceFinalized = target.requiresFinalizedStream === true && !this.#portal.finalized
    if (forceFinalized) {
      this.#logger.warn(FORCED_FINALIZED_STREAM_WARNING)
    }

    const finalized = this.#portal.finalized || forceFinalized

    let readToEnd = false

    await target.write({
      id: this.#id,
      finalized,
      logger: this.#logger,
      read: async function* (state?: TargetState, options?: ReadOptions) {
        await self.configure()

        // A fork resumes the run, it does not restart the lifecycle (WP-30).
        try {
          self.#position = state?.latest
          yield* self.readAcrossForks(target, state, { ...options, finalized, signal: stop })

          // A stop on a signal also ends the read, but the range is not complete.
          readToEnd = !stop?.aborted
        } finally {
          await self.stop()
        }
      },
    })

    // The target can write after its read loop ends, so the range is complete only when `write` resolves.
    if (readToEnd && !stop?.aborted) {
      await this.complete()
      return
    }

    // Where the next run starts depends on the target and the ranges, so the log names only the last block.
    if (stop?.aborted) {
      this.#logger.info(stoppedAt(this.#position, blockUnitOf(this.#queryBuilder.getType())))
    }
  }

  /**
   * Reads to the end of the run; after a fork, from the common ancestor. Ending early on `stop` looks
   * like the end of the stream to the target, which then flushes and closes as usual. Only the source
   * side is cancelled: a target's commit or fork rollback in progress runs on.
   */
  private async *readAcrossForks(
    target: Target<T>,
    state: TargetState | undefined,
    options: SourceReadOptions,
  ): AsyncIterable<PortalBatch<T>> {
    const { finalized = this.#portal.finalized, signal: stop } = options
    const run: ReadRun = {}

    while (true) {
      try {
        for await (const batch of this.read(state, options, run)) {
          yield batch as PortalBatch<T>
          this.batchEnd(batch.ctx)
          this.#position = batch.ctx.stream.state.current
        }

        return
      } catch (e) {
        if (stop?.aborted && e === stop.reason) {
          return
        }

        if (!isForkException(e)) throw e

        const ancestor = await this.rollbackFork(target, e.canonicalBlocks, finalized)
        this.#position = ancestor

        // The finalized floor persists in #watermark across read() calls, so re-seeding it with
        // the same state.finalized is a harmless monotonic no-op.
        state = { latest: ancestor, finalized: state?.finalized ?? null }
      }
    }
  }

  /** Rolls the target, then the transformers, back to the common ancestor, and returns it. */
  private async rollbackFork(target: Target<T>, canonicalBlocks: BlockCursor[], finalized: boolean) {
    // A fork on `/finalized-stream` contradicts the route's contract. Never dispatch it to
    // a target rollback handler: that could delete data already committed as finalized.
    if (finalized) {
      throw new ForkOnFinalizedStreamError()
    }

    if (!canonicalBlocks.length) {
      throw new MissingForkAncestorError()
    }

    if (!target.resolveFork) {
      throw new TargetForkNotSupportedError()
    }

    const profiler = Span.root('fork', this.#options.profiler).addLabels('core')

    const span = profiler.start({ name: 'target_rollback', labels: 'core' })
    const ancestor = await target.resolveFork(canonicalBlocks)
    span.end()

    if (!ancestor) {
      throw new ForkCursorMissingError()
    }

    await this.rollbackTransformers(profiler, ancestor)

    return ancestor
  }

  private batchEnd(ctx: BatchContext) {
    ctx.profiler.end()
    this.#metricServer.batchProcessed(ctx)
  }

  async *[Symbol.asyncIterator](): AsyncIterator<PortalBatch<T>> {
    await this.configure()

    try {
      for await (const batch of this.read()) {
        yield batch
        this.batchEnd(batch.ctx)
      }
    } finally {
      await this.stop()
    }

    // A `break` or an error does not get here.
    await this.complete()
  }
}
