import { castBlocks, getBlockSchema } from '~/portal-client/index.js'

import { Outputs, mergeOutputs } from './output.js'
import { BatchContext, PortalStream, PortalStreamOptions } from './portal-source.js'
import { ProgressTrackerOptions, blockUnitOf, progressTracker } from './progress-tracker.js'
import { QueryBuilder } from './query-builder.js'
import { Transformer, createTransformer } from './transformer.js'

type BuiltOutput<T> = T extends { build(...args: any[]): Transformer<any, infer O> } ? O : never

/** What a stream yields for `outputs`: a builder's blocks, a transformer's output, or a record of either. */
export type StreamData<Out> =
  Out extends QueryBuilder<any>
    ? BuiltOutput<Out>
    : Out extends Transformer<any, infer O>
      ? O
      : { [K in keyof Out]: StreamData<Out[K]> }

type PortalOption = PortalStreamOptions<never>['portal']

export type ChainStreamOptions<Out, P extends PortalOption = PortalOption> = Omit<
  PortalStreamOptions<never>,
  'query' | 'transformers' | 'portal'
> & {
  /** A portal dataset URL, portal client options or a client. */
  portal: P
  outputs: Out
}

/** Checks the raw blocks of a batch against the schema of the query that fetched them. */
type CastBlocks = (blocks: unknown[], ctx: BatchContext) => unknown[]

const castToQuerySchema: CastBlocks = (blocks, ctx) => castBlocks(getBlockSchema(ctx.stream.query.raw), blocks)

/**
 * @internal Builds a stream that starts from `query`. A dataset with its own block checks gives
 * `cast`; the others use the schema of the query.
 */
export function createChainStream<QB extends QueryBuilder<any>, Data>(
  query: QB,
  options: ChainStreamOptions<Outputs<any, QB>>,
  cast: CastBlocks = castToQuerySchema,
): PortalStream<QB, Data> {
  // Named reads, not a rest copy: a rest copy drops the options that a class gives through getters.
  const { id, portal, outputs, cache, logger, metrics, profiler, progress } = options
  const { onStart, onProgress, onComplete, interval } = progress ?? {}
  // A new progress option fails to compile here until this list reads it too.
  const progressOptions = { onStart, onProgress, onComplete, interval } satisfies Record<
    keyof ProgressTrackerOptions,
    unknown
  >

  return new PortalStream<QB, Data>({
    id,
    portal,
    query,
    cache,
    logger,
    metrics,
    profiler,
    transformers: [
      progressTracker({ ...progressOptions, unit: blockUnitOf(query.getType()) }),
      createTransformer<unknown[], unknown[]>({ profiler: { name: 'normalize data' }, transform: cast }),
      mergeOutputs(outputs),
    ],
  })
}

/**
 * Makes a dataset's stream function. `QB` is the dataset's builder over any field selection, which
 * every output must be; `query` builds the query the stream starts from.
 */
export function portalStreamOf<QB extends QueryBuilder<any>>({ query }: { query: () => QB }) {
  return <Out extends Outputs<any, QB>>(options: ChainStreamOptions<Out>): PortalStream<QB, StreamData<Out>> =>
    createChainStream<QB, StreamData<Out>>(query(), options)
}
