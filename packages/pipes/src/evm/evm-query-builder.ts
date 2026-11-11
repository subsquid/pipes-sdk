import { QueryAwareTransformer, SetupQueryFn, Subset, TransformerArgs } from '~/core/index.js'
import { mergeDeep } from '~/internal/object/merge-deep.js'
import * as evm from '~/portal-client/query/evm.js'

import { QueryBuilder, RequestFamilies, RequestOptions } from '../core/query-builder.js'

export type { Subset } from '~/core/index.js'

export type EvmPortalData<F extends evm.FieldSelection, S extends evm.SchemaRules | undefined = undefined> = evm.Block<
  F,
  S
>[]

type EvmTransformerOut<F extends evm.FieldSelection> = QueryAwareTransformer<
  EvmPortalData<F>,
  EvmPortalData<F>,
  EvmQueryBuilder<F>
>

declare const builtFields: unique symbol

/**
 * The output of `build()`. It passes the blocks through, so the stream types it with the stream's
 * schema rules. The marker exists only in the type.
 */
export type EvmQueryOutput<F extends evm.FieldSelection> = EvmTransformerOut<F> & { readonly [builtFields]: F }

/** Matches any {@link EvmQueryOutput}, whatever fields it selects. */
export type EvmQueryOutputMarker = { readonly [builtFields]: evm.FieldSelection }

// biome-ignore lint/complexity/noBannedTypes: <it is a default generic constraint>
export class EvmQueryBuilder<F extends evm.FieldSelection = {}> extends QueryBuilder<F, evm.DataRequest> {
  protected override readonly requestFamilies: RequestFamilies<evm.DataRequest> = {
    transactions: true,
    logs: true,
    traces: true,
    stateDiffs: true,
  }

  getType() {
    return 'evm'
  }

  addFields<T extends evm.FieldSelection>(fields: Subset<T, evm.FieldSelection>): EvmQueryBuilder<F & T> {
    this.fields = mergeDeep(this.fields, fields as object)

    return this as unknown as EvmQueryBuilder<F & T>
  }

  addLogRequest(options: RequestOptions<evm.LogRequest>): this {
    return this.addRequest('logs', options)
  }

  addTransactionRequest(options: RequestOptions<evm.TransactionRequest>): this {
    return this.addRequest('transactions', options)
  }

  addTraceRequest(options: RequestOptions<evm.TraceRequest>): this {
    return this.addRequest('traces', options)
  }

  addStateDiffRequest(options: RequestOptions<evm.StateDiffRequest>): this {
    return this.addRequest('stateDiffs', options)
  }

  /** Merges the families in the base order, and the `sets` that the filters of the requests refer to. */
  override mergeDataRequests(...requests: evm.DataRequest[]): evm.DataRequest {
    const merged = super.mergeDataRequests(...requests)

    let sets: evm.DataRequest['sets']
    for (const request of requests) {
      if (request.sets) {
        sets = mergeSets(sets, request.sets)
      }
    }

    if (!sets) {
      return merged
    }

    return { sets, ...merged }
  }

  override build(opts?: { setupQuery?: SetupQueryFn<EvmQueryBuilder<F>> }): EvmQueryOutput<F> {
    const setupQuery = opts?.setupQuery ?? (({ query }) => query.merge(this))

    return new BuiltEvmQuery(setupQuery) as EvmTransformerOut<F> as EvmQueryOutput<F>
  }
}

// The type of a built query says that it passes the blocks through, and the stream types it with its
// schema rules. A `pipe()` that added the step to this object would make that type false, so `pipe()`
// returns a new transformer and this object stays a pass-through.
class BuiltEvmQuery<F extends evm.FieldSelection> extends QueryAwareTransformer<
  EvmPortalData<F>,
  EvmPortalData<F>,
  EvmQueryBuilder<F>
> {
  constructor(setupQuery: SetupQueryFn<EvmQueryBuilder<F>>) {
    super(setupQuery, passThrough<F>())
  }

  override pipe<Res>(
    transformer: TransformerArgs<EvmPortalData<F>, Res>,
  ): QueryAwareTransformer<EvmPortalData<F>, Res, EvmQueryBuilder<F>> {
    // A copy of `options` keeps the hooks that the caller set on this object.
    const chain = new QueryAwareTransformer<EvmPortalData<F>, EvmPortalData<F>, EvmQueryBuilder<F>>(this.setupQuery, {
      ...this.options,
    })

    return chain.pipe(transformer)
  }
}

function passThrough<F extends evm.FieldSelection>() {
  return {
    profiler: { name: 'query builder', hidden: true },
    transform: (data: EvmPortalData<F>) => data,
  }
}

function mergeSets(a: evm.DataRequest['sets'], b: NonNullable<evm.DataRequest['sets']>) {
  const merged = { ...a }

  for (const [name, set] of Object.entries(b)) {
    const existing = merged[name]
    if (existing && existing !== set) {
      throw new Error(`two requests declare different sets under the name "${name}"`)
    }

    merged[name] = set
  }

  return merged
}

export function evmQuery() {
  return new EvmQueryBuilder()
}
