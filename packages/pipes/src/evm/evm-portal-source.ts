import { Validator } from '@subsquid/util-internal-validation'

import {
  LogLevel,
  Logger,
  Outputs,
  PortalCache,
  PortalStream,
  SpanHooks,
  Transformer,
  createTransformer,
  mergeOutputs,
} from '~/core/index.js'
import { MetricsServer } from '~/core/metrics-server.js'
import { ProgressTrackerOptions, progressTracker } from '~/core/progress-tracker.js'

import { BlockStreamClient, PortalClientOptions, castBlocks } from '../portal-client/index.js'
import * as evm from '../portal-client/query/evm.js'
import { EvmPortalData, EvmQueryBuilder } from './evm-query-builder.js'

export type EvmFieldSelection = evm.FieldSelection

export type EvmSchemaRules = evm.SchemaRules

export * as api from '../portal-client/query/evm.js'

export type EvmOutputs = Outputs<evm.FieldSelection, EvmQueryBuilder<any>>

export type EvmStreamData<T extends EvmOutputs, S extends EvmSchemaRules = evm.NoRules> =
  T extends EvmQueryBuilder<infer Q>
    ? EvmPortalData<Q, S>
    : T extends Transformer<any, infer O>
      ? O
      : T extends Record<string, Transformer<any, any> | EvmQueryBuilder<any>>
        ? {
            [K in keyof T]: T[K] extends Transformer<any, infer O>
              ? O
              : T[K] extends EvmQueryBuilder<infer Q>
                ? EvmPortalData<Q, S>
                : never
          }
        : never

export interface EvmPortalStreamOptions<Out extends EvmOutputs, S extends EvmSchemaRules = evm.NoRules> {
  /**
   * Globally unique, stable identifier for this pipe.
   * Targets use it as a cursor key to persist progress — two pipes with the
   * same `id` will share (and overwrite) each other's cursor.
   */
  id: string
  portal: string | PortalClientOptions | BlockStreamClient
  outputs: Out
  cache?: PortalCache
  metrics?: MetricsServer
  logger?: Logger | LogLevel
  profiler?: boolean | SpanHooks
  progress?: ProgressTrackerOptions
  /**
   * Relaxes the block schema for a chain whose data breaks it, such as `null` in a field that the
   * default schema requires. A field that a rule makes optional is optional in the block type too.
   * {@link evmSchemas} has the rules for some chains.
   *
   * @example
   * schema: { transaction: { effectiveGasPrice: { optional: true } } }
   */
  schema?: S
}

export function evmPortalStream<Out extends EvmOutputs, const S extends EvmSchemaRules = evm.NoRules>({
  id,
  portal,
  outputs,
  cache,
  logger,
  metrics,
  profiler,
  progress,
  schema: rules,
}: EvmPortalStreamOptions<Out, S>) {
  type F = { block: { hash: true; number: true } }
  const query = new EvmQueryBuilder<F>().addFields({
    block: { hash: true, number: true },
  })

  // The stream sends one query for each range request, and each query selects its own fields.
  const schemas = new WeakMap<evm.Query, Validator<evm.Block<F>, unknown>>()
  const schemaOf = (query: evm.Query) => {
    let schema = schemas.get(query)
    if (!schema) {
      schema = evm.getBlockSchema(query.fields, rules) as Validator<evm.Block<F>, unknown>
      schemas.set(query, schema)
    }

    return schema
  }

  return new PortalStream<EvmQueryBuilder<F>, EvmStreamData<Out, S>>({
    id,
    portal,
    query,
    cache,
    logger,
    metrics,
    profiler,
    transformers: [
      progressTracker({
        interval: progress?.interval,
        onStart: progress?.onStart,
        onProgress: progress?.onProgress,
      }),
      createTransformer<EvmPortalData<F>, EvmPortalData<F>>({
        profiler: { name: 'normalize data' },
        transform: (data, ctx) => {
          return castBlocks(schemaOf(ctx.stream.query.raw), data, evm.schemaRuleHint)
        },
      }),
      mergeOutputs(outputs),
    ],
  })
}
