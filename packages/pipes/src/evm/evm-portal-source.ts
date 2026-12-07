import { Validator } from '@subsquid/util-internal-validation'

import {
  LogLevel,
  Logger,
  PortalCache,
  PortalStream,
  SpanHooks,
  createTransformer,
  mergeOutputs,
} from '~/core/index.js'
import { MetricsServer } from '~/core/metrics-server.js'
import { ProgressTrackerOptions, progressTracker } from '~/core/progress-tracker.js'

import { BlockStreamClient, PortalClientOptions, castBlocks } from '../portal-client/index.js'
import * as evm from '../portal-client/query/evm.js'
import { EvmPortalData, EvmQueryBuilder } from './evm-query-builder.js'
import { EvmSchemaPresetName, effectiveSchemaRules, presetsOfSource } from './evm-schemas.js'
import type { EvmOutputs, EvmPortalRules, EvmStreamChecks, EvmStreamData } from './evm-stream-checks.js'

export type EvmFieldSelection = evm.FieldSelection

export type EvmSchemaRules = evm.SchemaRules

export * as api from '../portal-client/query/evm.js'
export type { EvmOutputs, EvmPortalRules, EvmStreamChecks, EvmStreamData } from './evm-stream-checks.js'

/** Where `evmPortalStream` reads blocks from. */
export type EvmPortal = string | PortalClientOptions | BlockStreamClient

export interface EvmPortalStreamOptions<
  Out extends EvmOutputs,
  S extends EvmSchemaRules | undefined = undefined,
  P extends EvmPortal = EvmPortal,
> {
  /**
   * Globally unique, stable identifier for this pipe.
   * Targets use it as a cursor key to persist progress — two pipes with the
   * same `id` will share (and overwrite) each other's cursor.
   */
  id: string
  /**
   * A portal dataset URL, portal client options or a client. On a URL of a dataset of
   * `evmSchemaDatasets`, the stream applies the dataset's preset from `evmSchemas`. When the URL is
   * not a literal, the block type has the fields that any preset relaxes as optional. A client gets
   * no preset: set `schema` to the preset of its chain.
   */
  portal: P
  outputs: Out
  cache?: PortalCache
  metrics?: MetricsServer
  logger?: Logger | LogLevel
  profiler?: boolean | SpanHooks
  progress?: ProgressTrackerOptions
  /**
   * Relaxes the block schema for a chain whose data breaks it, such as `null` in a field that the
   * default schema requires. A field that a rule makes optional is optional in the block type too.
   * The stream merges these rules into the preset of its dataset, if it has one. A flag here wins,
   * also `false`, and the other preset rules stay.
   *
   * To choose between rule sets, use presets, `undefined` or object literals in the condition, for
   * example `isMantle ? evmSchemas.mantle : undefined`. For two rule sets in variables, TypeScript
   * merges `a ? x : y` into the type of `y` when `y` has only some of the rules of `x`, and the block
   * type loses rules. Then write `(a ? x : y) as typeof x | typeof y`.
   *
   * @example
   * schema: { transaction: { effectiveGasPrice: { optional: true } } }
   */
  schema?: S
}

export function evmPortalStream<
  Out extends EvmOutputs,
  const S extends EvmSchemaRules | undefined = undefined,
  const P extends EvmPortal = EvmPortal,
>(options: EvmPortalStreamOptions<Out, S, P> & EvmStreamChecks<Out, S, EvmPortalRules<P, S>>) {
  return createEvmPortalStream<Out, EvmPortalRules<P, S>>(options, presetsOfSource(options.portal))
}

/**
 * @internal `evmPortalStream` without its type checks, for a caller that checks its own options.
 * `E` is the type of the rules that the stream applies, and `presets` the presets of its source.
 */
export function createEvmPortalStream<Out extends EvmOutputs, E extends EvmSchemaRules | undefined>(
  {
    id,
    portal,
    outputs,
    cache,
    logger,
    metrics,
    profiler,
    progress,
    schema: rules,
  }: EvmPortalStreamOptions<Out, EvmSchemaRules | undefined>,
  presets: readonly EvmSchemaPresetName[],
) {
  type F = { block: { hash: true; number: true } }
  const query = new EvmQueryBuilder<F>().addFields({
    block: { hash: true, number: true },
  })

  // Checks the rules before the merge, because the merge drops a field rule that is not an object.
  const ownSchema = evm.prepareBlockSchema(rules)
  const blockSchema = presets.length === 0 ? ownSchema : evm.prepareBlockSchema(effectiveSchemaRules(presets, rules))

  // The query of each range request holds the same field selection object.
  const schemas = new WeakMap<evm.FieldSelection, Validator<evm.Block<F>, unknown>>()
  const schemaOf = (fields: evm.FieldSelection) => {
    let schema = schemas.get(fields)
    if (!schema) {
      schema = blockSchema(fields) as Validator<evm.Block<F>, unknown>
      schemas.set(fields, schema)
    }

    return schema
  }

  return new PortalStream<EvmQueryBuilder<F>, EvmStreamData<Out, E>>({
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
          const query: evm.Query = ctx.stream.query.raw

          return castBlocks(schemaOf(query.fields), data, (failure) =>
            evm.schemaRuleHint(failure, { merge: rules !== undefined }),
          )
        },
      }),
      mergeOutputs(outputs),
    ],
  })
}
