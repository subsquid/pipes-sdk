import { ValidationFailure, Validator } from '@subsquid/util-internal-validation'

import { ChainStreamOptions, createChainStream } from '~/core/portal-stream-factory.js'

import { BlockStreamClient, PortalClientOptions } from '../portal-client/index.js'
import { castBlocksWith } from '../portal-client/query/cast-blocks.js'
import * as evm from '../portal-client/query/evm.js'
import { EvmQueryBuilder, evmQuery } from './evm-query-builder.js'
import { EvmSchemaPresetName, effectiveSchemaRules, mergeSchemaRules, presetsOfSource } from './evm-schemas.js'
import type {
  EvmCheckedRules,
  EvmOutputs,
  EvmPortalRules,
  EvmStreamChecks,
  EvmStreamData,
} from './evm-stream-checks.js'

export type EvmFieldSelection = evm.FieldSelection

export type EvmSchemaRules = evm.SchemaRules

export * as api from '../portal-client/query/evm.js'
export type {
  EvmCheckedRules,
  EvmOutputs,
  EvmPortalRules,
  EvmStreamChecks,
  EvmStreamData,
} from './evm-stream-checks.js'

/** Where `evmPortalStream` reads blocks from. */
export type EvmPortal = string | PortalClientOptions | BlockStreamClient

export type EvmSchemaOption<S extends EvmSchemaRules | undefined> = {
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

/**
 * Streams EVM data from a portal. On a `portal` URL of a dataset of `evmSchemaDatasets`, the stream
 * applies the dataset's preset from `evmSchemas`. When the URL is not a literal, the block type has
 * the fields that any preset relaxes as optional. A client gets no preset: set `schema` to the preset
 * of its chain.
 */
export function evmPortalStream<
  Out extends EvmOutputs,
  const S extends EvmSchemaRules | undefined = undefined,
  const P extends EvmPortal = EvmPortal,
>(options: ChainStreamOptions<Out, P> & EvmSchemaOption<S> & EvmStreamChecks<Out, S, EvmCheckedRules<P, S>>) {
  return createEvmPortalStream<Out, EvmPortalRules<P, S>>(options, presetsOfSource(options.portal))
}

/**
 * @internal `evmPortalStream` without its type checks, for a caller that checks its own options.
 * `E` is the type of the rules that the stream applies, and `presets` the presets of its source.
 */
export function createEvmPortalStream<Out extends EvmOutputs, E extends EvmSchemaRules | undefined>(
  options: ChainStreamOptions<Out> & EvmSchemaOption<EvmSchemaRules | undefined>,
  presets: readonly EvmSchemaPresetName[],
) {
  type F = { block: { hash: true; number: true } }
  const rules = options.schema

  // Checks the rules before the merge, because the merge drops a field rule that is not an object.
  const ownSchema = evm.prepareBlockSchema(rules)
  const effectiveRules = presets.length === 0 ? rules : effectiveSchemaRules(presets, rules)
  const blockSchema = presets.length === 0 ? ownSchema : evm.prepareBlockSchema(effectiveRules)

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

  return createChainStream<EvmQueryBuilder<F>, EvmStreamData<Out, E>>(
    evmQuery().addFields({ block: { hash: true, number: true } }),
    options,
    (data, ctx) => {
      const query: evm.Query = ctx.stream.query.raw

      const recast = (block: unknown) => (extra: evm.SchemaRules) => {
        const schema = evm.getBlockSchema(query.fields, mergeSchemaRules(effectiveRules ?? {}, extra))
        const result = schema.cast(block)

        return result instanceof ValidationFailure ? result : undefined
      }

      return castBlocksWith(schemaOf(query.fields), data, (failure, block) =>
        evm.blockMismatch(failure, recast(block), { merge: rules !== undefined }),
      )
    },
  )
}
