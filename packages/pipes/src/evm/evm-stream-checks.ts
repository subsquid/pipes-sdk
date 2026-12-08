import { Outputs, SingleOutput, Transformer } from '~/core/index.js'

import type { Trues } from '../portal-client/query/common.js'
import type * as evm from '../portal-client/query/evm.js'
import { EvmPortalData, EvmQueryBuilder, EvmQueryOutput, EvmQueryOutputMarker } from './evm-query-builder.js'
import { EffectiveSchemaRules, HasWideSourceUrl, PresetsOfPortal, PresetsOfSource } from './evm-schemas.js'

type EvmSchemaRules = evm.SchemaRules

export type EvmOutputs = Outputs<evm.FieldSelection, EvmQueryBuilder<any>>

type EvmSingleOutput = SingleOutput<evm.FieldSelection, EvmQueryBuilder<any>>

type OutputData<T, S extends EvmSchemaRules | undefined> =
  T extends EvmQueryBuilder<infer Q>
    ? EvmPortalData<Q, S>
    : T extends EvmQueryOutput<infer Q>
      ? EvmPortalData<Q, S>
      : T extends Transformer<any, infer O>
        ? O
        : never

export type EvmStreamData<
  T extends EvmOutputs,
  S extends EvmSchemaRules | undefined = undefined,
> = T extends EvmSingleOutput ? OutputData<T, S> : { [K in keyof T]: OutputData<T[K], S> }

type FullBlock<S extends EvmSchemaRules | undefined = undefined> = evm.Block<Trues<evm.FieldSelection>, S>

// A transformer gets a batch only when it has blocks, so a non-empty tuple input is valid too.
type Batch<S extends EvmSchemaRules | undefined = undefined> = [FullBlock<S>, ...FullBlock<S>[]]

// True when a transformer takes a strict batch with every field, but not the batch that the rules relax.
// TypeScript's own assignability decides, so unions, optional properties and cursor fields need no special case.
type ConflictsWithRules<T, S extends EvmSchemaRules | undefined> = T extends EvmQueryOutputMarker | EvmQueryBuilder<any>
  ? false
  : T extends Transformer<infer In, any>
    ? [Batch] extends [In]
      ? [Batch<S>] extends [In]
        ? false
        : true
      : false
    : false

type SchemaConflict = {
  'Error: the input type of this output has a field that `schema` makes optional. Read the field after the stream, in `.pipe()`, where its type is optional.': never
}

type IsUnion<T, U = T> = T extends unknown ? ([U] extends [T] ? false : true) : never

// One branch of `cond ? a : b`: a single output, or a record of named outputs.
type BranchConflicts<Out, S extends EvmSchemaRules | undefined> = Out extends EvmSingleOutput
  ? ConflictsWithRules<Out, S>
  : { [K in keyof Out]-?: ConflictsWithRules<Out[K], S> }[keyof Out]

type IsNamedRecord<Out> = true extends IsUnion<Out> ? false : Out extends EvmSingleOutput ? false : true

// A conflict in any branch of a union rejects the call. A record of named outputs gets the error
// on the output that conflicts.
type CheckOutputs<Out, S extends EvmSchemaRules | undefined> = [S] extends [undefined]
  ? unknown
  : true extends IsNamedRecord<Out>
    ? { outputs: { [K in keyof Out]: true extends ConflictsWithRules<Out[K], S> ? SchemaConflict : unknown } }
    : true extends BranchConflicts<Out, S>
      ? { outputs: SchemaConflict }
      : unknown

type RuleFields<S> = { [K in keyof S]-?: keyof NonNullable<S[K]> }[keyof S]

type HasEmptyRules<S> = S extends undefined ? false : [RuleFields<S>] extends [never] ? true : false

// `cond ? evmSchemas.mantle : {}` has the type `{}`, so the block type would drop the Mantle rules.
type CheckRules<S> =
  true extends HasEmptyRules<S>
    ? { schema: { 'Error: a schema without rules. Use `undefined` for no rules.': never } }
    : unknown

type RuleSection = keyof EvmSchemaRules

// The annotation `: EvmSchemaRules` gives a section that can name any field but need not name one.
// A literal section names its fields, so it is not wide also when it names every field.
type IsWideSection<All, Section> = [keyof Section] extends [never]
  ? false
  : [keyof All] extends [keyof Section]
    ? Record<never, never> extends Section
      ? true
      : false
    : false

type HasWideRules<S> = S extends unknown
  ? { [K in keyof S & RuleSection]-?: IsWideSection<NonNullable<EvmSchemaRules[K]>, NonNullable<S[K]>> }[keyof S &
      RuleSection]
  : never

type WideRules = {
  schema: {
    'Error: the type of `schema` lets it relax any field, so every field would be optional. Declare the rules with `as const satisfies EvmSchemaRules`, not with a type annotation.': never
  }
}

/** Type checks of the stream options: `S` is the `schema` option, `E` the rules that the stream applies. */
export type EvmStreamChecks<Out, S extends EvmSchemaRules | undefined, E extends EvmSchemaRules | undefined = S> =
  true extends HasWideRules<S> ? WideRules : CheckOutputs<Out, E> & CheckRules<S>

/** The rules that a stream on the portal `P` with the `schema` option `S` applies. */
export type EvmPortalRules<P, S extends EvmSchemaRules | undefined> = EffectiveSchemaRules<PresetsOfPortal<P>, S>

/**
 * The rules that the output check uses, for a stream on the source `Src` with the `schema` option `S`.
 * A URL that is not a literal can name any preset, so with no `schema` its rules only widen the block
 * type and the outputs are not checked. Otherwise every generic helper fails: TypeScript cannot
 * resolve the check for a type parameter.
 */
export type EvmCheckedRules<Src, S extends EvmSchemaRules | undefined> = [S] extends [undefined]
  ? true extends HasWideSourceUrl<Src>
    ? undefined
    : EffectiveSchemaRules<PresetsOfSource<Src>, S>
  : EffectiveSchemaRules<PresetsOfSource<Src>, S>
