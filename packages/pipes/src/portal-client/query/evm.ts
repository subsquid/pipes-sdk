import {
  ANY_NAT,
  BIG_NAT,
  BYTES,
  NAT,
  QTY,
  SMALL_QTY,
  STRING,
  ValidationFailure,
  Validator,
  array,
  constant,
  nullable,
  object,
  oneOf,
  option,
  taggedUnion,
  withDefault,
} from '@subsquid/util-internal-validation'

import {
  ConditionalOmit,
  Hex,
  type ObjectValidatorShape,
  PortalQuery,
  Select,
  type Selected,
  Selector,
  Simplify,
  Trues,
  project,
} from './common.js'

type AddPrefix<Prefix extends string, S> = S extends string ? `${Prefix}${Capitalize<S>}` : never

type RemovePrefix<Prefix extends string, T> = T extends `${Prefix}${infer S}` ? Uncapitalize<S> : never

type RemoveKeysPrefix<Prefix extends string, T> = {
  [K in keyof T as RemovePrefix<Prefix, K>]: T[K]
}

export type BlockHeaderFields = {
  number: number
  hash: Hex
  parentHash: Hex
  timestamp: number
  transactionsRoot: Hex
  receiptsRoot: Hex
  stateRoot: Hex
  logsBloom: Hex
  sha3Uncles: Hex
  extraData: Hex
  miner: Hex
  nonce: Hex
  mixHash: Hex
  size: number
  gasLimit: bigint
  gasUsed: bigint
  difficulty: bigint
  totalDifficulty?: bigint
  baseFeePerGas?: bigint
  blobGasUsed?: bigint
  excessBlobGas?: bigint
  l1BlockNumber?: number
  uncles?: Hex[]
  withdrawalsRoot?: Hex
  withdrawals?: {
    index: bigint
    validatorIndex: bigint
    address: Hex
    amount: bigint
  }[]

  // Avalanche
  extDataHash?: Hex
  blockExtraData?: Hex
  blockGasCost?: bigint
  extDataGasUsed?: bigint
  timestampMilliseconds?: number
  minDelayExcess?: bigint
  targetExponent?: bigint
  minPriceExponent?: bigint
  settledHeight?: number
  settledGasUnix?: number
  settledGasNumerator?: bigint
  settledExcess?: bigint
}

export type TransactionFields = {
  transactionIndex: number
  hash: Hex
  nonce: bigint
  from: Hex
  to?: Hex
  input: Hex
  value: bigint
  gas: bigint
  gasPrice: bigint
  maxFeePerGas?: bigint
  maxPriorityFeePerGas?: bigint
  v: bigint
  r: Hex
  s: Hex
  yParity?: number
  chainId?: number
  sighash?: Hex
  contractAddress?: Hex
  gasUsed: bigint
  cumulativeGasUsed: bigint
  effectiveGasPrice: bigint
  type: number
  status: number
  logsBloom?: Hex
  blobVersionedHashes?: Hex[]
  blobGasUsed?: bigint
  blobGasPrice?: bigint
  accessList?: {
    address: Hex
    storageKeys: Hex[]
  }[]

  l1Fee?: bigint
  l1FeeScalar?: number
  l1GasPrice?: bigint
  l1GasUsed?: bigint
  l1BlobBaseFee?: bigint
  l1BlobBaseFeeScalar?: number
  l1BaseFeeScalar?: number
}

export type LogFields = {
  logIndex: number
  transactionIndex: number
  transactionHash: Hex
  address: Hex
  data: Hex
  topics: Hex[]
}

export type TraceType = 'create' | 'call' | 'suicide' | 'reward'

export type TraceBaseFields = {
  type: TraceType
  transactionIndex: number
  traceAddress: number[]
  subtraces: number
  error: string | null
  revertReason?: string
}

export type TraceCreateFields = TraceBaseFields & {
  type: 'create'
}

export type TraceCreateActionFields = {
  from: Hex
  value: bigint
  gas: bigint
  init: Hex
}

export type TraceCreateResultFields = {
  /** `null` on a failed/reverted CREATE — the frame has an error and no gas is attributed to its result. */
  gasUsed: bigint | null
  code?: Hex
  /** `null` on a reverted CREATE — no contract was deployed. */
  address: Hex | null
}

export type TraceCallFields = TraceBaseFields & {
  type: 'call'
}

export type TraceCallActionFields = {
  callType: string
  from: Hex
  to: Hex
  value?: bigint
  gas: bigint
  input: Hex
  sighash?: Hex
}

export type TraceCallResultFields = {
  /** `null` on a failed/reverted CALL — the frame has an error and no gas is attributed to its result. */
  gasUsed: bigint | null
  output?: Hex
}

export type TraceSuicideFields = TraceBaseFields & {
  type: 'suicide'
}

export type TraceSuicideActionFields = {
  address: Hex | null
  refundAddress: Hex | null
  balance: bigint | null
}

export type TraceRewardFields = TraceBaseFields & {
  type: 'reward'
}

export type TraceRewardActionFields = {
  author: Hex
  value: bigint
  type: string
}

export type StateDiffBaseFields = {
  transactionIndex: number
  address: Hex
  key: 'balance' | 'code' | 'nonce' | Hex
  kind: string
}

export type StateDiffAddFields = StateDiffBaseFields & {
  kind: '+'
  prev?: undefined
  next: Hex
}

export type StateDiffNoChangeFields = StateDiffBaseFields & {
  kind: '='
  prev?: undefined
  next?: undefined
}

export type StateDiffChangeFields = StateDiffBaseFields & {
  kind: '*'
  prev: Hex
  next: Hex
}

export type StateDiffDeleteFields = StateDiffBaseFields & {
  kind: '-'
  prev: Hex
  next?: undefined
}

export type BlockHeaderFieldSelection = Selector<keyof BlockHeaderFields>
export type BlockHeader<T extends BlockHeaderFieldSelection = Trues<BlockHeaderFieldSelection>> = Select<
  BlockHeaderFields,
  T
>

export type TransactionFieldSelection = Selector<keyof TransactionFields>
export type Transaction<T extends TransactionFieldSelection = Trues<TransactionFieldSelection>> = Select<
  TransactionFields,
  T
>

export type LogFieldSelection = Selector<keyof LogFields>
export type Log<T extends LogFieldSelection = Trues<LogFieldSelection>> = Select<LogFields, T>

export type TraceCreateFieldSelection = Selector<
  | keyof TraceBaseFields
  | AddPrefix<'create', keyof TraceCreateActionFields>
  | AddPrefix<'createResult', keyof TraceCreateResultFields>
>

export type TraceCallFieldSelection = Selector<
  | keyof TraceBaseFields
  | AddPrefix<'call', keyof TraceCallActionFields>
  | AddPrefix<'callResult', keyof TraceCallResultFields>
>

export type TraceSuicideFieldSelection = Selector<
  keyof TraceBaseFields | AddPrefix<'suicide', keyof TraceSuicideActionFields>
>

export type TraceRewardFieldSelection = Selector<
  keyof TraceBaseFields | AddPrefix<'reward', keyof TraceRewardActionFields>
>

export type TraceFieldSelection = Simplify<
  TraceCreateFieldSelection & TraceCallFieldSelection & TraceSuicideFieldSelection & TraceRewardFieldSelection
>

export type TraceCreateAction<F extends TraceFieldSelection = Trues<TraceFieldSelection>> = Select<
  TraceCreateActionFields,
  RemoveKeysPrefix<'create', F>
>

export type TraceCreateResult<F extends TraceCreateFieldSelection = Trues<TraceCreateFieldSelection>> = Select<
  TraceCreateResultFields,
  RemoveKeysPrefix<'createResult', F>
>

export type TraceCallAction<F extends TraceCallFieldSelection = Trues<TraceCallFieldSelection>> = Select<
  TraceCallActionFields,
  RemoveKeysPrefix<'call', F>
>

export type TraceCallResult<F extends TraceCallFieldSelection = Trues<TraceCallFieldSelection>> = Select<
  TraceCallResultFields,
  RemoveKeysPrefix<'callResult', F>
>

export type TraceSuicideAction<F extends TraceSuicideFieldSelection = Trues<TraceSuicideFieldSelection>> = Select<
  TraceSuicideActionFields,
  RemoveKeysPrefix<'suicide', F>
>

export type TraceRewardAction<F extends TraceRewardFieldSelection = Trues<TraceRewardFieldSelection>> = Select<
  TraceRewardActionFields,
  RemoveKeysPrefix<'reward', F>
>

export type TraceCreate<F extends TraceCreateFieldSelection = Trues<TraceCreateFieldSelection>> = Simplify<
  Select<TraceCreateFields, F> &
    ConditionalOmit<{ action: TraceCreateAction<F>; result?: TraceCreateResult<F> }, { [k: string]: never } | undefined>
>

export type TraceCall<F extends TraceCallFieldSelection = Trues<TraceCallFieldSelection>> = Simplify<
  Select<TraceCallFields, F> &
    ConditionalOmit<{ action: TraceCallAction<F>; result?: TraceCallResult<F> }, { [k: string]: never } | undefined>
>

export type TraceSuicide<F extends TraceSuicideFieldSelection = Trues<TraceSuicideFieldSelection>> = Simplify<
  Select<TraceSuicideFields, F> & ConditionalOmit<{ action: TraceSuicideAction<F> }, { [k: string]: never } | undefined>
>

export type TraceReward<F extends TraceRewardFieldSelection = Trues<TraceRewardFieldSelection>> = Simplify<
  Select<TraceRewardFields, F> & ConditionalOmit<{ action: TraceRewardAction<F> }, { [k: string]: never } | undefined>
>

export type Trace<F extends TraceFieldSelection = Trues<TraceFieldSelection>> = F extends any
  ? TraceCreate<F> | TraceCall<F> | TraceSuicide<F> | TraceReward<F>
  : never

export type StateDiffFieldSelection = Selector<keyof StateDiffBaseFields>

export type StateDiffNoChange<F extends StateDiffFieldSelection = Trues<StateDiffFieldSelection>> = Select<
  StateDiffNoChangeFields,
  F
>

export type StateDiffAdd<F extends StateDiffFieldSelection = Trues<StateDiffFieldSelection>> = Select<
  StateDiffAddFields,
  F
>

export type StateDiffChange<F extends StateDiffFieldSelection = Trues<StateDiffFieldSelection>> = Select<
  StateDiffChangeFields,
  F
>

export type StateDiffDelete<F extends StateDiffFieldSelection = Trues<StateDiffFieldSelection>> = Select<
  StateDiffDeleteFields,
  F
>

export type StateDiff<F extends StateDiffFieldSelection = Trues<StateDiffFieldSelection>> = F extends any
  ? StateDiffNoChange<F> | StateDiffAdd<F> | StateDiffChange<F> | StateDiffDelete<F>
  : never

export type FieldSelection = {
  block?: BlockHeaderFieldSelection
  transaction?: TransactionFieldSelection
  log?: LogFieldSelection
  trace?: TraceFieldSelection
  stateDiff?: StateDiffFieldSelection
}

/** Stands for every value of a set the query declares under `sets`. */
export type SetReference = { set: string }

/**
 * A value set too long to send as a list: a fuse8 filter with a few of its values as canaries.
 * It matches a value it was not built from about once in 256, so the client drops those rows.
 */
export type ValueSet = { fuse8: string; canaries: string[] }

export type LogRequest = {
  address?: (Hex | SetReference)[]
  topic0?: Hex[]
  topic1?: Hex[]
  topic2?: Hex[]
  topic3?: Hex[]
  transaction?: boolean
  transactionTraces?: boolean
  transactionLogs?: boolean
  transactionStateDiffs?: boolean
}

export type TransactionRequest = {
  to?: Hex[]
  from?: Hex[]
  sighash?: Hex[]
  type?: number[]
  logs?: boolean
  traces?: boolean
  stateDiffs?: boolean
}

export type TraceRequest = {
  type?: TraceType[]
  createFrom?: Hex[]
  callTo?: Hex[]
  callFrom?: Hex[]
  callSighash?: Hex[]
  suicideRefundAddress?: Hex[]
  rewardAuthor?: Hex[]
  transaction?: boolean
  transactionLogs?: boolean
  subtraces?: boolean
  parents?: boolean
}

export type StateDiffRequest = {
  address?: Hex[]
  key?: Hex[]
  kind?: string[]
  transaction?: boolean
}

export type DataRequest = {
  /** Value sets that item filters refer to. Only workers on the dynamic query engine serve them. */
  sets?: Record<string, ValueSet>
  logs?: LogRequest[]
  transactions?: TransactionRequest[]
  traces?: TraceRequest[]
  stateDiffs?: StateDiffRequest[]
  includeAllBlocks?: boolean
}

export type Query<F extends FieldSelection = FieldSelection> = Simplify<
  PortalQuery & {
    type: 'evm'
    fields: F
  } & DataRequest
>

/** A rule that relaxes the validation of one field, for a chain whose data breaks the default schema. */
export type FieldRule = {
  /** Accept `null` or a missing value. The field becomes optional in the block type. */
  optional?: boolean
}

export type BigintFieldRule = FieldRule & {
  /** Accept a decimal string such as `"1"` as well as a hex string such as `"0x1"`. */
  decimal?: boolean
}

export type FieldRules<T> = {
  [K in keyof T]?: NonNullable<T[K]> extends bigint ? BigintFieldRule : FieldRule
}

/**
 * Relaxes the block schema for the fields of one chain. The default schema is strict, and a field
 * that a rule makes optional is optional in the block type too.
 *
 * @example
 * { transaction: { effectiveGasPrice: { optional: true } } }
 */
export type SchemaRules = {
  block?: FieldRules<Omit<BlockHeaderFields, CursorField>>
  log?: FieldRules<LogFields>
  transaction?: FieldRules<TransactionFields>
}

/** The pipe cursor stores these header fields, so no rule relaxes them. */
type CursorField = 'number' | 'hash'

const CURSOR_FIELDS: readonly string[] = ['number', 'hash'] satisfies CursorField[]

// Distributes over a union of rule sets, so a field that one variant relaxes is optional.
type RulesOf<S, K extends keyof SchemaRules> = S extends unknown
  ? K extends keyof S
    ? NonNullable<S[K]>
    : Record<never, never>
  : never

// A rule typed as a wide `boolean` relaxes the field too, so the type never claims more than the validator checks.
type MayOmit<Rule> = Rule extends unknown
  ? 'optional' extends keyof Rule
    ? true extends Rule['optional' & keyof Rule]
      ? true
      : false
    : false
  : never

type OptionalKeys<R> = R extends unknown
  ? { [K in keyof R]-?: true extends MayOmit<NonNullable<R[K]>> ? K : never }[keyof R]
  : never

// Distributes over `T`, so each member of a union of selections keeps its own fields.
export type Relax<T, R> = [OptionalKeys<R>] extends [never]
  ? T
  : T extends unknown
    ? Simplify<Omit<T, OptionalKeys<R>> & Partial<Pick<T, OptionalKeys<R> & keyof T>>>
    : never

export type Block<F extends FieldSelection, S extends SchemaRules | undefined = undefined> = Simplify<{
  header: Relax<BlockHeader<Selected<F, 'block'>>, RulesOf<S, 'block'>>
  logs: Relax<Log<Selected<F, 'log'>>, RulesOf<S, 'log'>>[]
  transactions: Relax<Transaction<Selected<F, 'transaction'>>, RulesOf<S, 'transaction'>>[]
  traces: Trace<Selected<F, 'trace'>>[]
  stateDiffs: StateDiff<Selected<F, 'stateDiff'>>[]
}>

export const getBlockSchema = <F extends FieldSelection, S extends SchemaRules | undefined = undefined>(
  fields: F,
  rules?: S,
): Validator<Block<F, S>, unknown> => {
  return prepareBlockSchema(rules)(fields)
}

/**
 * Applies the schema rules one time and returns a function that builds the block validator for a
 * field selection. Throws if a rule names a field that the section does not have, or a rule that
 * the field cannot take.
 */
export function prepareBlockSchema<S extends SchemaRules | undefined = undefined>(rules?: S) {
  checkSections(rules)

  const headerShape = relax('block', BlockHeaderShape, rules?.block)
  const logShape = relax('log', LogShape, rules?.log)
  const transactionShape = relax('transaction', TransactionShape, rules?.transaction)

  return <F extends FieldSelection>(fields: F): Validator<Block<F, S>, unknown> => {
    let header = object(project(headerShape, fields.block))
    let log = object(project(logShape, fields.log))
    let transaction = object(project(transactionShape, fields.transaction))
    let trace = getTraceFrameValidator(fields.trace)
    let stateDiff = getStateDiffValidator(fields.stateDiff)

    return object({
      header,
      logs: withDefault([], array(log)),
      transactions: withDefault([], array(transaction)),
      traces: withDefault([], array(trace)),
      stateDiffs: withDefault([], array(stateDiff)),
    }) as Validator<Block<F, S>, unknown>
  }
}

const RULE_SECTION_NAMES: readonly string[] = ['block', 'log', 'transaction'] satisfies (keyof SchemaRules)[]
const RULE_FLAGS: readonly string[] = ['optional', 'decimal'] satisfies (keyof BigintFieldRule)[]

function checkSections(rules: SchemaRules | undefined) {
  if (rules == null) {
    return
  }
  if (!isRecord(rules)) {
    throw new Error(`The schema is ${JSON.stringify(rules)}, not an object of sections`)
  }

  for (const [section, fields] of Object.entries(rules)) {
    if (!RULE_SECTION_NAMES.includes(section)) {
      throw new Error(`The schema has a section \`${section}\` that no rule can relax. Use block, log or transaction`)
    }
    if (fields != null && !isRecord(fields)) {
      throw new Error(`The schema section \`${section}\` is ${JSON.stringify(fields)}, not an object of field rules`)
    }
  }
}

function isRecord(value: unknown): value is object {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

function checkFlags(path: string, rule: object) {
  for (const [flag, value] of Object.entries(rule)) {
    if (!RULE_FLAGS.includes(flag)) {
      throw new Error(`The schema rule for ${path} has an unknown flag \`${flag}\`. Use optional or decimal`)
    }
    if (value !== undefined && typeof value !== 'boolean') {
      throw new Error(`The schema rule for ${path} sets \`${flag}\` to ${JSON.stringify(value)}, not to true or false`)
    }
  }
}

function relax<T>(
  section: keyof SchemaRules,
  shape: ObjectValidatorShape<T>,
  rules: FieldRules<T> | undefined,
): ObjectValidatorShape<T> {
  if (rules == null) {
    return shape
  }

  const result: Record<string, Validator<any, any>> = { ...shape }
  for (const [field, rule] of Object.entries(rules) as [string, BigintFieldRule | undefined][]) {
    if (!Object.hasOwn(shape, field)) {
      throw new Error(`The schema rule for ${section}.${field} names a field that ${section} does not have`)
    }
    if (section === 'block' && CURSOR_FIELDS.includes(field)) {
      throw new Error(`The pipe cursor stores block.${field}, so no schema rule can relax it`)
    }
    if (rule == null) {
      continue
    }
    if (!isRecord(rule)) {
      throw new Error(
        `The schema rule for ${section}.${field} is ${JSON.stringify(rule)}, not an object such as { optional: true }`,
      )
    }
    checkFlags(`${section}.${field}`, rule)

    let validator = result[field]
    if (rule.decimal) {
      if (!isBigint(validator)) {
        throw new Error(`The schema rule for ${section}.${field} sets \`decimal\`, but the field is not a bigint`)
      }
      validator = oneOf({ hex: validator, dec: BIG_NAT })
    }
    if (rule.optional) {
      validator = option(validator)
    }
    result[field] = validator
  }

  return result as ObjectValidatorShape<T>
}

// A bigint field decodes a hex or a decimal quantity to a bigint, and no other field does.
function isBigint(validator: Validator<any, any>): boolean {
  return typeof validator.cast('0x1') === 'bigint' || typeof validator.cast('1') === 'bigint'
}

const RULE_SECTIONS: Record<string, keyof SchemaRules> = {
  header: 'block',
  logs: 'log',
  transactions: 'transaction',
}

function shapeOf(section: keyof SchemaRules): Record<string, Validator<any, any> | undefined> {
  switch (section) {
    case 'block':
      return BlockHeaderShape
    case 'log':
      return LogShape
    case 'transaction':
      return TransactionShape
  }
}

/** The rule that accepts a value that broke the schema. `merge` is true when the pipe already has rules. */
export type SchemaRuleHint = { text: string; merge: boolean }

/** Names the schema rule that accepts the value a block failed on, if such a rule exists. */
export function schemaRuleHint(failure: ValidationFailure, { merge = false } = {}): SchemaRuleHint | undefined {
  const flag = flagOf(failure)
  if (!flag) {
    return
  }

  const rules: FlagRules = { [flag.section]: { [flag.field]: { [flag.flag]: true } } }

  return { text: ruleText(rules, merge), merge }
}

/**
 * Each value of a block that the schema rejects, and the rule that accepts those that a rule can accept.
 * `partial` is true when the search stopped before it checked the full block.
 */
export type BlockMismatch = {
  failures: ValidationFailure[]
  rule?: SchemaRuleHint & { fields: number; partial: boolean }
}

/**
 * Finds every field of a block that the schema rejects, so that one rule fixes them all.
 * The validator stops at the first failure, so `cast` casts the block again with the extra rules found so far.
 * It returns the next failure, or `undefined` when the block matches.
 * The search stops at a value that no rule accepts, because the validator cannot get past it.
 */
export function blockMismatch(
  failure: ValidationFailure,
  cast: (extra: SchemaRules) => ValidationFailure | undefined,
  { merge = false } = {},
): BlockMismatch {
  const failures = [failure]
  const rules: FlagRules = {}
  let fields = 0
  let partial = true

  let current: ValidationFailure | undefined = failure
  while (current) {
    const flag = flagOf(current)
    if (!flag) {
      break
    }

    const section = (rules[flag.section] ??= {})
    let fieldRule = section[flag.field]

    // A flag found again did not accept the value, so the next cast would fail the same way.
    if (fieldRule?.[flag.flag]) {
      break
    }

    if (!fieldRule) {
      fieldRule = section[flag.field] = {}
      fields++
    }
    fieldRule[flag.flag] = true

    try {
      current = cast(rules as SchemaRules)
    } catch {
      // A validator can throw on a value that the first cast did not reach. The failures found so far stay in E1008.
      break
    }

    if (current) {
      failures.push(current)
    } else {
      partial = false
    }
  }

  if (fields === 0) {
    return { failures }
  }

  return { failures, rule: { text: ruleText(rules, merge), merge, fields, partial } }
}

/** One flag of one field rule. */
type FieldFlag = { section: keyof SchemaRules; field: string; flag: keyof BigintFieldRule }

type FlagRules = Partial<Record<keyof SchemaRules, Record<string, Partial<Record<keyof BigintFieldRule, true>>>>>

function flagOf(failure: ValidationFailure): FieldFlag | undefined {
  // `path` holds the innermost key first.
  const path = [...failure.path].reverse()
  const section = RULE_SECTIONS[path[0]]
  const field = path[path.length - 1]

  const headerField = section === 'block' && path.length === 2 && !CURSOR_FIELDS.includes(String(field))
  const itemField = section !== undefined && section !== 'block' && path.length === 3
  if (!headerField && !itemField) {
    return
  }

  if (failure.value == null) {
    return { section, field: String(field), flag: 'optional' }
  }

  const decimal = BIG_NAT.validate(failure.value) === undefined && isBigintField(section, field)
  if (decimal) {
    return { section, field: String(field), flag: 'decimal' }
  }

  return
}

function ruleText(rules: FlagRules, merge: boolean): string {
  const sections = Object.entries(rules).map(([section, fields]) => {
    const fieldRules = Object.entries(fields ?? {}).map(([field, rule]) => {
      const flagList = Object.keys(rule).map((flag) => `${flag}: true`)

      return `${field}: { ${flagList.join(', ')} }`
    })

    return `${section}: { ${fieldRules.join(', ')} }`
  })

  const text = sections.join(', ')

  return merge ? text : `schema: { ${text} }`
}

function isBigintField(section: keyof SchemaRules, field: string | number): boolean {
  const shape = shapeOf(section)
  if (!Object.hasOwn(shape, field)) {
    return false
  }

  return isBigint(shape[field]!)
}

const BlockHeaderShape: ObjectValidatorShape<BlockHeaderFields> = {
  number: NAT,
  hash: BYTES,
  parentHash: BYTES,
  timestamp: NAT,
  transactionsRoot: BYTES,
  receiptsRoot: BYTES,
  stateRoot: BYTES,
  logsBloom: BYTES,
  sha3Uncles: BYTES,
  extraData: BYTES,
  miner: BYTES,
  nonce: BYTES,
  mixHash: BYTES,
  size: NAT,
  gasLimit: QTY,
  gasUsed: QTY,
  difficulty: QTY,
  totalDifficulty: option(QTY),
  baseFeePerGas: option(QTY),
  blobGasUsed: option(QTY),
  excessBlobGas: option(QTY),
  l1BlockNumber: option(NAT),
  uncles: option(array(BYTES)),
  withdrawalsRoot: option(BYTES),
  withdrawals: option(array(object({ index: QTY, validatorIndex: QTY, address: BYTES, amount: QTY }))),
  extDataHash: option(BYTES),
  blockExtraData: option(BYTES),
  blockGasCost: option(QTY),
  extDataGasUsed: option(QTY),
  timestampMilliseconds: option(SMALL_QTY),
  minDelayExcess: option(QTY),
  targetExponent: option(QTY),
  minPriceExponent: option(QTY),
  settledHeight: option(SMALL_QTY),
  settledGasUnix: option(SMALL_QTY),
  settledGasNumerator: option(QTY),
  settledExcess: option(QTY),
}

const LogShape: ObjectValidatorShape<LogFields> = {
  logIndex: NAT,
  transactionIndex: NAT,
  transactionHash: BYTES,
  address: BYTES,
  data: BYTES,
  topics: array(BYTES),
}

/**
 * On some Ethereum blocks the Portal returns `blobGasPrice` as a decimal string,
 * eg. "1" instead of "0x1" at block 19,827,149 transaction 36.
 * This validator is a temporary workaround that accepts both hex and decimal values.
 */
const HEX_OR_DEC_QTY = oneOf({ hex: QTY, dec: ANY_NAT })

const TransactionShape: ObjectValidatorShape<TransactionFields> = {
  transactionIndex: NAT,
  hash: BYTES,
  nonce: ANY_NAT,
  from: BYTES,
  to: option(BYTES),
  input: BYTES,
  value: QTY,
  gas: QTY,
  gasPrice: QTY,
  maxFeePerGas: option(QTY),
  maxPriorityFeePerGas: option(QTY),
  v: QTY,
  r: BYTES,
  s: BYTES,
  yParity: option(NAT),
  chainId: option(NAT),
  sighash: option(BYTES),
  contractAddress: option(BYTES),
  gasUsed: QTY,
  cumulativeGasUsed: QTY,
  effectiveGasPrice: QTY,
  type: NAT,
  status: NAT,
  logsBloom: option(BYTES),
  blobVersionedHashes: option(array(BYTES)),
  // FIXME: Temporary workaround for unnormalized Portal values.
  // Needs eventual fix in the Ethereum datasets (see the comment above `HEX_OR_DEC_QTY`).
  blobGasUsed: option(HEX_OR_DEC_QTY),
  blobGasPrice: option(HEX_OR_DEC_QTY),
  accessList: option(array(object({ address: BYTES, storageKeys: array(BYTES) }))),
  l1Fee: option(QTY),
  l1FeeScalar: option(NAT),
  l1GasPrice: option(QTY),
  l1GasUsed: option(QTY),
  l1BlobBaseFee: option(QTY),
  l1BlobBaseFeeScalar: option(NAT),
  l1BaseFeeScalar: option(NAT),
}

function getTraceFrameValidator<T extends FieldSelection['trace']>(
  fields: T,
): Validator<Trace<NonNullable<T>>, unknown> {
  let BaseShape = project(TraceBaseShape, fields)

  let createAction = object(
    project(TraceCreateActionShape, {
      from: fields?.createFrom,
      value: fields?.createValue,
      gas: fields?.createGas,
      init: fields?.createInit,
    }),
  )

  let createResult = object(
    project(TraceCreateResultShape, {
      gasUsed: fields?.createResultGasUsed,
      code: fields?.createResultCode,
      address: fields?.createResultAddress,
    }),
  )

  let create = object({
    ...BaseShape,
    type: constant('create'),
    action: withDefault({}, createAction),
    result: isEmpty(createResult) ? undefined : option(createResult),
  })

  let callAction = object(
    project(TraceCallActionShape, {
      callType: fields?.callCallType,
      from: fields?.callFrom,
      to: fields?.callTo,
      value: fields?.callValue,
      gas: fields?.callGas,
      input: fields?.callInput,
      sighash: fields?.callSighash,
    }),
  )

  let callResult = object(
    project(TraceCallResultShape, {
      gasUsed: fields?.callResultGasUsed,
      output: fields?.callResultOutput,
    }),
  )

  let call = object({
    ...BaseShape,
    type: constant('call'),
    action: withDefault({}, callAction),
    result: isEmpty(callResult) ? undefined : option(callResult),
  })

  let suicideAction = object(
    project(TraceSuicideActionShape, {
      address: fields?.suicideAddress,
      refundAddress: fields?.suicideRefundAddress,
      balance: fields?.suicideBalance,
    }),
  )

  let suicide = object({
    ...BaseShape,
    type: constant('suicide'),
    action: withDefault({}, suicideAction),
  })

  let rewardAction = object(
    project(TraceRewardActionShape, {
      author: fields?.rewardAuthor,
      value: fields?.rewardValue,
      type: fields?.rewardType,
    }),
  )

  let reward = object({
    ...BaseShape,
    type: constant('reward'),
    action: withDefault({}, rewardAction),
  })

  return taggedUnion('type', {
    create,
    call,
    suicide,
    reward,
  }) as Validator<Trace<NonNullable<T>>, unknown>
}

const TraceBaseShape: ObjectValidatorShape<TraceBaseFields> = {
  type: oneOf({
    create: constant('create'),
    call: constant('call'),
    suicide: constant('suicide'),
    reward: constant('reward'),
  }),
  transactionIndex: NAT,
  traceAddress: array(NAT),
  subtraces: NAT,
  error: nullable(STRING),
  revertReason: option(STRING),
}

const TraceCreateActionShape: ObjectValidatorShape<TraceCreateActionFields> = {
  from: BYTES,
  value: QTY,
  gas: QTY,
  init: BYTES,
}

const TraceCreateResultShape: ObjectValidatorShape<TraceCreateResultFields> = {
  gasUsed: nullable(QTY),
  code: option(BYTES),
  address: nullable(BYTES),
}

const TraceCallActionShape: ObjectValidatorShape<TraceCallActionFields> = {
  callType: STRING,
  from: BYTES,
  to: BYTES,
  value: option(QTY),
  gas: QTY,
  input: BYTES,
  sighash: option(BYTES),
}

const TraceCallResultShape: ObjectValidatorShape<TraceCallResultFields> = {
  gasUsed: nullable(QTY),
  output: option(BYTES),
}

const TraceSuicideActionShape: ObjectValidatorShape<TraceSuicideActionFields> = {
  address: nullable(BYTES),
  refundAddress: nullable(BYTES),
  balance: nullable(QTY),
}

const TraceRewardActionShape: ObjectValidatorShape<TraceRewardActionFields> = {
  author: BYTES,
  value: QTY,
  type: STRING,
}

function getStateDiffValidator<T extends FieldSelection['stateDiff']>(
  fields: T,
): Validator<StateDiff<NonNullable<T>>, unknown> {
  return taggedUnion('kind', {
    '+': object(project(StateDiffAddShape, fields)),
    '-': object(project(StateDiffDeleteShape, fields)),
    '*': object(project(StateDiffChangeShape, fields)),
    '=': object(project(StateDiffNoChangeShape, fields)),
  }) as Validator<StateDiff<NonNullable<T>>, unknown>
}

const StateDiffBaseShape: ObjectValidatorShape<StateDiffBaseFields> = {
  kind: oneOf({
    '+': constant('+'),
    '-': constant('-'),
    '*': constant('*'),
    '=': constant('='),
  }),
  transactionIndex: NAT,
  address: BYTES,
  key: STRING,
}

const StateDiffAddShape: ObjectValidatorShape<StateDiffAddFields> = {
  ...StateDiffBaseShape,
  kind: constant('+'),
  next: BYTES,
}

const StateDiffDeleteShape: ObjectValidatorShape<StateDiffDeleteFields> = {
  ...StateDiffBaseShape,
  kind: constant('-'),
  prev: BYTES,
}

const StateDiffChangeShape: ObjectValidatorShape<StateDiffChangeFields> = {
  ...StateDiffBaseShape,
  kind: constant('*'),
  prev: BYTES,
  next: BYTES,
}

const StateDiffNoChangeShape: ObjectValidatorShape<StateDiffNoChangeFields> = {
  ...StateDiffBaseShape,
  kind: constant('='),
}

export function isEmpty(obj: object): boolean {
  for (let _ in obj) {
    return false
  }
  return true
}
