import { type BlockStreamClient, isBlockStreamClient } from '../portal-client/client.js'
import type { Simplify } from '../portal-client/query/common.js'
import type { SchemaRules } from '../portal-client/query/evm.js'

declare const presetName: unique symbol

// Without a name, TypeScript reduces `a ? evmSchemas.mantle : evmSchemas.cronos` to the Cronos type,
// because the Mantle rules are a superset, and the result type loses the `type` rule.
type Preset<Name extends string> = { readonly [presetName]?: Name }

// A function, so that each preset gets rule objects of its own: a change to one preset cannot change another.
const optionalPrice = () =>
  ({
    transaction: {
      effectiveGasPrice: { optional: true },
    },
  }) as const satisfies SchemaRules

const optionalType = () =>
  ({
    transaction: {
      type: { optional: true },
    },
  }) as const satisfies SchemaRules

const optionalPriceAndType = () =>
  ({
    transaction: {
      effectiveGasPrice: { optional: true },
      type: { optional: true },
    },
  }) as const satisfies SchemaRules

const optionalGasPriceAndSignature = () =>
  ({
    transaction: {
      gasPrice: { optional: true },
      v: { optional: true },
      r: { optional: true },
      s: { optional: true },
    },
  }) as const satisfies SchemaRules

type OptionalPrice = ReturnType<typeof optionalPrice>
type OptionalType = ReturnType<typeof optionalType>
type OptionalPriceAndType = ReturnType<typeof optionalPriceAndType>
type OptionalGasPriceAndSignature = ReturnType<typeof optionalGasPriceAndSignature>

/**
 * Schema rules for chains whose portal data breaks the default EVM schema. A stream on a dataset of
 * {@link evmSchemaDatasets} applies its preset by itself. Use a preset in the `schema` option for
 * another source of the same chain, such as a proxy URL.
 */
export const evmSchemas = {
  /** Arbitrum One serves `type: null` on some transactions of its early blocks, up to block 593,859 at least. */
  arbitrum: optionalType() as OptionalType & Preset<'arbitrum'>,
  /** Cronos serves `effectiveGasPrice: null` on legacy transactions. */
  cronos: optionalPrice() as OptionalPrice & Preset<'cronos'>,
  /** Etherlink serves `type: null` on some transactions. */
  etherlink: optionalType() as OptionalType & Preset<'etherlink'>,
  /** Hedera serves `type: null` on some transactions. */
  hedera: optionalType() as OptionalType & Preset<'hedera'>,
  /** Mantle serves `effectiveGasPrice: null` and `type: null` on the transactions of blocks 0 to 29,459. */
  mantle: optionalPriceAndType() as OptionalPriceAndType & Preset<'mantle'>,
  /** Metis serves `effectiveGasPrice: null` and `type: null` on its transactions. */
  metis: optionalPriceAndType() as OptionalPriceAndType & Preset<'metis'>,
  /**
   * OP Stack chains with the Lagoon upgrade serve no `gasPrice`, `v`, `r` and `s` on post-execution
   * transactions (type `0x7d`).
   */
  opStack: optionalGasPriceAndSignature() as OptionalGasPriceAndSignature & Preset<'opStack'>,
}

export type EvmSchemaPresetName = keyof typeof evmSchemas

/** The portal datasets whose preset a stream applies by itself, by dataset name or alias. */
export const evmSchemaDatasets = {
  'arbitrum-one': 'arbitrum',
  'cronos-mainnet': 'cronos',
  'etherlink-mainnet': 'etherlink',
  'etherlink-shadownet': 'etherlink',
  'hedera-mainnet': 'hedera',
  'ink-mainnet': 'opStack',
  'ink-sepolia': 'opStack',
  'mantle-mainnet': 'mantle',
  'metis-mainnet': 'metis',
  'optimism-mainnet': 'opStack',
  'optimism-sepolia': 'opStack',
  'soneium-mainnet': 'opStack',
  'soneium-minato-testnet': 'opStack',
  'unichain-mainnet': 'opStack',
  'unichain-sepolia': 'opStack',
} as const satisfies Record<string, EvmSchemaPresetName>

type Datasets = typeof evmSchemaDatasets

// The presets that a source applies: the preset of the dataset that each portal URL names. The type
// sees the dataset only in a literal URL, so a URL with a non-literal type can apply any preset.
// A client, an RPC or a custom source applies no preset and follows the `schema` option only.

type DatasetOfUrl<U extends string> = U extends `${string}/datasets/${infer D}`
  ? D extends `${infer Name}/`
    ? Name
    : D
  : never

type PresetOfDataset<D> = D extends keyof Datasets ? Datasets[D] : never

// `string` and a template type such as `https://host/${string}` give a record with an index signature.
type IsLiteral<U extends string> = Record<never, never> extends Record<U, unknown> ? false : true

type PresetsOfUrl<U> = U extends string
  ? true extends IsLiteral<U>
    ? PresetOfDataset<DatasetOfUrl<U>>
    : EvmSchemaPresetName
  : never

/** The presets of a stream on the portal `P`. */
export type PresetsOfPortal<P> = P extends string
  ? PresetsOfUrl<P>
  : P extends BlockStreamClient | { type: 'rpc' | 'custom' }
    ? never
    : P extends { url: infer U }
      ? PresetsOfUrl<U>
      : never

/** The presets of a stream on `Src`, one source or a source list. */
export type PresetsOfSource<Src> = Src extends readonly (infer Spec)[] ? PresetsOfPortal<Spec> : PresetsOfPortal<Src>

type IsWideUrl<U> = U extends string ? (true extends IsLiteral<U> ? false : true) : false

type HasWidePortalUrl<P> = P extends string
  ? IsWideUrl<P>
  : P extends BlockStreamClient | { type: 'rpc' | 'custom' }
    ? false
    : P extends { url: infer U }
      ? IsWideUrl<U>
      : false

/** `true` when a portal URL of `Src` has a type that is not a literal, so the type cannot see its dataset. */
export type HasWideSourceUrl<Src> = true extends (
  Src extends readonly (infer Spec)[]
    ? HasWidePortalUrl<Spec>
    : HasWidePortalUrl<Src>
)
  ? true
  : false

export function presetsOfSource(source: unknown): EvmSchemaPresetName[] {
  const specs: unknown[] = Array.isArray(source) ? source : [source]
  const presets = new Set<EvmSchemaPresetName>()

  for (const spec of specs) {
    const url = portalUrlOf(spec)
    const preset = url === undefined ? undefined : presetOfUrl(url)
    if (preset !== undefined) {
      presets.add(preset)
    }
  }

  return [...presets]
}

function portalUrlOf(spec: unknown): string | undefined {
  if (typeof spec === 'string') {
    return spec
  }

  const options = spec as { type?: unknown; url?: unknown } | null
  const otherSource = isBlockStreamClient(spec) || options?.type === 'rpc' || options?.type === 'custom'
  if (otherSource || typeof options?.url !== 'string') {
    return undefined
  }

  return options.url
}

// The same parse as `DatasetOfUrl`: the text after the first `/datasets/`, without one trailing `/`.
function presetOfUrl(url: string): EvmSchemaPresetName | undefined {
  const at = url.indexOf('/datasets/')
  if (at === -1) {
    return undefined
  }

  const rest = url.slice(at + '/datasets/'.length)
  const dataset = rest.endsWith('/') ? rest.slice(0, -1) : rest

  return Object.hasOwn(evmSchemaDatasets, dataset) ? evmSchemaDatasets[dataset as keyof Datasets] : undefined
}

// A part of the stream's rules that can be absent at run time keeps the preset part as a second case:
// the merge keeps the preset where the stream's rules say nothing.
type IfAbsent<Own, Preset> = undefined extends Own ? Preset : never

type MergeFlags<P, U> = Simplify<{
  [Flag in keyof P | keyof U]: Flag extends keyof U
    ? Flag extends keyof P
      ? U[Flag] | IfAbsent<U[Flag], P[Flag]>
      : U[Flag]
    : Flag extends keyof P
      ? P[Flag]
      : never
}>

type MergeField<P, U> = [NonNullable<U>] extends [never] ? P : MergeFlags<P, NonNullable<U>> | IfAbsent<U, P>

type MergeFields<P, U> = Simplify<{
  [F in keyof P | keyof U]: F extends keyof U
    ? F extends keyof P
      ? MergeField<P[F], U[F]>
      : U[F]
    : F extends keyof P
      ? P[F]
      : never
}>

type MergeRules<P, U> = U extends undefined
  ? P
  : Simplify<{
      [K in keyof P | keyof U]: K extends keyof U
        ? K extends keyof P
          ? MergeFields<P[K], NonNullable<U[K]>> | IfAbsent<U[K], P[K]>
          : U[K]
        : K extends keyof P
          ? P[K]
          : never
    }>

/**
 * The rules of a stream whose type has the presets `N`, with the `schema` option `S`. A union of
 * presets gives a union of rule sets, so a field is optional when any of them relaxes it.
 */
export type EffectiveSchemaRules<N, S extends SchemaRules | undefined> = [N] extends [never]
  ? S
  : N extends EvmSchemaPresetName
    ? Extract<MergeRules<(typeof evmSchemas)[N], S>, SchemaRules>
    : never

/** The rules that a stream applies: its presets, and over them its own rules. A flag of its own wins, also `false`. */
export function effectiveSchemaRules(
  presets: readonly EvmSchemaPresetName[],
  rules: SchemaRules | undefined,
): SchemaRules | undefined {
  if (presets.length === 0) {
    return rules
  }

  const merged = presets.reduce<SchemaRules>((acc, name) => mergeSchemaRules(acc, evmSchemas[name]), {})

  return mergeSchemaRules(merged, rules)
}

type AnyRules = Record<string, Record<string, object | undefined> | undefined>

/** Merges `rules` over `preset` flag by flag. A flag of `rules` wins, also `false`. */
export function mergeSchemaRules(preset: SchemaRules, rules: SchemaRules | undefined): SchemaRules {
  const own = (rules ?? {}) as AnyRules
  const merged: AnyRules = {}

  for (const section of new Set([...Object.keys(preset), ...Object.keys(own)])) {
    const fields: Record<string, object | undefined> = { ...(preset as AnyRules)[section] }
    for (const [field, rule] of Object.entries(own[section] ?? {})) {
      if (rule != null) {
        fields[field] = { ...fields[field], ...setFlags(rule) }
      }
    }
    merged[section] = fields
  }

  return merged as SchemaRules
}

// A flag set to `undefined` is not set, so it keeps the preset flag, as `MergeFlags` types it.
function setFlags(rule: object): object {
  return Object.fromEntries(Object.entries(rule).filter(([, value]) => value !== undefined))
}
