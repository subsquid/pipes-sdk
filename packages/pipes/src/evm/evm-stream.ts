import { registerFallbackMetrics } from '~/core/fallback/metrics.js'
import { ChainStreamOptions, pipeLogger } from '~/core/index.js'

import { BlockStreamClient } from '../portal-client/index.js'
import * as evm from '../portal-client/query/evm.js'
import { EvmFallbackOptions, EvmSourceSpec, createEvmFallbackClient, resolveEvmSource } from './evm-fallback.js'
import {
  EvmCheckedRules,
  EvmOutputs,
  EvmSchemaOption,
  EvmSchemaRules,
  EvmStreamChecks,
  createEvmPortalStream,
} from './evm-portal-source.js'
import { EffectiveSchemaRules, PresetsOfSource, presetsOfSource } from './evm-schemas.js'

/**
 * Where an EVM stream reads its blocks from:
 *
 * - one source: a portal dataset URL or portal client options, a `{type: 'rpc', url}` JSON-RPC
 *   endpoint, or a ready client (a `PortalClient` or any custom {@link BlockStreamClient});
 * - an **array of sources in preference order**. The stream then drives the first available source
 *   and fails over (and switches back) between them; see {@link EvmSourceSpec} and the `fallback`
 *   option.
 */
export type EvmStreamSource = EvmSourceSpec | BlockStreamClient | EvmSourceSpec[]

export interface EvmStreamOptions<
  Out extends EvmOutputs,
  S extends EvmSchemaRules | undefined = undefined,
  Src extends EvmStreamSource | readonly EvmSourceSpec[] = EvmStreamSource,
> extends Omit<ChainStreamOptions<Out>, 'portal'>,
    EvmSchemaOption<S> {
  /**
   * Where to read blocks from — see {@link EvmStreamSource}. On a portal URL of a dataset of
   * `evmSchemaDatasets`, the stream applies the dataset's preset. When a URL is not a literal, the
   * block type has the fields that any preset relaxes as optional. An RPC or a custom source gets no
   * preset: set `schema` to the preset of its chain.
   */
  source: Src
  /** Fallback behavior when `source` is a source list. Rejected for a single source. */
  fallback?: EvmFallbackOptions
}

/** The rules that a stream on `Src` with the `schema` option `S` applies. */
export type EvmSourceRules<Src, S extends EvmSchemaRules | undefined> = EffectiveSchemaRules<PresetsOfSource<Src>, S>

/**
 * Streams EVM data from a portal, a JSON-RPC endpoint, or an ordered fallback list of both.
 *
 * @experimental The source-list and RPC paths are new; `evmPortalStream` stays the stable entry
 * point for a single portal.
 */
export function evmStream<
  Out extends EvmOutputs,
  const S extends EvmSchemaRules | undefined = undefined,
  const Src extends EvmStreamSource | readonly EvmSourceSpec[] = EvmStreamSource,
>({
  source,
  fallback,
  logger,
  ...options
}: EvmStreamOptions<Out, S, Src> & EvmStreamChecks<Out, S, EvmCheckedRules<Src, S>>) {
  if (source == null) {
    throw new Error('`source` is required')
  }
  if (fallback && !Array.isArray(source)) {
    throw new Error(
      '`fallback` requires `source` to be an array of sources — a single source has nothing to fall back to',
    )
  }

  // One logger instance for the whole pipe. Resolving it here rather than letting the stream and
  // the fallback each resolve the same level would leave the pipe logging through two instances.
  const log = pipeLogger(options.id, logger)

  type E = EvmSourceRules<Src, S>
  const presets = presetsOfSource(source)

  if (!isSourceList(source)) {
    return createEvmPortalStream<Out, E>({ ...options, portal: resolveEvmSource(source), logger: log }, presets)
  }

  // The fallback logs source switches and health transitions; it is part of this pipe, so it
  // logs through the pipe's logger (and carries its id) unless the caller overrode it.
  const client = createEvmFallbackClient([...source], { ...fallback, logger: fallback?.logger ?? log })

  // Create the stream first: it throws on invalid options, and then the metrics must not hold the client.
  const stream = createEvmPortalStream<Out, E>({ ...options, portal: client, logger: log }, presets)
  if (options.metrics) {
    registerFallbackMetrics(options.metrics.metrics, client, options.id)
  }

  return stream
}

function isSourceList(source: EvmStreamSource | readonly EvmSourceSpec[]): source is readonly EvmSourceSpec[] {
  return Array.isArray(source)
}
