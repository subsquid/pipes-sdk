import type { EvmSchemaRules } from './evm-portal-source.js'

/**
 * Schema rules for chains whose portal data breaks the default EVM schema.
 * Pass one as the `schema` option of `evmPortalStream` or `evmStream`.
 *
 * @example
 * evmPortalStream({ id, portal, outputs, schema: evmSchemas.mantle })
 */
export const evmSchemas = {
  /** Cronos serves `effectiveGasPrice: null` on legacy transactions. */
  cronos: {
    transaction: {
      effectiveGasPrice: { optional: true },
    },
  },
  /** Mantle serves `effectiveGasPrice: null` and `type: null` on the transactions of blocks 0 to 29,459. */
  mantle: {
    transaction: {
      effectiveGasPrice: { optional: true },
      type: { optional: true },
    },
  },
} as const satisfies Record<string, EvmSchemaRules>
