import { ValidationFailure, Validator } from '@subsquid/util-internal-validation'

import { BlockValidationError } from '~/core/errors.js'

import type { BlockMismatch } from './evm.js'

/**
 * `castBlocks` with a callback that can name several failures of one block.
 * The package does not export it, because the public `castBlocks` keeps its single-failure callback.
 */
export function castBlocksWith<Block>(
  schema: Validator<Block, any>,
  blocks: unknown[],
  explain?: (failure: ValidationFailure, block: unknown) => BlockMismatch,
): Block[] {
  return blocks.map((block) => {
    const result = schema.cast(block)
    if (result instanceof ValidationFailure) {
      const number = (block as { header?: { number?: unknown } } | null)?.header?.number
      const { failures, rule } = explain?.(result, block) ?? { failures: [result] }

      throw new BlockValidationError({
        block: typeof number === 'number' ? number : undefined,
        failures: failures.map(String),
        rule,
      })
    }

    return result
  })
}
