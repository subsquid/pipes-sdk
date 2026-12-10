import { describe, expect, it } from 'vitest'

import { FactoryStoreBehindError, ForkOnFinalizedStreamError, PipeError, SdkErrorName } from './errors.js'

describe('ForkOnFinalizedStreamError (E1005)', () => {
  it('is a fork-handling PipeError carrying code E1005 and a docs link', () => {
    const err = new ForkOnFinalizedStreamError()

    expect(err).toBeInstanceOf(PipeError)
    expect(err.code).toBe('E1005')
    expect(err.name).toBe(SdkErrorName.ForkHandling)
    expect(err.message).toContain('already final')
    expect(err.message).toContain('See: https://docs.sqd.dev/en/sdk/pipes-sdk/errors/E1005')
  })
})

describe('FactoryStoreBehindError (E0006)', () => {
  // A custom store adapter can have no `location`
  it('names no store when the adapter gives no location', () => {
    const error = new FactoryStoreBehindError({
      storeState: 'holds no events of this factory',
      neededBlocks: 'blocks 1-2',
      pipeId: 'my-pipe',
    })

    expect(error.message).toContain('  5. Delete the factory store, if no other pipe uses it.\n')
  })
})
