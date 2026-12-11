import { describe, expect, it, vi } from 'vitest'

// `viem` is a dev dependency: a consumer of `@subsquid/pipes/testing` does not have it.
vi.mock('viem', () => {
  throw new Error('viem is not installed')
})

describe('@subsquid/pipes/testing', () => {
  it('loads without viem', async () => {
    // With `isolate: false`, an earlier test file can leave the entry cached.
    vi.resetModules()
    const testing = await import('./index.js')

    expect(testing.mockPortal).toBeTypeOf('function')
  })
})
