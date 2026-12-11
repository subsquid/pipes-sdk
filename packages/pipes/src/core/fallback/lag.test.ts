import { describe, expect, it } from 'vitest'

import { LagInput, isLagging, needsActiveClaim } from './lag.js'

// The frontier at 100, maxLagBlocks 10.
const at = (others: number | undefined): LagInput => ({ others, frontier: 100, maxLag: 10 })

describe('isLagging', () => {
  it.for([
    // name, the others' best claim, the active claim, lagging, whether the active claim is needed
    ['no reference', undefined, 50, false, false],
    ['within maxLag of the reference', 110, 50, false, false],
    ['the reference behind the frontier', 50, 40, false, false],
    ['behind, the active claim unknown', 500, undefined, false, true],
    ["behind, read to the source's head, which lags", 500, 100, true, true],
    ["behind, the source's head below the frontier", 500, 90, true, true],
    ["behind, within maxLag of the source's head", 500, 110, true, true],
    ["behind, more than maxLag from the source's head", 500, 111, false, true],
    ['behind, the source claims the tip: a slow consumer', 500, 495, false, true],
    ['behind, the source exactly maxLag behind the others', 120, 110, false, true],
    ['behind, the source maxLag + 1 behind the others', 121, 110, true, true],
  ] as const)('%s', ([, others, activeClaim, lagging, needed]) => {
    expect(isLagging({ ...at(others), activeClaim })).toBe(lagging)
    expect(needsActiveClaim(at(others))).toBe(needed)
  })
})
