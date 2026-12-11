/**
 * Plausible epoch seconds (2023-11-14) that mock blocks count up from. A block timestamp
 * outside the plausibility window is dropped as untrustworthy by `toEpochSeconds` — a cursor
 * round-trip through a class-T sync column would lose it, so fixtures must stay inside.
 *
 * It lives apart from `evm/mock-block.ts`: that module imports `viem`, a dev dependency,
 * and `@subsquid/pipes/testing` must load without it.
 */
export const MOCK_GENESIS_TIMESTAMP = 1_700_000_000
