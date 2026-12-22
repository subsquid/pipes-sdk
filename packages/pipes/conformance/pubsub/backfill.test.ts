import { expect } from 'vitest'

import { S1_PUBSUB, describeEachState, it, runToEnd } from './harness.js'

const scenario = S1_PUBSUB

/**
 * An uninterrupted run and a no-op restart of S1 to the bus (CT-1). `runToEnd` fails any run that does not end in S1's
 * end state: a consumer of the bus and the oracle both hold every row of S1, the state holds the
 * cursor at the range end and the last floor reported, the outbox is empty, and the store passes
 * every structural validator. Each test adds the claim in its title.
 */
describeEachState('Pub/Sub (class C) · S1 backfill · uninterrupted run and no-op restart (CT-1)', () => {
  it('a restart with nothing left to read sends no request and publishes nothing (INV-10)', async ({
    simulateS1,
    pubsub,
  }) => {
    const simulator = await simulateS1()
    // One oracle for both runs, so it can tell the restart recovered a state it committed (CN-40).
    const model = scenario.oracle()

    const first = await runToEnd({ scenario, simulator, pubsub, model })
    // Preserve the uninterrupted-run assertion as well as the no-op restart checks.
    expect(first.wire).toHaveLength(first.sequence)
    const requestsBefore = simulator.chain.requests.length
    const second = await runToEnd({ scenario, simulator, pubsub, model })

    expect(second).toStrictEqual(first)
    expect(simulator.chain.requests).toHaveLength(requestsBefore)
  })
})
