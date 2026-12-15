import { describe, expect, it, vi } from 'vitest'

import { PipelineStoppedError } from '~/core/errors.js'
import type { PortalCache } from '~/core/portal-source.js'
import { type PlanRequestArgs, type RequestPlanner } from '~/core/query-builder.js'
import { createTarget } from '~/core/target.js'
import { evmPortalStream, evmQuery } from '~/evm/index.js'
import { PortalClient } from '~/portal-client/client.js'
import { readAll } from '~/testing/index.js'
import { withPortal } from '~/testing/portal-fixture.js'

function hashOf(number: number) {
  return `0x${number.toString(16).padStart(64, '0')}`
}

/** Answers with every block of a fixed-length stretch, and records what it was asked. */
function stretches(length: number, calls: PlanRequestArgs[] = []): RequestPlanner<any> {
  return async (args) => {
    calls.push(args)

    return { request: { includeAllBlocks: true }, to: args.from + length - 1 }
  }
}

function blockNumbers(range: { from: number; to: number }, ...planners: RequestPlanner<any>[]) {
  let query = evmQuery().addFields({ block: { number: true, hash: true } })
  for (const planner of planners) {
    query = query.addPlannedRequest({ range, planner })
  }

  return query.build().pipe((blocks) => blocks.map((b) => b.header.number))
}

describe('Portal stream with request planners', () => {
  withPortal(
    'fetches a planned range as consecutive segments, each anchored to the one before',
    async ({ portal: openPortal }) => {
      const portal = await openPortal({ blocks: [], latest: 9 })
      const calls: PlanRequestArgs[] = []

      const stream = evmPortalStream({
        id: 'test',
        portal: portal.url,
        outputs: blockNumbers({ from: 0, to: 9 }, stretches(4, calls)),
      })

      const blocks = await readAll(stream)

      expect(blocks).toEqual([0, 1, 2, 3, 4, 5, 6, 7, 8, 9])
      expect(calls.map(({ from, to }) => ({ from, to }))).toEqual([
        { from: 0, to: 9 },
        { from: 4, to: 9 },
        { from: 8, to: 9 },
      ])
      expect(
        portal.requests.map(({ query }) => ({
          fromBlock: query.fromBlock,
          toBlock: query.toBlock,
          parentBlockHash: query.parentBlockHash,
        })),
      ).toEqual([
        { fromBlock: 0, toBlock: 3, parentBlockHash: undefined },
        { fromBlock: 4, toBlock: 7, parentBlockHash: hashOf(3) },
        { fromBlock: 8, toBlock: 9, parentBlockHash: hashOf(7) },
      ])
    },
  )

  withPortal('ends a segment where the first of several planners stops holding', async ({ portal: openPortal }) => {
    const portal = await openPortal({ blocks: [], latest: 9 })

    const stream = evmPortalStream({
      id: 'test',
      portal: portal.url,
      outputs: blockNumbers({ from: 0, to: 9 }, stretches(3), stretches(5)),
    })

    const blocks = await readAll(stream)

    expect(blocks).toEqual([0, 1, 2, 3, 4, 5, 6, 7, 8, 9])
    expect(portal.requests.map(({ query }) => [query.fromBlock, query.toBlock])).toEqual([
      [0, 2],
      [3, 5],
      [6, 8],
      [9, 9],
    ])
  })

  withPortal('merges the planned request into the static one of the range', async ({ portal: openPortal }) => {
    const portal = await openPortal({ blocks: [], latest: 3 })
    const planner: RequestPlanner<any> = async () => ({ request: { logs: [{ topic0: ['0xbb'] }] } })

    const outputs = evmQuery()
      .addFields({ block: { number: true, hash: true } })
      .addLogRequest({ range: { from: 0, to: 3 }, request: { topic0: ['0xaa'] } })
      .addPlannedRequest({ range: { from: 0, to: 3 }, planner })
      .build()

    await readAll(evmPortalStream({ id: 'test', portal: portal.url, outputs }))

    expect(portal.requests.map(({ query }) => query['logs'])).toEqual([[{ topic0: ['0xaa'] }, { topic0: ['0xbb'] }]])
  })

  withPortal(
    'fails on a planner answer that ends before the block it was asked for',
    async ({ portal: openPortal }) => {
      const portal = await openPortal({ blocks: [], latest: 9 })
      const planner: RequestPlanner<any> = async ({ from }) => ({ request: {}, to: from - 1 })

      const stream = evmPortalStream({
        id: 'test',
        portal: portal.url,
        outputs: blockNumbers({ from: 5, to: 9 }, planner),
      })

      await expect(readAll(stream)).rejects.toThrow(
        'A request planner asked for block 5 answered with a request that ends at 4',
      )
      expect(portal.requests).toEqual([])
    },
  )

  withPortal('fails when a planner fails', async ({ portal: openPortal }) => {
    const portal = await openPortal({ blocks: [], latest: 9 })
    const planner: RequestPlanner<any> = async () => {
      throw new Error('planner is broken')
    }

    const stream = evmPortalStream({
      id: 'test',
      portal: portal.url,
      outputs: blockNumbers({ from: 0, to: 9 }, planner),
    })

    await expect(readAll(stream)).rejects.toThrow('planner is broken')
  })

  withPortal('reads a planned range from the portal, not from the cache', async ({ portal: openPortal }) => {
    const portal = await openPortal({ blocks: [], latest: 9 })
    const cache: PortalCache = { getStream: vi.fn() }

    const stream = evmPortalStream({
      id: 'test',
      portal: portal.url,
      cache,
      outputs: blockNumbers({ from: 0, to: 9 }, stretches(5)),
    })

    expect(await readAll(stream)).toEqual([0, 1, 2, 3, 4, 5, 6, 7, 8, 9])
    expect(cache.getStream).not.toHaveBeenCalled()
  })

  withPortal('stops to wait for a planner when the pipe shuts down', async ({ portal: openPortal }) => {
    const portal = await openPortal({ blocks: [], latest: 9 })
    const planner: RequestPlanner<any> = async ({ from }) => {
      if (from === 0) {
        return { request: { includeAllBlocks: true }, to: 3 }
      }

      process.emit('SIGTERM', 'SIGTERM')

      return new Promise(() => {})
    }

    const blocks: number[] = []
    const target = createTarget<number[]>({
      write: async ({ read }) => {
        for await (const { data } of read()) {
          blocks.push(...data)
        }
      },
    })

    const run = evmPortalStream({
      id: 'test',
      portal: portal.url,
      logger: 'silent',
      outputs: blockNumbers({ from: 0, to: 9 }, planner),
    })
      .pipeTo(target, { shutdown: { timeout: '1s' } })
      .catch((error) => error)

    await expect(run).resolves.toBeInstanceOf(PipelineStoppedError)
    expect(blocks).toEqual([0, 1, 2, 3])
  })

  withPortal(
    'sends the fallback of the largest answer when the answers together are too large',
    async ({ portal: openPortal }) => {
      const portal = await openPortal({ blocks: [], latest: 3 })

      // About 135 KB and 160 KB of addresses: each fits the limit alone, but not both
      const addresses = (count: number, prefix: string) =>
        Array.from({ length: count }, (_, i) => `0x${prefix}${i.toString(16).padStart(39, '0')}`)
      const answer = (count: number, prefix: string, topic: string): RequestPlanner<any> => {
        return async () => ({
          request: { logs: [{ address: addresses(count, prefix), topic0: [topic] }] },
          fallback: { logs: [{ topic0: [topic] }] },
        })
      }

      const outputs = evmQuery()
        .addFields({ block: { number: true, hash: true } })
        .addPlannedRequest({ range: { from: 0, to: 3 }, planner: answer(3_000, 'a', '0xaa') })
        .addPlannedRequest({ range: { from: 0, to: 3 }, planner: answer(3_500, 'b', '0xbb') })
        .build()

      await readAll(evmPortalStream({ id: 'test', portal: portal.url, outputs }))

      const logs = portal.requests.map(({ query }) => query['logs'] as { address?: string[]; topic0: string[] }[])
      expect(logs.map((requests) => requests.map((r) => [r.topic0[0], r.address?.length]))).toEqual([
        [
          ['0xaa', 3_000],
          ['0xbb', undefined],
        ],
      ])
    },
  )

  withPortal('continues a segment that the source ended early from its last block', async ({ portal: openPortal }) => {
    const portal = await openPortal({ blocks: [], latest: 9, blocksPerResponse: 2 })

    // The first stream ends after its first response, as a source that has no more data for the range
    const getStream = PortalClient.prototype.getStream
    vi.spyOn(PortalClient.prototype, 'getStream').mockImplementationOnce(async function* (
      this: PortalClient,
      ...args: Parameters<PortalClient['getStream']>
    ) {
      for await (const batch of getStream.apply(this, args)) {
        yield batch

        return
      }
    } as PortalClient['getStream'])

    const calls: PlanRequestArgs[] = []
    const stream = evmPortalStream({
      id: 'test',
      portal: { url: portal.url, maxBytes: 1 },
      outputs: blockNumbers({ from: 0, to: 9 }, stretches(5, calls)),
    })

    expect(await readAll(stream)).toEqual([0, 1, 2, 3, 4, 5, 6, 7, 8, 9])
    expect(calls.map(({ from }) => from)).toEqual([0, 2, 7])
    expect(portal.requests.map(({ query }) => [query.fromBlock, query.parentBlockHash])).toContainEqual([2, hashOf(1)])
  })

  withPortal('counts the type, the bounds and the parent hash against the limit', async ({ portal: openPortal }) => {
    const portal = await openPortal({ blocks: [], latest: 3 })

    // Just under the limit with the fields alone
    const fields = { block: { number: true, hash: true } }
    const request = (length: number) => ({ logs: [{ topic0: [`0x${'a'.repeat(length)}`] }] })
    const base = JSON.stringify({ ...request(0), fields }).length
    const fallback = { logs: [{ topic0: ['0xbb'] }] }
    const planner: RequestPlanner<any> = async () => ({ request: request(256 * 1024 - base - 10), fallback })

    const outputs = evmQuery()
      .addFields(fields)
      .addPlannedRequest({ range: { from: 0, to: 3 }, planner })
      .build()
    await readAll(evmPortalStream({ id: 'test', portal: portal.url, outputs }))

    expect(portal.requests.map(({ query }) => query['logs'])).toEqual([fallback.logs])
  })
})
