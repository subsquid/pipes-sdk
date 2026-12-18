import type { PubSub, Topic } from '@google-cloud/pubsub'
import { afterEach, describe, expect, it, vi } from 'vitest'

import { testLogger } from '~/testing/index.js'

import type { PublishMessage } from './publisher.js'
import { GooglePubsubPublisher, partitionRows } from './publisher.js'

type WireRow = PublishMessage

function row(overrides: Partial<WireRow> = {}): WireRow {
  return {
    rowId: 1,
    topic: 'blocks',
    orderingKey: '',
    attributes: {},
    payload: new TextEncoder().encode('{"_id":"row-1"}'),
    ...overrides,
  }
}

/** A client whose publishes resolve or reject per row id, with no network anywhere near it. */
function fakeClient(outcome: (id: string) => Promise<string>) {
  const resumed: string[] = []
  const topics = new Map<string, Topic>()

  const client = {
    projectId: 'test',
    topic(name: string) {
      const existing = topics.get(name)
      if (existing) return existing

      const topic = {
        publishMessage: ({ data }: { data: Uint8Array }) => outcome(JSON.parse(new TextDecoder().decode(data))._id),
        resumePublishing: (key: string) => resumed.push(key),
        flush: async () => undefined,
        exists: async () => [true],
      } as unknown as Topic
      topics.set(name, topic)

      return topic
    },
    close: async () => undefined,
  } as unknown as PubSub

  return { client, resumed }
}

const unhandled: unknown[] = []
const onUnhandled = (reason: unknown) => unhandled.push(reason)

afterEach(() => {
  process.off('unhandledRejection', onUnhandled)
  unhandled.length = 0
  vi.restoreAllMocks()
})

describe('partitionRows', () => {
  it('returns empty for an empty batch and fast-paths a single homogeneous partition', () => {
    expect(partitionRows([])).toEqual([])

    const single = [
      { topic: 'blocks', orderingKey: '' },
      { topic: 'blocks', orderingKey: '' },
    ]
    const partitions = partitionRows(single)
    expect(partitions).toHaveLength(1)
    expect(partitions[0]).toBe(single)
  })

  it('keeps identities apart that a separator-joined key would merge', () => {
    const partitions = partitionRows([
      { topic: 'a', orderingKey: 'b c' },
      { topic: 'a b', orderingKey: 'c' },
    ])

    expect(partitions).toHaveLength(2)
  })
})

describe('GooglePubsubPublisher', () => {
  it.each([
    ['closes a client it owns', true, 1],
    ['leaves a client of the caller open', false, 0],
    ['leaves a client open by default', undefined, 0],
  ])('%s', async (_title, ownsClient, closes) => {
    const { client } = fakeClient(async () => 'message-id')
    const close = vi.fn(async () => {})
    Object.assign(client, { close })

    const publisher = new GooglePubsubPublisher(client, { ownsClient, messageOrdering: false, topicSetup: 'none' })
    await publisher.close()

    expect(close).toHaveBeenCalledTimes(closes)
  })

  it('confirms only the prefix before a failed publish', async () => {
    const { client } = fakeClient(async (id) => {
      if (id === 'b') throw new Error('publish failed')

      return 'message-id'
    })
    const publisher = new GooglePubsubPublisher(client, { messageOrdering: false, topicSetup: 'none' })

    const result = await publisher.drain([
      row({ rowId: 1, payload: new TextEncoder().encode('{"_id":"a"}') }),
      row({ rowId: 2, payload: new TextEncoder().encode('{"_id":"b"}') }),
      row({ rowId: 3, payload: new TextEncoder().encode('{"_id":"c"}') }),
    ])

    expect(result.confirmed).toEqual([1])
    expect(result.error).toMatchObject({ message: 'publish failed' })
  })

  it('observes every publish, so a second failure is not an unhandled rejection', async () => {
    process.on('unhandledRejection', onUnhandled)

    const { client } = fakeClient(async (id) => {
      throw new Error(`publish failed: ${id}`)
    })
    const publisher = new GooglePubsubPublisher(client, { messageOrdering: false, topicSetup: 'none' })

    const result = await publisher.drain([
      row({ rowId: 1, payload: new TextEncoder().encode('{"_id":"a"}') }),
      row({ rowId: 2, payload: new TextEncoder().encode('{"_id":"b"}') }),
    ])

    expect(result.confirmed).toEqual([])
    expect(result.error).toMatchObject({ message: 'publish failed: a' })

    // The rejection of the second publish is reported through the drain result, not left to
    // surface later as a process-level unhandled rejection.
    await new Promise((resolve) => setImmediate(resolve))
    expect(unhandled).toEqual([])
  })

  it('unlatches an ordered partition so the republish can proceed', async () => {
    const { client, resumed } = fakeClient(async () => {
      throw new Error('publish failed')
    })
    const publisher = new GooglePubsubPublisher(client, { messageOrdering: true, topicSetup: 'none' })

    await publisher.drain([row({ orderingKey: 'blocks' })])

    expect(resumed).toEqual(['blocks'])
  })

  it('publishes partitions independently — one failure does not block another key', async () => {
    const { client } = fakeClient(async (id) => {
      if (id === 'a') throw new Error('publish failed')

      return 'message-id'
    })
    const publisher = new GooglePubsubPublisher(client, { messageOrdering: true, topicSetup: 'none' })

    const result = await publisher.drain([
      row({ rowId: 1, orderingKey: 'pool-a', payload: new TextEncoder().encode('{"_id":"a"}') }),
      row({ rowId: 2, orderingKey: 'pool-b', payload: new TextEncoder().encode('{"_id":"b"}') }),
    ])

    expect(result.confirmed).toEqual([2])
  })

  it('reports the earliest failed index even when a later publish rejects first', async () => {
    const { client } = fakeClient(async (id) => {
      if (id === 'b') {
        await new Promise((resolve) => setTimeout(resolve, 15))
        throw new Error('earlier failure')
      }
      if (id === 'c') {
        throw new Error('later failure')
      }

      return 'message-id'
    })
    const publisher = new GooglePubsubPublisher(client, { messageOrdering: false, topicSetup: 'none' })

    const result = await publisher.drain([
      row({ rowId: 1, payload: new TextEncoder().encode('{"_id":"a"}') }),
      row({ rowId: 2, payload: new TextEncoder().encode('{"_id":"b"}') }),
      row({ rowId: 3, payload: new TextEncoder().encode('{"_id":"c"}') }),
    ])

    expect(result.confirmed).toEqual([1])
    expect(result.error).toMatchObject({ message: 'earlier failure' })
  })

  it('refuses a missing topic under the default setup', async () => {
    const client = {
      projectId: 'test',
      topic: () => ({ exists: async () => [false] }) as unknown as Topic,
      close: async () => undefined,
    } as unknown as PubSub

    const publisher = new GooglePubsubPublisher(client, { messageOrdering: false, topicSetup: 'validate' })

    await expect(publisher.setup(['missing'], testLogger())).rejects.toMatchObject({ code: 'E2401' })
  })
})
