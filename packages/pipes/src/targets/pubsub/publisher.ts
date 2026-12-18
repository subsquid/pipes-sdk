import type { BatchPublishOptions, ClientConfig, FlowControlOptions, PubSub, Topic } from '@google-cloud/pubsub'

import { Logger } from '~/core/index.js'

import { PUBSUB_ERROR_CODES, PubsubTargetError } from './errors.js'

export type TopicSetup = 'validate' | 'create' | 'none'

export type PublisherOptions = {
  /** Close the client with the publisher. A client the caller passed in stays open: it may be shared. */
  ownsClient?: boolean
  messageOrdering: boolean
  batching?: BatchPublishOptions
  flowControl?: FlowControlOptions
  topicSetup: TopicSetup
}

export type PublishMessage = {
  rowId: number
  topic: string
  orderingKey: string
  attributes: Record<string, string>
  payload: Uint8Array
}

/**
 * Result of one outbox drain. `confirmed` holds the row ids whose publish was acknowledged —
 * only those may leave the outbox. A partition stops at its first failure, so the rows behind
 * it stay queued with their original seq and bytes.
 */
export type DrainResult = {
  confirmed: number[]
  bytes: number
  error?: unknown
}

/**
 * The client seam. The target speaks only this interface, so the whole write/fork protocol is
 * testable without a PubSub endpoint, and a different transport stays a drop-in.
 */
export interface Publisher {
  /** Called once at start: validate (default), create (dev), or skip topic administration. */
  setup(topics: string[], logger: Logger): Promise<void>
  /** Publish the outbox in the given order, partition by partition. */
  drain(rows: PublishMessage[]): Promise<DrainResult>
  close(): Promise<void>
}

// Unambiguous: a separator-joined string would put ("a", "b c") and ("a b", "c") in one partition.
const partitionOf = (row: { topic: string; orderingKey: string }) => JSON.stringify([row.topic, row.orderingKey])

/**
 * Groups an outbox drain into partitions, preserving each partition's enqueue order.
 * Without message ordering the key is empty, so a topic is one group — publishing stays
 * concurrent across topics and the client keeps batching within each.
 */
export function partitionRows<T extends { topic: string; orderingKey: string }>(rows: T[]): T[][] {
  if (rows.length === 0) return []

  const firstTopic = rows[0]!.topic
  const firstKey = rows[0]!.orderingKey
  let singlePartition = true
  for (let i = 1; i < rows.length; i++) {
    const row = rows[i]!
    if (row.topic !== firstTopic || row.orderingKey !== firstKey) {
      singlePartition = false
      break
    }
  }
  if (singlePartition) return [rows]

  const groups = new Map<string, T[]>()

  for (const row of rows) {
    const key = partitionOf(row)
    const group = groups.get(key)
    if (group) {
      group.push(row)
    } else {
      groups.set(key, [row])
    }
  }

  return [...groups.values()]
}

export class GooglePubsubPublisher implements Publisher {
  readonly #client: PubSub
  readonly #options: PublisherOptions
  readonly #topics = new Map<string, Topic>()

  constructor(client: PubSub, options: PublisherOptions) {
    this.#client = client
    this.#options = options
  }

  async setup(topics: string[], logger: Logger): Promise<void> {
    if (this.#options.topicSetup === 'none') return

    for (const name of topics) {
      const topic = this.#topic(name)
      const [exists] = await topic.exists()
      if (exists) continue

      if (this.#options.topicSetup === 'validate') {
        throw new PubsubTargetError(PUBSUB_ERROR_CODES.TOPIC_NOT_FOUND, [
          `Topic "${name}" does not exist in project "${this.#client.projectId}".`,
          'Create it first, or set `topicSetup: "create"` (dev convenience — it needs admin IAM). ' +
            '`topicSetup: "none"` skips the check entirely for least-privilege deployments.',
        ])
      }

      await topic.create()
      logger.info(`created topic "${name}"`)
    }
  }

  #topic(name: string): Topic {
    const existing = this.#topics.get(name)
    if (existing) return existing

    const topic = this.#client.topic(name, {
      batching: this.#options.batching,
      flowControlOptions: this.#options.flowControl,
      messageOrdering: this.#options.messageOrdering,
    })
    this.#topics.set(name, topic)

    return topic
  }

  async #drainPartition(partition: PublishMessage[]): Promise<{ done: number[]; published: number; error: unknown }> {
    const first = partition[0]!
    const topic = this.#topic(first.topic)
    const orderingKey = first.orderingKey || undefined
    let firstFailedIndex = -1
    let firstError: unknown

    // Fire the whole partition so the client can batch it, attaching a rejection handler
    // synchronously to every publish so Node never reports unhandled rejections, without
    // allocating a per-row `{ ok, error }` wrapper object on the happy path.
    const pending = new Array<Promise<unknown>>(partition.length)
    for (let i = 0; i < partition.length; i++) {
      const row = partition[i]!
      const idx = i
      pending[i] = topic
        .publishMessage({
          data: Buffer.from(row.payload.buffer, row.payload.byteOffset, row.payload.byteLength),
          attributes: row.attributes,
          orderingKey,
        })
        .then(undefined, (err: unknown) => {
          if (firstFailedIndex === -1 || idx < firstFailedIndex) {
            firstFailedIndex = idx
            firstError = err
          }
        })
    }

    await Promise.all(pending)

    // Only the confirmed prefix may leave the outbox. Ordered delivery requires this;
    // without ordering it conservatively republishes any success that followed a failure.
    const confirmedCount = firstFailedIndex === -1 ? partition.length : firstFailedIndex
    const done = new Array<number>(confirmedCount)
    let published = 0
    for (let i = 0; i < confirmedCount; i++) {
      const row = partition[i]!
      done[i] = row.rowId
      published += row.payload.byteLength
    }

    if (firstFailedIndex !== -1) {
      // Ordered publishing latches the key on error: without this every later publish
      // on that partition rejects immediately, including our own republish.
      if (this.#options.messageOrdering && orderingKey) {
        topic.resumePublishing(orderingKey)
      }
      return { done, published, error: firstError }
    }

    return { done, published, error: undefined }
  }

  async drain(rows: PublishMessage[]): Promise<DrainResult> {
    if (rows.length === 0) return { confirmed: [], bytes: 0 }

    const partitions = partitionRows(rows)
    if (partitions.length === 1) {
      const result = await this.#drainPartition(partitions[0]!)
      return { confirmed: result.done, bytes: result.published, error: result.error }
    }

    const results = await Promise.all(partitions.map((partition) => this.#drainPartition(partition)))
    const confirmed: number[] = []
    let bytes = 0
    let error: unknown

    for (const result of results) {
      // Avoid `confirmed.push(...result.done)` which can overflow the call stack on huge batches.
      for (let i = 0; i < result.done.length; i++) {
        confirmed.push(result.done[i]!)
      }
      bytes += result.published
      error ??= result.error
    }

    return { confirmed, bytes, error }
  }

  async close(): Promise<void> {
    for (const topic of this.#topics.values()) {
      await topic.flush().catch(() => undefined)
    }
    this.#topics.clear()

    if (this.#options.ownsClient) {
      await this.#client.close()
    }
  }
}

/** Accepts a constructed client or the config to build one, so tests and emulators both work. */
export async function resolvePubsubClient(pubsub: PubSub | ClientConfig): Promise<PubSub> {
  if (typeof (pubsub as PubSub).topic === 'function') return pubsub as PubSub

  const { PubSub: Client } = await import('@google-cloud/pubsub')

  return new Client(pubsub as ClientConfig)
}
