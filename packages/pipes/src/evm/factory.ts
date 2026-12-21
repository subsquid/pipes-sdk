import { AbiEvent } from '@subsquid/evm-abi'
import type { Codec } from '@subsquid/evm-codec'

import { FactoryStoreBehindError } from '~/core/errors.js'
import { BlockCursor, Logger, PortalRange, createTarget } from '~/core/index.js'
import { arrayify } from '~/internal/array.js'
import { BlockStreamClient } from '~/portal-client/client.js'
import { Log, LogRequest } from '~/portal-client/query/evm.js'

import {
  EventWithArgs,
  EventWithArgsInput,
  FactoryEvent,
  IndexedParams,
  buildEventTopics,
  evmEventDecoder,
  getNormalizedEventParams,
  isEventWithArgs,
} from './evm-decoder.js'
import { evmPortalStream } from './evm-portal-source.js'

export type EventArgs = {
  [key: string]: Codec<any> & { indexed?: boolean }
}

/** @internal */
export type InternalFactoryEvent<T extends EventArgs> = {
  childAddress: string
  factoryAddress: string
  blockNumber: number
  transactionIndex: number
  logIndex: number
  event: DecodedAbiEvent<T>
}

/** The blocks whose events of one factory configuration a store holds. Several factories can share a store. */
export type FactoryProgress = {
  /** The key of the factory configuration: its addresses, event and indexed parameters. */
  factory: string
  from: number
  to: number
  /**
   * The last block that was final when the store took it. A fork cannot change the children up to here,
   * but it can change the ones above it, also after a crash. Absent: the store does not know.
   */
  finalizedTo?: number
}

export interface FactoryPersistentAdapter<T extends InternalFactoryEvent<any>> {
  all(): Promise<T[]>
  all(params: IndexedParams<AbiEvent<any>>): Promise<T[]>
  lookup(parameter: string): Promise<T | null>
  /** Stores the entities. Keep `progress` in the same transaction as the entities. */
  save(entities: T[], progress?: FactoryProgress): Promise<void>
  /** Removes the entities above `blockNumber`, and lowers the `to` of each factory progress to it. */
  remove(blockNumber: number): Promise<void>
  migrate(): Promise<void>
  /**
   * The progress of the factory: `null` when the store holds no events of this factory, `undefined` when
   * the store does not record progress. The decoder does not check a store without progress, or without
   * this method.
   */
  progress?(factory: string): Promise<Omit<FactoryProgress, 'factory'> | null | undefined>
  /** Where the store keeps its data, such as a file path. Error messages show it. */
  readonly location?: string
}

export type DecodedAbiEvent<T extends EventArgs> = ReturnType<AbiEvent<T>['decode']>

export type FactoryLookaheadFilter = 'list' | 'set'

export type FactoryLookaheadOptions = {
  /**
   * How a query names the children:
   *
   * - `'list'`: an address list in every child-event request.
   * - `'set'`: one fuse8 set per query, that every child-event request refers to. A set costs
   *   about 1.6 bytes per child, so far more children fit. It also passes about one other address
   *   in 256, and the decoder drops those logs as it drops the logs of a topic-only query. Only
   *   workers on the dynamic query engine (2.17.0 and later), behind a portal that forwards
   *   `sets`, serve such a query. Anywhere else the query fails.
   *
   * @default 'list'
   */
  filter?: FactoryLookaheadFilter
  /** Read with `filter: 'list'` only */
  list?: {
    /**
     * The most addresses the lists of one query may carry. Every child-event request repeats the
     * list, so the limit counts the addresses of all of them together: with two child events,
     * 5,000 holds 2,500 children. When the children up to a block no longer fit, child events from
     * that block on are fetched by topic alone.
     *
     * @default 5_000: about 225 KB, inside the portal's default 256 KiB
     */
    maxAddresses?: number
  }
  /** Read with `filter: 'set'` only */
  set?: {
    /**
     * The most children the set of one query may hold. When the children up to a block no longer
     * fit, child events from that block on are fetched by topic alone.
     *
     * @default 150_000: about 230 KB, inside the portal's default 256 KiB
     */
    maxAddresses?: number
  }
  /**
   * The fewest blocks one address filter must cover, in either mode. A new filter starts a new
   * portal stream, which is not worth it for a short stretch. Closer than this to the finalized
   * head, child events are fetched by topic alone for the rest of the run.
   *
   * @default 10_000
   */
  minBlocksPerFilter?: number
}

/** The lookahead options with the defaults applied and only the limit of the chosen filter */
export type ResolvedFactoryLookaheadOptions = {
  filter: FactoryLookaheadFilter
  maxAddresses: number
  minBlocksPerFilter: number
}

const DEFAULT_LOOKAHEAD_MAX_LIST_ADDRESSES = 5_000
const DEFAULT_LOOKAHEAD_MAX_SET_ADDRESSES = 150_000
const DEFAULT_LOOKAHEAD_MIN_BLOCKS_PER_FILTER = 10_000

export type ContractFactoryOptions<T extends EventArgs> = {
  address: string | string[]
  event: AbiEvent<T> | EventWithArgsInput<AbiEvent<T>>
  childAddressField: keyof T | ((data: DecodedAbiEvent<T>) => string | null)
  /**
   * It is safe to use `any` here because the FactoryPersistentAdapter generic argument
   * will be inferred in the constructor of `Factory`
   */
  database:
    | FactoryPersistentAdapter<InternalFactoryEvent<any>>
    | Promise<FactoryPersistentAdapter<InternalFactoryEvent<any>>>
  /**
   * Fetches child events with a server-side address filter instead of by topic alone.
   *
   * A second, light stream scans the factory events of finalized blocks ahead of the main stream.
   * The main stream then fetches each stretch of blocks filtered by every child created up to its
   * end. Near the finalized head, or when the children no longer fit into one query, it fetches
   * child events by topic alone, as it does for the whole range without this option.
   *
   * @default false
   */
  lookahead?: boolean | FactoryLookaheadOptions
}

export class Factory<T extends EventArgs> {
  #batch: InternalFactoryEvent<T>[] = []
  #db?: FactoryPersistentAdapter<InternalFactoryEvent<T>>
  readonly #addresses: Set<string>
  readonly #event: AbiEvent<T>
  readonly #params: IndexedParams<AbiEvent<T>>
  readonly #key: string
  // The blocks that this run can record in the store. Set by `resume()`.
  #from?: number
  #to?: number

  constructor(private options: ContractFactoryOptions<T>) {
    this.#addresses = new Set(arrayify(this.options.address).map((a) => a.toLowerCase()))

    if (isEventWithArgs(this.options.event)) {
      this.#event = this.options.event.event
      this.#params = getNormalizedEventParams(this.options.event.params)
    } else {
      this.#event = this.options.event
      this.#params = {}
    }

    const childField = typeof options.childAddressField === 'string' ? options.childAddressField : undefined
    this.#key = factoryKey({
      addresses: this.factoryAddress(),
      topic: this.#event.topic,
      params: this.#params,
      childField,
    })
  }

  factoryAddress(): string[] {
    return Array.from(this.#addresses)
  }

  factoryTopic() {
    return this.#event.topic
  }

  factoryEventParams(): IndexedParams<AbiEvent<T>> {
    return this.#params
  }

  factoryEvent(): AbiEvent<T> {
    return this.#event
  }

  buildFactoryEventRequest(): LogRequest {
    const params = this.factoryEventParams()
    const hasParams = Object.keys(params).length > 0

    if (!hasParams) {
      return {
        address: this.factoryAddress(),
        topic0: [this.factoryTopic()],
      }
    }

    const topics = buildEventTopics(this.#event, params)
    return {
      address: this.factoryAddress(),
      ...topics,
    }
  }

  isFactoryEvent(log: any) {
    return this.#event.is(log)
  }

  private assertDb() {
    if (!this.#db) throw new Error('Database not initialized. Call migrate() first.')

    return this.#db
  }

  async migrate() {
    this.#db = this.options.database instanceof Promise ? await this.options.database : this.options.database

    return this.assertDb().migrate()
  }

  /** @internal */
  lookaheadOptions(): ResolvedFactoryLookaheadOptions | null {
    const lookahead = this.options.lookahead ?? false
    if (lookahead === false) return null

    const options = lookahead === true ? {} : lookahead
    const filter = options.filter ?? 'list'
    if (filter !== 'list' && filter !== 'set') {
      throw new Error(`lookahead.filter must be 'list' or 'set', got ${String(filter)}`)
    }

    const limits = {
      'list.maxAddresses': options.list?.maxAddresses ?? DEFAULT_LOOKAHEAD_MAX_LIST_ADDRESSES,
      'set.maxAddresses': options.set?.maxAddresses ?? DEFAULT_LOOKAHEAD_MAX_SET_ADDRESSES,
      minBlocksPerFilter: options.minBlocksPerFilter ?? DEFAULT_LOOKAHEAD_MIN_BLOCKS_PER_FILTER,
    }
    // The unused limit too: a bad value should fail now, not when someone later changes `filter`
    for (const [name, value] of Object.entries(limits)) {
      if (!Number.isInteger(value) || value < 1) {
        throw new Error(`lookahead.${name} must be a positive integer, got ${value}`)
      }
    }

    const maxAddresses = filter === 'set' ? limits['set.maxAddresses'] : limits['list.maxAddresses']

    return { filter, maxAddresses, minBlocksPerFilter: limits.minBlocksPerFilter }
  }

  /**
   * The child a factory-creation log announces, or `null` when it names none. Inline decoding and
   * the lookahead scan both read children through here, so they never disagree on one.
   *
   * @internal
   */
  childFromLog(log: Log, blockNumber: number): InternalFactoryEvent<T> | null {
    const decoded = this.#event.decode(log)
    const contract =
      typeof this.options.childAddressField === 'function'
        ? this.options.childAddressField(decoded)
        : String(decoded[this.options.childAddressField])

    if (!contract) return null

    return {
      childAddress: contract,
      factoryAddress: log.address,
      blockNumber,
      transactionIndex: log.transactionIndex,
      logIndex: log.logIndex,
      event: decoded,
    }
  }

  /**
   * Whether {@link getContract} accepts the child of this creation event: a stored creation event may
   * come from another factory or from a run with other params.
   *
   * @internal
   */
  ownsChild(child: InternalFactoryEvent<T>): boolean {
    return this.#addresses.has(child.factoryAddress) && this.matchesParams(child.event)
  }

  async decode(log: Log, blockNumber: number) {
    const child = this.childFromLog(log, blockNumber)
    if (!child) return

    this.#batch.push(child)
  }

  async getContract(address: string): Promise<FactoryEvent<DecodedAbiEvent<T>> | null> {
    const memory = this.#batch.find((b) => b.childAddress === address)
    if (memory) {
      if (!this.ownsChild(memory)) return null

      return this.transform(memory)
    }

    const fromDb = await this.assertDb().lookup(address)
    if (!fromDb) return null
    else if (!this.ownsChild(fromDb)) return null

    return this.transform(fromDb)
  }

  /**
   * Lowercased addresses of every stored child {@link getContract} accepts.
   *
   * Reads every row and filters it here: an adapter filtering by params on its own may drop a child
   * that {@link getContract} accepts.
   *
   * @internal
   */
  async storedChildAddresses(): Promise<string[]> {
    const addresses = new Set<string>()

    for (const child of await this.assertDb().all()) {
      if (!this.ownsChild(child)) continue

      addresses.add(child.childAddress.toLowerCase())
    }

    return [...addresses]
  }

  /**
   * The last block up to which the store holds every child created from block `from` on, and a fork cannot
   * change them. It is `from - 1` when the store does not record final progress, when its blocks do not
   * reach `from`, or when a function extracts the child address.
   *
   * @internal
   */
  async storedTo(from: number): Promise<number> {
    // The factory key cannot tell two extractor functions apart, so the progress can belong to another one
    if (typeof this.options.childAddressField === 'function') {
      return from - 1
    }

    const progress = await this.assertDb().progress?.(this.#key)
    if (!progress || progress.finalizedTo === undefined || progress.from > from) {
      return from - 1
    }

    return Math.max(Math.min(progress.to, progress.finalizedTo), from - 1)
  }

  private transform(event: InternalFactoryEvent<T>): FactoryEvent<DecodedAbiEvent<T>> {
    return {
      contract: event.factoryAddress,
      blockNumber: event.blockNumber,
      event: event.event,
    }
  }

  private matchesParams(event: DecodedAbiEvent<T>): boolean {
    if (Object.keys(this.#params).length === 0) {
      return true
    }

    for (const [key, values] of Object.entries(this.#params)) {
      // This value is being casted because TS isn't being able to infer the value of expectedValues out of `this.#params`.
      const expectedValues = values as unknown[]
      const eventValue = event[key as keyof T]
      if (!expectedValues.some((ev) => String(ev).toLowerCase() === String(eventValue).toLowerCase())) {
        return false
      }
    }

    return true
  }

  /** @internal */
  async runPreindex({ portal, range, logger }: { portal: BlockStreamClient; range: PortalRange; logger: Logger }) {
    const name = `factory preindexing ${this.factoryAddress().join(', ')}`

    logger.info(`Starting ${name}`)

    await evmPortalStream({
      id: name,
      portal,
      logger,
      outputs: evmEventDecoder({
        profiler: { name },
        contracts: this.factoryAddress(),
        range,
        events: {
          factory: Object.keys(this.#params).length > 0 ? { event: this.#event, params: this.#params } : this.#event,
        },
      }),
    }).pipeTo(
      createTarget({
        write: async ({ read }) => {
          for await (const { data } of read()) {
            const res: InternalFactoryEvent<T>[] = []

            for (const event of data.factory) {
              const contract =
                typeof this.options.childAddressField === 'function'
                  ? this.options.childAddressField(event.event)
                  : String(event.event[this.options.childAddressField])

              if (!contract) continue

              res.push({
                childAddress: contract,
                factoryAddress: event.contract,
                blockNumber: event.block.number,
                transactionIndex: event.rawEvent.transactionIndex,
                logIndex: event.rawEvent.logIndex,
                event: event.event,
              })
            }

            await this.assertDb().save(res)
          }
        },
      }),
    )

    logger.info(`Finished ${name}`)
  }

  /**
   * Throws when the store does not hold the factory events that the pipe needs to resume: from the start of
   * the decoder range to the cursor, or to the end of the range. Then the store was lost or replaced while
   * the target kept its cursor, and the pipe would drop the events of the children created in the missing
   * blocks. `range.from` is `undefined` when the pipe cannot resolve the first block of the range again.
   *
   * @internal
   */
  async resume(cursor: BlockCursor | undefined, range: { from?: number; to?: number }, pipeId: string) {
    this.#from = range.from
    this.#to = range.to

    const db = this.assertDb()
    const start = range.from

    if (!cursor) {
      // Records the start before the first batch, with no blocks yet: a resumed run cannot resolve a start
      // from `latest` again, and the blocks below the start are not needed.
      if (start !== undefined) {
        await db.save([], { factory: this.#key, from: start, to: start - 1 })
      }

      return
    }

    if ((start !== undefined && cursor.number < start) || !db.progress) {
      return
    }

    const progress = await db.progress(this.#key)
    if (progress === undefined) {
      // A store of an earlier version. With no known start, record from the first block that this run reads.
      this.#from ??= cursor.number + 1

      return
    }

    const end = range.to === undefined ? cursor.number : Math.min(cursor.number, range.to)
    const holdsStart = start === undefined || (progress !== null && progress.from <= start)
    const holdsNeededBlocks = progress !== null && holdsStart && progress.to >= end
    if (holdsNeededBlocks) {
      this.#from = progress.from

      return
    }

    const holdsNoBlocks = progress === null || progress.to < progress.from
    const storeState = holdsNoBlocks
      ? 'holds no events of this factory'
      : `holds the events of this factory for blocks ${progress.from}-${progress.to}`
    const neededBlocks = start === undefined ? `the blocks up to block ${end}` : `blocks ${start}-${end}`

    throw new FactoryStoreBehindError({ storeState, neededBlocks, pipeId, location: db.location })
  }

  async getAllContracts() {
    return this.assertDb().all(this.#params)
  }

  /**
   * Stores the queued factory events. `processedTo` is the last block of the batch that the decoder processed,
   * and `finalizedHead` the finalized head of that batch.
   */
  async persist(processedTo?: number, finalizedHead?: number) {
    await this.assertDb().save(this.#batch, this.progressTo(processedTo, finalizedHead))
    this.#batch = []
  }

  private progressTo(processedTo: number | undefined, finalizedHead: number | undefined): FactoryProgress | undefined {
    if (processedTo === undefined || this.#from === undefined) {
      return undefined
    }

    // Other outputs move the stream also below and above the decoder range.
    const to = this.#to === undefined ? processedTo : Math.min(processedTo, this.#to)
    if (to < this.#from) {
      return undefined
    }

    // The stream reads one chain from its start, so every block up to the finalized head is final
    const finalizedTo = finalizedHead === undefined ? undefined : Math.min(to, finalizedHead)

    return { factory: this.#key, from: this.#from, to, finalizedTo }
  }

  async rollback(cursor: BlockCursor) {
    await this.assertDb().remove(cursor.number)
  }

  static isFactory(address: any) {
    return address instanceof Factory
  }
}

type FactoryKeyParts = {
  addresses: string[]
  topic: string
  params: IndexedParams<AbiEvent<any>>
  childField: string | undefined
}

/** Equal for two factories with the same addresses, event, indexed parameters and child address field. */
function factoryKey({ addresses, topic, params, childField }: FactoryKeyParts): string {
  const sortedParams = Object.keys(params)
    .sort()
    .map((name) => [name, (params[name] as unknown[]).map(String).sort()])

  return JSON.stringify({ addresses: [...addresses].sort(), topic, params: sortedParams, childField })
}

/**
 * Creates a Factory instance to track contract creation events and enable decoding events from dynamically created contracts.
 *
 * A Factory pattern is useful when you need to decode events from contracts that are created dynamically
 * by factory contracts (e.g., Uniswap pools created by a factory). The factory tracks creation events,
 * extracts child contract addresses, and stores them in a database for efficient lookup during event decoding.
 *
 * @param options - Configuration object for the factory
 * @param options.address - Factory contract address(es) to monitor for creation events. Can be a single address or an array of addresses
 * @param options.event - The factory event that signals contract creation. Can be:
 *   - An {@link AbiEvent} instance to capture all creation events
 *   - An {@link EventWithArgs} object with `event` and `params` to filter by indexed parameters
 * @param options.childAddressField - Field name or function to extract the child contract address from the decoded factory event.
 *   - If a string, it should be a key from the event's decoded data
 *   - If a function, it receives the decoded event data and should return the contract address or null
 * @param options.database - Database adapter for storing and querying factory events. Can be a {@link FactoryPersistentAdapter} instance or a Promise that resolves to one
 * @returns A {@link Factory} instance that can be used as the `contracts` parameter in {@link evmEventDecoder}
 *
 * @example
 * ```ts
 * contractFactory({
 *   address: '0x1f98431c8ad98523631ae4a59f267346ea31f984',
 *   event: factoryAbi.PoolCreated,
 *   childAddressField: 'pool',
 *   database: contractFactorySqliteStore({
 *     path: './uniswap3-eth-pools.sqlite',
 *   }),
 * })
 * ```
 *
 */
export function contractFactory<T extends EventArgs>(options: ContractFactoryOptions<T>) {
  return new Factory(options)
}
