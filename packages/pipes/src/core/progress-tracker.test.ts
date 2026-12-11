import { pino } from 'pino'
import { test as base, describe, expect, it, vi } from 'vitest'

import { evmQuery } from '~/evm/evm-query-builder.js'
import { evmPortalStream } from '~/evm/index.js'
import { mockBlock } from '~/testing/evm/index.js'
import { mockMetricsServer, readAll } from '~/testing/index.js'
import { withPortal } from '~/testing/portal-fixture.js'
import { StubPortalClient, stubBatch } from '~/testing/stub-portal.js'

import { PipelineStoppedError } from './errors.js'
import type { Logger } from './logger.js'
import {
  type CompleteEvent,
  type ProgressEvent,
  blockUnitOf,
  defaultOnComplete,
  defaultOnStart,
  defaultProgressLog,
} from './progress-tracker.js'
import { createTarget } from './target.js'

function blockOutputs(range: { from: number; to?: number }) {
  return evmQuery()
    .addFields({ block: { number: true, hash: true, timestamp: true } })
    .addRange(range)
}

describe('Pipeline metrics', () => {
  withPortal('should register all expected progress-tracker metrics', async ({ portal: serve }) => {
    const portal = await serve([
      {
        statusCode: 200,
        data: [
          { header: { number: 1, hash: '0x1', timestamp: 1000 } },
          { header: { number: 2, hash: '0x2', timestamp: 2000 } },
          { header: { number: 3, hash: '0x3', timestamp: 3000 } },
        ],
      },
    ])

    const metrics = mockMetricsServer()

    const stream = evmPortalStream({
      id: 'test',
      portal: portal.url,
      outputs: blockOutputs({ from: 0, to: 3 }),
      metrics: metrics.server,
    })

    for await (const _batch of stream) {
      // consume
    }

    expect(metrics.gauge('sqd_processed_block')).toBeDefined()
    expect(metrics.gauge('sqd_end_block')).toBeDefined()
    expect(metrics.gauge('sqd_progress_ratio')).toBeDefined()
    expect(metrics.gauge('sqd_eta_seconds')).toBeDefined()
    expect(metrics.counter('sqd_blocks_processed_total')).toBeDefined()
    expect(metrics.counter('sqd_bytes_downloaded_total')).toBeDefined()
  })

  withPortal('should register all expected portal-source metrics', async ({ portal: serve }) => {
    const portal = await serve([
      {
        statusCode: 200,
        data: [{ header: { number: 1, hash: '0x1', timestamp: 1000 } }],
      },
    ])

    const metrics = mockMetricsServer()

    const stream = evmPortalStream({
      id: 'test',
      portal: portal.url,
      outputs: blockOutputs({ from: 0, to: 1 }),
      metrics: metrics.server,
    })

    for await (const _batch of stream) {
      // consume
    }

    expect(metrics.counter('sqd_forks_total')).toBeDefined()
    expect(metrics.counter('sqd_portal_requests_total')).toBeDefined()
    expect(metrics.histogram('sqd_batch_size_blocks')).toBeDefined()
    expect(metrics.histogram('sqd_batch_size_bytes')).toBeDefined()
  })

  withPortal('should track portal request counts with classification and status labels', async ({ portal: serve }) => {
    const portal = await serve([
      {
        statusCode: 200,
        data: [
          { header: { number: 1, hash: '0x1', timestamp: 1000 } },
          { header: { number: 2, hash: '0x2', timestamp: 2000 } },
        ],
      },
    ])

    const metrics = mockMetricsServer()

    const stream = evmPortalStream({
      id: 'test',
      portal: portal.url,
      outputs: blockOutputs({ from: 0, to: 2 }),
      metrics: metrics.server,
    })

    for await (const _batch of stream) {
      // consume
    }

    const requests = metrics.counter('sqd_portal_requests_total')
    expect(requests).toBeDefined()
    expect(requests.total).toBeGreaterThan(0)

    // All requests should have classification=success and status=200
    for (const call of requests.calls) {
      expect(call.labels?.['classification']).toBe('success')
      expect(call.labels?.['status']).toBe('200')
    }
  })

  withPortal('should update progress-tracker metrics on batch processing', async ({ portal: serve }) => {
    const portal = await serve([
      {
        statusCode: 200,
        data: [
          { header: { number: 1, hash: '0x1', timestamp: 1000 } },
          { header: { number: 2, hash: '0x2', timestamp: 2000 } },
          { header: { number: 3, hash: '0x3', timestamp: 3000 } },
        ],
      },
    ])

    const metrics = mockMetricsServer()

    const stream = evmPortalStream({
      id: 'test',
      portal: portal.url,
      outputs: blockOutputs({ from: 0, to: 3 }),
      metrics: metrics.server,
    })

    for await (const _batch of stream) {
      // consume
    }

    expect(metrics.gauge('sqd_processed_block').lastValue).toBe(3)
    expect(metrics.gauge('sqd_end_block').lastValue).toBe(3)
    expect(metrics.gauge('sqd_progress_ratio').lastValue).toBe(1)
    expect(metrics.gauge('sqd_eta_seconds').lastValue).toBe(0)
    expect(metrics.counter('sqd_blocks_processed_total').total).toBeGreaterThanOrEqual(0)
    expect(metrics.counter('sqd_bytes_downloaded_total').total).toBeGreaterThan(0)
  })

  withPortal('should observe batch size metrics', async ({ portal: serve }) => {
    const portal = await serve([
      {
        statusCode: 200,
        data: [
          { header: { number: 1, hash: '0x1', timestamp: 1000 } },
          { header: { number: 2, hash: '0x2', timestamp: 2000 } },
          { header: { number: 3, hash: '0x3', timestamp: 3000 } },
        ],
      },
    ])

    const metrics = mockMetricsServer()

    const stream = evmPortalStream({
      id: 'test',
      portal: portal.url,
      outputs: blockOutputs({ from: 0, to: 3 }),
      metrics: metrics.server,
    })

    for await (const _batch of stream) {
      // consume
    }

    const batchBlocks = metrics.histogram('sqd_batch_size_blocks')
    expect(batchBlocks.observations.length).toBeGreaterThanOrEqual(1)
    const totalBlocks = batchBlocks.observations.reduce((sum, n) => sum + n, 0)
    expect(totalBlocks).toBe(3)

    const batchBytes = metrics.histogram('sqd_batch_size_bytes')
    expect(batchBytes.observations.length).toBe(batchBlocks.observations.length)
    for (const obs of batchBytes.observations) {
      expect(obs).toBeGreaterThan(0)
    }
  })

  // A 204 carries no head headers, and with no finality and no range end nothing else bounds the run.
  it('counts a head-only batch as a request, and keeps the run end at the cursor (WP-13)', async () => {
    const portal = new StubPortalClient(async function* () {
      yield stubBatch([1], { latest: { number: 1 } }, { 200: 1 })
      yield stubBatch([], {}, { 204: 1 })
    })
    const metrics = mockMetricsServer()

    await readAll(evmPortalStream({ id: 'test', portal, outputs: blockOutputs({ from: 1 }), metrics: metrics.server }))

    const statuses = metrics.counter('sqd_portal_requests_total').calls.map((call) => call.labels?.['status'])
    expect(statuses).toEqual(['200', '204'])
    expect(metrics.histogram('sqd_batch_size_blocks').observations).toEqual([1])
    expect(metrics.gauge('sqd_end_block').lastValue).toBe(1)
  })

  it('counts a head-only batch that arrives before the first block (WP-13)', async () => {
    const portal = new StubPortalClient(async function* () {
      yield stubBatch([], {}, { 204: 1 })
      yield stubBatch([1], { latest: { number: 1 } }, { 200: 1 })
      yield stubBatch([], {}, { 204: 1 })
    })
    const metrics = mockMetricsServer()

    await readAll(evmPortalStream({ id: 'test', portal, outputs: blockOutputs({ from: 1 }), metrics: metrics.server }))

    const statuses = metrics.counter('sqd_portal_requests_total').calls.map((call) => call.labels?.['status'])
    expect(statuses).toEqual(['204', '200', '204'])
    expect(metrics.gauge('sqd_processed_block').lastValue).toBe(1)
  })
})

/** A silent pino logger that records the `info` calls, so a whole stream can use it. */
function spyLogger() {
  const info = vi.fn()
  const logger: Logger = Object.assign(pino({ level: 'silent' }), { info })

  return { logger, info }
}

function progressAt({
  current,
  to,
  perSecond,
  head,
}: {
  current: number
  to: number
  perSecond: number
  head?: number
}) {
  const remaining = to - current
  const requests = { count: 0, percent: 0 }

  return {
    state: {
      from: 0,
      to,
      current,
      percent: (current / to) * 100,
      etaSeconds: perSecond > 0 ? remaining / perSecond : 0,
      head,
    },
    intervalStats: {
      requests: { total: { count: 0 }, successful: requests, rateLimited: requests, failed: requests },
      processedBlocks: { count: 0, perSecond },
      bytesDownloaded: { count: 0, perSecond: 0 },
    },
  } satisfies ProgressEvent['progress']
}

function messagesOf(info: ReturnType<typeof vi.fn>): string[] {
  return info.mock.calls.map(([entry]) => (typeof entry === 'string' ? entry : entry.message))
}

describe('default progress log', () => {
  it('names the next block on a resume', () => {
    const { logger, info } = spyLogger()

    defaultOnStart({ state: { initial: 0, current: { number: 12_394_835, hash: '0x1' } }, logger })

    expect(messagesOf(info)).toEqual(['Resuming indexing from block 12,394,836'])
  })

  it('names the first block on a fresh start', () => {
    const { logger, info } = spyLogger()

    defaultOnStart({ state: { initial: 12_369_621 }, logger })

    expect(messagesOf(info)).toEqual(['Start indexing from block 12,369,621'])
  })

  it('says that there is nothing to index on a resume past the end of the range', () => {
    const { logger, info } = spyLogger()

    defaultOnStart({ state: { initial: 1, current: { number: 3, hash: '0x3' }, rangeComplete: true }, logger })

    expect(messagesOf(info)).toEqual(['Nothing to index: an earlier run indexed the range to block 3'])
  })

  it('names slots for Solana', () => {
    const { logger, info } = spyLogger()
    const unit = blockUnitOf('solana')

    defaultOnStart({ state: { initial: 400_000_000 }, logger }, unit)
    defaultOnComplete({ state: { current: 400_060_000, elapsedMs: 0 }, logger }, unit)
    defaultProgressLog(undefined, unit)({ progress: progressAt({ current: 1, to: 2, perSecond: 0 }), logger })

    expect(messagesOf(info)).toEqual([
      'Start indexing from slot 400,000,000',
      'Indexing complete at slot 400,060,000, the end of the range. This run took 0s',
      '1 / 2 (50%), ETA: unknown',
    ])
    expect(info.mock.calls[2][0].blocks).toBe('0.00 slots/second')
  })

  it('does not call the end of a range below the head "in sync"', () => {
    const { logger, info } = spyLogger()
    const log = defaultProgressLog(() => 0)

    log({ progress: progressAt({ current: 29_990, to: 30_000, perSecond: 100_000, head: 21_500_000 }), logger })
    log({ progress: progressAt({ current: 30_000, to: 30_000, perSecond: 100_000, head: 21_500_000 }), logger })

    expect(messagesOf(info)).toEqual(['29,990 / 30,000 (99.97%), ETA: <1s', '30,000 / 30,000 (100%)'])
  })

  it('does not call the pipe "in sync" when the portal reported no head', () => {
    const { logger, info } = spyLogger()

    defaultProgressLog(() => 0)({ progress: progressAt({ current: 10_000, to: 10_000, perSecond: 0 }), logger })

    expect(messagesOf(info)).toEqual(['10,000 / 10,000 (100%)'])
  })

  it('gives no ETA, not "in sync", when no batch arrived during a backfill', () => {
    const { logger, info } = spyLogger()
    const log = defaultProgressLog()

    log({ progress: progressAt({ current: 2_163, to: 10_000, perSecond: 0 }), logger })

    expect(messagesOf(info)).toEqual(['2,163 / 10,000 (21.63%), ETA: unknown'])
  })

  it('logs the head once a minute, not on each interval', () => {
    const { logger, info } = spyLogger()
    let now = 0
    const log = defaultProgressLog(() => now)
    const head = progressAt({ current: 10_000, to: 10_000, perSecond: 0, head: 10_000 })

    for (const at of [0, 5_000, 55_000, 60_000, 65_000]) {
      now = at
      log({ progress: head, logger })
    }

    expect(messagesOf(info)).toEqual(['10,000 / 10,000 (100%), IN SYNC', '10,000 / 10,000 (100%), IN SYNC'])
  })

  it('logs the head again at once after the pipe falls behind', () => {
    const { logger, info } = spyLogger()
    const log = defaultProgressLog(() => 0)

    log({ progress: progressAt({ current: 10_000, to: 10_000, perSecond: 0, head: 10_000 }), logger })
    log({ progress: progressAt({ current: 10_000, to: 20_000, perSecond: 100, head: 20_000 }), logger })
    log({ progress: progressAt({ current: 20_000, to: 20_000, perSecond: 0, head: 20_000 }), logger })

    expect(messagesOf(info)).toEqual([
      '10,000 / 10,000 (100%), IN SYNC',
      '10,000 / 20,000 (50%), ETA: 1m 40s',
      '20,000 / 20,000 (100%), IN SYNC',
    ])
  })
})

describe('default end log', () => {
  it('names the last block and the time of the run', () => {
    const { logger, info } = spyLogger()

    defaultOnComplete({ state: { current: 22_000_000, elapsedMs: 192_000 }, logger })

    expect(messagesOf(info)).toEqual([
      'Indexing complete at block 22,000,000, the end of the range. This run took 3m 12s',
    ])
  })

  it('names no block when the pipe processed none', () => {
    const { logger, info } = spyLogger()

    defaultOnComplete({ state: { elapsedMs: 0 }, logger })

    expect(messagesOf(info)).toEqual(['Indexing complete, the end of the range. This run took 0s'])
  })
})

describe('end of the range', () => {
  const chainOf = (count: number) => Array.from({ length: count }, (_, i) => mockBlock({ number: i + 1 }))

  /** `maxBytes: 1` hands each response over as its own batch. */
  function streamTo(url: string, to: number, onComplete: (event: CompleteEvent) => void) {
    return evmPortalStream({
      id: 'complete',
      portal: { url, maxBytes: 1 },
      logger: 'silent',
      outputs: blockOutputs({ from: 1, to }),
      progress: { onComplete },
    })
  }

  function targetOf(onBatch: (block: number) => unknown) {
    return createTarget<any>({
      write: async ({ read }) => {
        for await (const { ctx } of read()) {
          await onBatch(ctx.stream.state.current.number)
        }
      },
    })
  }

  withPortal('reports the last block once, when pipeTo reads the whole range', async ({ portal }) => {
    const chain = await portal({ blocks: chainOf(3), blocksPerResponse: 1 })
    const onComplete = vi.fn()

    await streamTo(chain.url, 3, onComplete).pipeTo(targetOf(() => {}))

    expect(onComplete).toHaveBeenCalledOnce()
    expect(onComplete.mock.calls[0][0].state.current).toBe(3)
  })

  withPortal('does not report it after a stop on a signal', async ({ portal }) => {
    const chain = await portal({ blocks: chainOf(3), blocksPerResponse: 1 })
    const onComplete = vi.fn()

    const target = targetOf((block) => {
      if (block === 1) {
        process.emit('SIGTERM', 'SIGTERM')
      }
    })
    const run = streamTo(chain.url, 3, onComplete).pipeTo(target, { shutdown: { timeout: '1s' } })

    await expect(run).rejects.toBeInstanceOf(PipelineStoppedError)
    expect(onComplete).not.toHaveBeenCalled()
  })

  withPortal('does not report it when the target fails on the last block', async ({ portal }) => {
    const chain = await portal({ blocks: chainOf(3), blocksPerResponse: 1 })
    const onComplete = vi.fn()

    const target = targetOf((block) => {
      if (block === 3) {
        throw new Error('insert failed')
      }
    })

    await expect(streamTo(chain.url, 3, onComplete).pipeTo(target)).rejects.toThrow('insert failed')
    expect(onComplete).not.toHaveBeenCalled()
  })

  withPortal('does not report it when the target fails after its read loop', async ({ portal }) => {
    const chain = await portal({ blocks: chainOf(3), blocksPerResponse: 1 })
    const onComplete = vi.fn()

    // A target such as Parquet saves its last output after the read loop ends.
    const target = createTarget<any>({
      write: async ({ read }) => {
        for await (const _batch of read()) {
          // consume
        }

        throw new Error('final checkpoint failed')
      },
    })

    await expect(streamTo(chain.url, 3, onComplete).pipeTo(target)).rejects.toThrow('final checkpoint failed')
    expect(onComplete).not.toHaveBeenCalled()
  })

  withPortal('reports the cursor of the start when a second run has no block to read', async ({ portal }) => {
    const blocks = chainOf(3)
    const chain = await portal({ blocks, blocksPerResponse: 1 })
    const onComplete = vi.fn()
    const stream = streamTo(chain.url, 3, onComplete)

    const stopAtFirst = targetOf((block) => {
      if (block === 1) {
        process.emit('SIGTERM', 'SIGTERM')
      }
    })
    await expect(stream.pipeTo(stopAtFirst, { shutdown: { timeout: '1s' } })).rejects.toBeInstanceOf(
      PipelineStoppedError,
    )

    const resumeAtEnd = createTarget<any>({
      write: async ({ read }) => {
        for await (const _batch of read({ latest: { number: 3, hash: blocks[2].header.hash }, finalized: null })) {
          // consume
        }
      },
    })
    await stream.pipeTo(resumeAtEnd)

    expect(onComplete).toHaveBeenCalledOnce()
    expect(onComplete.mock.calls[0][0].state.current).toBe(3)
  })

  withPortal('reports it for a loop that reads the whole range, not for a loop that breaks', async ({ portal }) => {
    const chain = await portal({ blocks: chainOf(3), blocksPerResponse: 1 })
    const whole = vi.fn()
    const broken = vi.fn()

    await readAll(streamTo(chain.url, 3, whole))
    for await (const _batch of streamTo(chain.url, 3, broken)) {
      break
    }

    expect(whole).toHaveBeenCalledOnce()
    expect(broken).not.toHaveBeenCalled()
  })

  it('does not call the portal on a resume past the end of a range with block number bounds', async () => {
    const portal = new StubPortalClient(async function* () {})
    const getMetadata = vi.spyOn(portal, 'getMetadata')
    const { logger, info } = spyLogger()

    const stream = evmPortalStream({ id: 'done', portal, logger, outputs: blockOutputs({ from: 1, to: 3 }) })
    const resumeAtEnd = createTarget<any>({
      write: async ({ read }) => {
        for await (const _batch of read({ latest: { number: 3, hash: '0x3' }, finalized: null })) {
          // consume
        }
      },
    })
    await stream.pipeTo(resumeAtEnd)

    expect(portal.reads).toEqual([])
    expect(getMetadata).not.toHaveBeenCalled()
    expect(messagesOf(info)[0]).toBe('Nothing to index: an earlier run indexed the range to block 3')
  })
})

describe('stop on a signal', () => {
  withPortal('logs the last block that the target took', async ({ portal }) => {
    const chain = await portal({ blocks: [1, 2, 3].map((number) => mockBlock({ number })), blocksPerResponse: 1 })
    const { logger, info } = spyLogger()

    const stream = evmPortalStream({
      id: 'stop',
      portal: { url: chain.url, maxBytes: 1 },
      logger,
      outputs: blockOutputs({ from: 1, to: 3 }),
    })
    const stopAtFirst = createTarget<any>({
      write: async ({ read }) => {
        for await (const { ctx } of read()) {
          if (ctx.stream.state.current.number === 1) {
            process.emit('SIGTERM', 'SIGTERM')
          }
        }
      },
    })
    const run = stream.pipeTo(stopAtFirst, { shutdown: { timeout: '1s' } })

    await expect(run).rejects.toBeInstanceOf(PipelineStoppedError)
    expect(messagesOf(info).at(-1)).toBe('Stopped at block 1')
  })

  withPortal('logs no progress while the pipe drains', async ({ portal }) => {
    const chain = await portal({ blocks: [1, 2, 3].map((number) => mockBlock({ number })), blocksPerResponse: 1 })
    const onProgress = vi.fn()
    let callsAtStop = 0

    const stream = evmPortalStream({
      id: 'drain',
      portal: { url: chain.url, maxBytes: 1 },
      logger: 'silent',
      outputs: blockOutputs({ from: 1, to: 3 }),
      progress: { interval: 5, onProgress },
    })
    const slowStop = createTarget<any>({
      write: async ({ read }) => {
        for await (const { ctx } of read()) {
          if (ctx.stream.state.current.number === 1) {
            process.emit('SIGTERM', 'SIGTERM')
            callsAtStop = onProgress.mock.calls.length
            // A slow write after the stop request, as a commit at the head can be.
            await new Promise((resolve) => setTimeout(resolve, 50))
          }
        }
      },
    })
    const run = stream.pipeTo(slowStop, { shutdown: { timeout: '1s' } })

    await expect(run).rejects.toBeInstanceOf(PipelineStoppedError)
    expect(onProgress).toHaveBeenCalledTimes(callsAtStop)
  })
})

describe('interval log', () => {
  /** A fake `Date` only: the interval timer stays real, so the log runs while the test waits. */
  const withFakeDate = base.extend<{ clock: void }>({
    clock: [
      async ({}, use) => {
        vi.useFakeTimers({ toFake: ['Date'] })
        await use()
        vi.useRealTimers()
      },
      { auto: true },
    ],
  })

  withFakeDate('gives a rate on the first interval', async () => {
    const portal = new StubPortalClient(async function* () {
      vi.setSystemTime(Date.now() + 1_000)
      yield stubBatch([1, 2, 3, 4, 5], { latest: { number: 1_000 } })
    })
    const onProgress = vi.fn()

    const stream = evmPortalStream({
      id: 'first',
      portal,
      logger: 'silent',
      outputs: blockOutputs({ from: 1, to: 1_000 }),
      progress: { interval: 5, onProgress },
    })
    const batches = stream[Symbol.asyncIterator]()
    await batches.next()

    await vi.waitFor(() => expect(onProgress).toHaveBeenCalled())
    await batches.return?.()

    const [{ progress }] = onProgress.mock.calls[0] as [ProgressEvent]
    // The rate counts from the start of the run, so one batch is enough for it.
    expect(progress.intervalStats.processedBlocks.perSecond).toBeGreaterThan(0)
    expect(progress.state.percent).toBe(0.5)
  })

  withFakeDate('drops the old rate when no batch arrives for longer than 10 seconds', async () => {
    const head = { latest: { number: 1_000, hash: '0x1000' } }
    const portal = new StubPortalClient(async function* () {
      yield stubBatch([1, 2, 3, 4, 5], head)
      vi.setSystemTime(Date.now() + 1_000)
      yield stubBatch([6, 7, 8, 9, 10], head)
    })
    const onProgress = vi.fn()

    const stream = evmPortalStream({
      id: 'stall',
      portal,
      logger: 'silent',
      outputs: blockOutputs({ from: 1, to: 1_000 }),
      progress: { interval: 5, onProgress },
    })
    const batches = stream[Symbol.asyncIterator]()
    await batches.next()
    await batches.next()

    vi.setSystemTime(Date.now() + 11_000)
    onProgress.mockClear()
    await vi.waitFor(() => expect(onProgress).toHaveBeenCalled())
    await batches.return?.()

    const [{ progress }] = onProgress.mock.calls[0] as [ProgressEvent]
    expect(progress.intervalStats.processedBlocks.perSecond).toBe(0)
  })
})
