/**
 * Indexes the V3 swaps of one factory in one of three modes and prints the time and a digest of
 * every decoded event, so that runs in different modes can be compared for speed and for results.
 *
 *   SCENARIO=eth-uni-v3 MODE=topic|list|sets FROM=12369621 TO=13369621 \
 *     npx tsx scripts/bench-factory-lookahead.ts
 *
 * topic: child events by topic alone, as without lookahead
 * list:  lookahead with an address list
 * sets:  lookahead with a fuse8 set (needs workers and a portal that serve `sets`)
 * prefill: stores every pool created before FROM, so that the other modes can start at FROM with
 *          the children an earlier run would have stored
 * scan:  the factory events of FROM…TO alone, the query the lookahead scan sends
 * fixed-set: one stream filtered by a fuse8 set of every child created up to TO, with no factory
 *          scan. The children come from SEED_DB, which must hold all of them.
 *
 * SEED=<block> starts from the database a `prefill` run with FROM=<block> made, whatever FROM is.
 * With SEED above TO, a run from the factory start knows every child in advance: the second pass
 * of a two-pass indexer.
 *
 * SEED_DB=<path> starts from a copy of that database without the children created at FROM or later:
 * the database a `prefill` run with FROM would make, from the database of any longer run.
 *
 * Every result line has the SDK profiler spans of the run, summed over all batches, in milliseconds,
 * and the time of the loop that consumes the events.
 *
 * TIMELINE=<path> writes one JSON line per batch: the time since the start, the last block and the
 * bytes.
 *
 * The portal is PORTAL_URL (default: the internal portal for the scenario's dataset). The API key is
 * PORTAL_TOKEN, or else the content of ~/.portal-token.
 */
import { createHash } from 'node:crypto'
import { appendFileSync, copyFileSync, existsSync, readFileSync, rmSync } from 'node:fs'
import { homedir } from 'node:os'
import { DatabaseSync } from 'node:sqlite'

import { event, indexed } from '@subsquid/evm-abi'
import * as p from '@subsquid/evm-codec'

import type { Profiler } from '~/core/profiling.js'
import { contractFactory, contractFactorySqliteStore, evmEventDecoder, evmPortalStream } from '~/evm/index.js'
import { buildFuse8Set } from '~/internal/fuse8/index.js'
import { PortalClient } from '~/portal-client/client.js'

/** Every factory here emits the Uniswap v3 PoolCreated, and its pools the Uniswap v3 Swap. */
const scenarios = {
  'eth-uni-v3': {
    dataset: 'ethereum-mainnet',
    factory: '0x1f98431c8ad98523631ae4a59f267346ea31f984',
    start: 12_369_621,
  },
  'eth-sushi-v3': {
    dataset: 'ethereum-mainnet',
    factory: '0xbaceb8ec6b9355dfc0269c18bac9d6e2bdc29c4f',
    start: 16_955_547,
  },
  'base-uni-v3': { dataset: 'base-mainnet', factory: '0x33128a8fc17869897dce68ed026d694621f6fdfd', start: 1_371_680 },
  'base-sushi-v3': { dataset: 'base-mainnet', factory: '0xc35dadb65012ec5796536bd9864ed8773abc74c4', start: 1_759_510 },
} as const

const scenarioName = (process.env['SCENARIO'] ?? 'eth-uni-v3') as keyof typeof scenarios
const scenario = scenarios[scenarioName]
if (!scenario) throw new Error(`unknown SCENARIO ${scenarioName}`)

const FACTORY = scenario.factory
const FACTORY_START = scenario.start

/** No log has this topic, so a prefill run fetches factory events only */
const Never = event(`0x${'0'.repeat(63)}1`, 'Never()', {})

const PoolCreated = event(
  '0x783cca1c0412dd0d695e784568c96da2e9c22ff989357a2e8b1d9b2b4e6b7118',
  'PoolCreated(address,address,uint24,int24,address)',
  {
    token0: indexed(p.address),
    token1: indexed(p.address),
    fee: indexed(p.uint24),
    tickSpacing: p.int24,
    pool: p.address,
  },
)

const Swap = event(
  '0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67',
  'Swap(address,address,int256,int256,uint160,uint128,int24)',
  {
    sender: indexed(p.address),
    recipient: indexed(p.address),
    amount0: p.int256,
    amount1: p.int256,
    sqrtPriceX96: p.uint160,
    liquidity: p.uint128,
    tick: p.int24,
  },
)

const mode = process.env['MODE'] ?? 'topic'
const from = Number(process.env['FROM'] ?? FACTORY_START)
const to = Number(process.env['TO'] ?? FACTORY_START + 1_000_000)
const url = process.env['PORTAL_URL'] ?? `https://internal.portal.sqd.dev/datasets/${scenario.dataset}`
const tokenFile = `${homedir()}/.portal-token`
const token =
  process.env['PORTAL_TOKEN'] ?? (existsSync(tokenFile) ? readFileSync(tokenFile, 'utf8').trim() : undefined)
const maxSet = process.env['MAX_SET'] ? Number(process.env['MAX_SET']) : undefined
const maxList = process.env['MAX_LIST'] ? Number(process.env['MAX_LIST']) : undefined

const timelinePath = process.env['TIMELINE']
if (timelinePath) rmSync(timelinePath, { force: true })

/** Reset right before the stream starts, so that set-up work is not timed */
let started = Date.now()

const spanMs = new Map<string, number>()
let consumerMs = 0

/** The batch span is still open when the batch arrives, but its children have ended. */
function addSpans(span: Profiler) {
  for (const child of span.children) {
    spanMs.set(child.name, (spanMs.get(child.name) ?? 0) + child.elapsed)
    addSpans(child)
  }
}

function track(block: number, bytes: number) {
  if (!timelinePath) return

  appendFileSync(timelinePath, `${JSON.stringify({ t: Date.now() - started, block, bytes })}\n`)
}

const lookahead =
  mode === 'topic' || mode === 'prefill' || mode === 'scan' || mode === 'fixed-set'
    ? false
    : mode === 'list'
      ? { filter: 'list' as const, list: maxList ? { maxAddresses: maxList } : undefined }
      : mode === 'sets'
        ? { filter: 'set' as const, set: maxSet ? { maxAddresses: maxSet } : undefined }
        : undefined
if (lookahead === undefined) throw new Error(`unknown MODE ${mode}`)

async function main() {
  if (mode === 'fixed-set') return fixedSet()

  const seed = Number(process.env['SEED'] ?? from)
  const seedPath = `/tmp/bench-${scenarioName}-seed-${mode === 'prefill' ? from : seed}.sqlite`
  const dbPath = mode === 'prefill' ? seedPath : `/tmp/bench-${scenarioName}-${mode}.sqlite`
  // A run that crashed leaves its WAL, and SQLite would apply it to the fresh copy.
  for (const suffix of ['', '-wal', '-shm']) {
    rmSync(`${dbPath}${suffix}`, { force: true })
  }

  const seedDb = process.env['SEED_DB']
  if (seedDb && mode !== 'prefill' && mode !== 'scan') {
    copyFileSync(seedDb, dbPath)

    const db = new DatabaseSync(dbPath)
    db.prepare('DELETE FROM factory WHERE block_number >= ?').run(from)
    db.close()
  } else if (mode !== 'prefill' && mode !== 'scan' && seed > FACTORY_START) {
    if (!existsSync(seedPath)) throw new Error(`run MODE=prefill FROM=${seed} first`)

    copyFileSync(seedPath, dbPath)
  }

  const range = mode === 'prefill' ? { from: FACTORY_START, to: from - 1 } : { from, to }

  const stream = evmPortalStream({
    id: `bench-${scenarioName}-${mode}`,
    portal: {
      url,
      http: token ? { headers: { 'x-api-key': token } } : undefined,
    },
    outputs: evmEventDecoder({
      range,
      contracts: contractFactory({
        address: FACTORY,
        event: PoolCreated,
        childAddressField: 'pool',
        database: contractFactorySqliteStore({ path: dbPath }),
        lookahead,
      }),
      events: { swaps: mode === 'prefill' || mode === 'scan' ? Never : Swap },
    }),
  })

  const digest = createHash('sha256')
  let swaps = 0
  let lastBlock = from
  started = Date.now()
  let lastReport = started

  for await (const { data, ctx } of stream) {
    const bodyStarted = performance.now()
    addSpans(ctx.profiler)
    track(ctx.stream.state.current.number, ctx.batch.bytesSize)

    for (const swap of data.swaps) {
      digest.update(`${swap.block.number}:${swap.rawEvent.logIndex}:${swap.contract}:${swap.rawEvent.data}\n`)
      lastBlock = swap.block.number
    }
    swaps += data.swaps.length

    if (Date.now() - lastReport > 10_000) {
      lastReport = Date.now()
      const seconds = (lastReport - started) / 1000
      console.error(`[${scenarioName} ${mode}] ${seconds.toFixed(0)}s block ${lastBlock} swaps ${swaps}`)
    }

    consumerMs += performance.now() - bodyStarted
  }

  report({ seed: seed > FACTORY_START ? seed : undefined, from: range.from, to: range.to, swaps, digest })
}

function report(result: {
  seed?: number
  from: number
  to: number
  swaps: number
  digest: ReturnType<typeof createHash>
}) {
  const seconds = (Date.now() - started) / 1000
  const usage = process.resourceUsage()
  console.log(
    JSON.stringify({
      scenario: scenarioName,
      mode,
      buffer: Number(new URL(url).searchParams.get('buffer_size')) || undefined,
      userCpu: usage.userCPUTime / 1e6,
      systemCpu: usage.systemCPUTime / 1e6,
      maxRssMb: Math.round(usage.maxRSS / 1024),
      seed: result.seed,
      from: result.from,
      to: result.to,
      seconds,
      swaps: result.swaps,
      swapsPerSecond: Math.round(result.swaps / seconds),
      digest: result.digest.digest('hex'),
      startedAt: started,
      spans: Object.fromEntries([...spanMs].map(([name, ms]) => [name, Math.round(ms)])),
      consumerMs: Math.round(consumerMs),
    }),
  )
}

/** The same child events as `sets`, through one portal stream that never waits for a scan. */
async function fixedSet() {
  const seedDb = process.env['SEED_DB']
  if (!seedDb) throw new Error('fixed-set needs SEED_DB with every child up to TO')

  const db = new DatabaseSync(seedDb, { readOnly: true })
  const rows = db.prepare('SELECT address FROM factory WHERE block_number <= ?').all(to) as { address: string }[]
  db.close()

  const children = new Set(rows.map((row) => row.address.toLowerCase()))
  const set = buildFuse8Set([...children])
  console.error(`[${scenarioName} fixed-set] ${rows.length} children, ${(set.fuse8.length / 1024).toFixed(1)} KiB`)

  const portal = new PortalClient({ url, http: token ? { headers: { 'x-api-key': token } } : undefined })
  const stream = portal.getStream({
    type: 'evm',
    fromBlock: from,
    toBlock: to,
    fields: {
      block: { number: true, hash: true, timestamp: true },
      log: { address: true, topics: true, data: true, logIndex: true, transactionIndex: true, transactionHash: true },
    },
    sets: { children: set },
    logs: [{ topic0: [Swap.topic], address: [{ set: 'children' }] }],
  })

  const digest = createHash('sha256')
  let swaps = 0
  let falsePositives = 0
  started = Date.now()

  for await (const { blocks } of stream) {
    for (const block of blocks) {
      for (const log of block.logs ?? []) {
        // A fuse8 set also matches some other addresses, and the decoder drops their logs
        if (!children.has(log.address)) {
          falsePositives++
          continue
        }

        Swap.decode(log)
        digest.update(`${block.header.number}:${log.logIndex}:${log.address}:${log.data}\n`)
        swaps++
      }
    }

    const last = blocks[blocks.length - 1]
    if (last) track(last.header.number, 0)
  }

  console.error(`[${scenarioName} fixed-set] ${falsePositives} logs of other contracts`)
  report({ from, to, swaps, digest })
}

void main().catch((error) => {
  console.error(error)
  process.exit(1)
})
