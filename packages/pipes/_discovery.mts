// Times the exact query of the factory scan (FactoryDiscovery) alone, and a full-scan query for
// comparison. Prints one JSON line per run.
import { existsSync, readFileSync } from 'node:fs'
import { homedir } from 'node:os'

import { PortalClient } from '~/portal-client/client.js'

const POOL_CREATED = '0x783cca1c0412dd0d695e784568c96da2e9c22ff989357a2e8b1d9b2b4e6b7118'
const SWAP = '0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67'

const [dataset, factory, from, to, window, kind] = process.argv.slice(2)
const tokenFile = `${homedir()}/.portal-token`
const token = existsSync(tokenFile) ? readFileSync(tokenFile, 'utf8').trim() : undefined

const portal = new PortalClient({
  url: `https://internal.portal.sqd.dev/datasets/${dataset}?buffer_size=${window}`,
  http: token ? { headers: { 'x-api-key': token } } : undefined,
})

const logs =
  kind === 'discovery'
    ? [{ address: [factory], topic0: [POOL_CREATED] }]
    : [{ address: [factory], topic0: [POOL_CREATED] }, { topic0: [SWAP] }]

const started = performance.now()
let batches = 0
let items = 0
let firstMs: number | undefined

for await (const { blocks } of portal.getStream(
  {
    type: 'evm',
    fromBlock: Number(from),
    toBlock: Number(to),
    fields: {
      block: { number: true, hash: true },
      log: { address: true, topics: true, data: true, transactionIndex: true, logIndex: true },
    },
    logs,
  },
  { finalized: kind === 'discovery', maxWaitTimeMs: 1_000 },
)) {
  firstMs ??= performance.now() - started
  batches++
  for (const block of blocks) {
    items += block.logs?.length ?? 0
  }
}

console.log(
  JSON.stringify({
    dataset,
    kind,
    window: Number(window),
    seconds: Math.round(performance.now() - started) / 1000,
    firstBatchSeconds: Math.round(firstMs ?? 0) / 1000,
    batches,
    logs: items,
  }),
)
