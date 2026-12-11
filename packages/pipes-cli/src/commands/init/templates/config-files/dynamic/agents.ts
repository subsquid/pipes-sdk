import Mustache from 'mustache'

import type { NetworkType, Target } from '~/types/init.js'

const DOCS = 'https://docs.sqd.dev/en/sdk/pipes-sdk'

const agentsTemplate = `
# Pipes SDK Agent Playbook

Use this file to help a coding agent deliver a working Pipes SDK pipeline quickly and safely.
It is intentionally concise, with examples at the end.

## Mission
Ship a pipeline that:
- Builds from the generated project structure
- Streams from SQD Portal
- Decodes/transforms only what is required
- Persists correctly with rollback safety

## Success criteria
- \`src/index.ts\` runs without edits outside \`src/\`
- \`{{packageManager}} run build\` passes: it type-checks the project
- Data is persisted with proper rollback handling
- Ranges and queries are minimal and scoped

## Project map
- \`src/index.ts\`: main pipeline entry ({{networkName}}, \`@subsquid/pipes/{{networkModule}}\`)
- \`src/contracts/\`: {{contractsDescription}}, only when the template needs them
- \`src/utils/\`: helpers that flatten decoded {{itemsName}}{{#isClickhouse}} and convert keys to snake_case{{/isClickhouse}}
{{#isClickhouse}}
- \`migrations/\`: ClickHouse \`CREATE TABLE\` statements; \`onStart\` runs them on every start
{{/isClickhouse}}
{{#isPostgres}}
- \`src/schemas.ts\`: Drizzle tables
- \`migrations/\`: SQL that \`drizzle-kit\` generates from \`src/schemas.ts\`
{{/isPostgres}}
- \`.env\`, \`docker-compose.yml\`: local database, credentials and \`PORTAL_API_KEY\`

## Core pipeline shape
Pipes SDK is a stream:
1) **Portal source**: fetches chain data; declares its decoder(s) under \`outputs:\` and a stable \`id:\` for cursor persistence
2) **Transformer** (optional): \`.pipe((data) => ...)\` to reshape
3) **Target**: \`.pipeTo(...)\` to persist with rollback safety

Keep the pipeline linear and declarative. Combine multiple decoders by passing a named \`outputs\` record to the portal source — one entry per decoder; \`data.<name>\` picks them apart downstream.

## Query discipline
- Request only fields you need
- Use explicit \`range\` and minimize breadth
- Avoid decoding entire datasets without filters

## Persistence discipline
{{#isClickhouse}}
- \`onStart\` creates the tables (the generated code runs \`migrations/\`)
- \`onData\` inserts each batch
- \`onRollback\` calls \`store.removeRowsAfter(safeCursor, { tables })\` to delete rows above the safe point
- Use \`CollapsingMergeTree(sign)\` with a sorting key that identifies one row: rows with the same key collapse
{{/isClickhouse}}
{{#isPostgres}}
- List every table that the pipe writes in \`drizzleTarget({ tables })\`: the target then rolls them back on a fork
- Insert in \`onData\` through \`tx\`, in chunks from \`chunkForInsert\`
- To change a table, edit \`src/schemas.ts\`, then run \`db:generate\` and \`db:migrate\`
- Do not run \`db:push\` against a database that a pipe has used: it can drop the tables that the SDK keeps
{{/isPostgres}}

## {{networkName}}-specific notes
{{#isEvm}}
- Use \`evmPortalStream\` + \`evmEventDecoder\`
- \`commonAbis.erc20\` is available for ERC20 transfers
- For custom contracts, generate ABIs into \`src/contracts/\`
- Use \`contractFactory\` + \`contractFactorySqliteStore\` for dynamic contract sets; keep the store under \`./data/\`, with the cursor
{{/isEvm}}
{{#isSvm}}
- Use \`solanaPortalStream\` + \`solanaInstructionDecoder\`
- For a program with an Anchor IDL, generate types into \`src/contracts/\` with \`@subsquid/solana-typegen\`
- \`solanaQuery()\` selects accounts, programs, token balances and fields
- The instruction decoder keeps only instructions of successful transactions
{{/isSvm}}

## Docs entry points
{{#docs}}
- {{title}}: {{{url}}}
{{/docs}}

## Examples (trimmed)
{{#isEvm}}

### Generate ABIs for custom contracts
Use the ABI type generator when you need typed events for a contract that is not covered by \`commonAbis\`.

\`\`\`sh
npx @subsquid/evm-typegen@^4 src/contracts \\
  0x000000000004444c5dc75cB358380D2e3dE08A90 \\
  --chain-id 1
\`\`\`

For a proxy, the address gives only the proxy ABI. \`pipes init\` writes the ABI of each contract to \`abi/<address>.json\` (for a proxy, the ABI of the implementation). It does not overwrite the file: delete the file to get the ABI again. Generate the types from that file:

\`\`\`sh
npx @subsquid/evm-typegen@^4 src/contracts abi/<address>.json
\`\`\`

### Basic EVM stream
Creates a Portal source, decodes ERC20 transfers with the built-in ABI, and logs the batch size.

\`\`\`ts
import { commonAbis, evmEventDecoder, evmPortalStream } from '@subsquid/pipes/evm'

async function main() {
  const stream = evmPortalStream({
    id: 'erc20-transfers',
    portal: { url: 'https://portal.sqd.dev/datasets/ethereum-mainnet', apiKey: process.env.PORTAL_API_KEY },
    outputs: evmEventDecoder({
      range: { from: 'latest' },
      events: {
        transfers: commonAbis.erc20.events.Transfer,
      },
    }),
  })

  for await (const { data } of stream) {
    console.log(data.transfers.length)
  }
}

void main()
\`\`\`

### Factory pattern
Tracks pools created by a factory contract, then decodes swap events only for those pools.

\`\`\`ts
import { contractFactory, contractFactorySqliteStore, evmEventDecoder, evmPortalStream } from '@subsquid/pipes/evm'
import { events as factoryAbi } from './contracts/factory.js'
import { events as poolAbi } from './contracts/pool.js'

async function main() {
  const stream = evmPortalStream({
    id: 'uniswap-v3-swaps',
    portal: 'https://portal.sqd.dev/datasets/ethereum-mainnet',
    outputs: evmEventDecoder({
      range: { from: '12,369,621' },
      contracts: contractFactory({
        address: '0x1f98431c8ad98523631ae4a59f267346ea31f984',
        event: factoryAbi.PoolCreated,
        childAddressField: 'pool',
        database: contractFactorySqliteStore({ path: './data/uniswap3-eth-pools.sqlite' }),
      }),
      events: {
        swaps: poolAbi.Swap,
      },
    }),
  })

  for await (const { data } of stream) {
    console.log(\`parsed \${data.swaps.length} swaps\`)
  }
}

void main()
\`\`\`
{{/isEvm}}
{{#isSvm}}

### Generate types for a program
Use the typegen when you need typed instructions for a program with an Anchor IDL. It also takes a path to a local IDL JSON file instead of a program address.

\`\`\`sh
npx @subsquid/solana-typegen src/contracts whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc
\`\`\`

### Basic Solana stream
Creates a Portal source, decodes Orca Whirlpool swaps, and logs the batch size.

\`\`\`ts
import { solanaInstructionDecoder, solanaPortalStream } from '@subsquid/pipes/solana'
import * as whirlpool from './contracts/whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc/index.js'

async function main() {
  const stream = solanaPortalStream({
    id: 'whirlpool-swaps',
    portal: { url: 'https://portal.sqd.dev/datasets/solana-mainnet', apiKey: process.env.PORTAL_API_KEY },
    outputs: solanaInstructionDecoder({
      range: { from: '340,000,000' },
      program: whirlpool,
      instructions: {
        swap: whirlpool.instructions.swap,
      },
    }),
  })

  for await (const { data } of stream) {
    console.log(data.swap.length)
  }
}

void main()
\`\`\`
{{/isSvm}}
`

interface AgentsTemplateValues {
  networkType: NetworkType
  target: Target
  packageManager: string
}

function docLinks(networkType: NetworkType, target: Target) {
  const section = networkType === 'evm' ? 'evm' : 'solana'
  const targetPage = target === 'postgresql' ? 'postgres-drizzle' : 'clickhouse'
  const decoding =
    networkType === 'evm'
      ? { title: 'Event decoding', url: `${DOCS}/evm/guides/basic-development/handling-events` }
      : { title: 'Instruction decoding', url: `${DOCS}/solana/guides/basic-development/handling-instructions` }

  return [
    { title: 'Quickstart', url: `${DOCS}/${section}/quickstart` },
    { title: 'Pipe anatomy', url: `${DOCS}/${section}/guides/basic-development/anatomy` },
    decoding,
    ...(networkType === 'evm'
      ? [{ title: 'Factory pattern', url: `${DOCS}/evm/reference/utility-components/factory` }]
      : []),
    { title: 'Target', url: `${DOCS}/${section}/guides/basic-development/targets/${targetPage}` },
    { title: 'Fork handling', url: `${DOCS}/${section}/guides/architecture-deep-dives/fork-handling` },
    { title: 'Errors', url: `${DOCS}/reference/errors` },
  ]
}

export function renderAgents({ networkType, target, packageManager }: AgentsTemplateValues): string {
  const isEvm = networkType === 'evm'

  return Mustache.render(agentsTemplate, {
    packageManager,
    isEvm,
    isSvm: !isEvm,
    isClickhouse: target === 'clickhouse',
    isPostgres: target === 'postgresql',
    networkName: isEvm ? 'EVM' : 'Solana',
    networkModule: isEvm ? 'evm' : 'solana',
    itemsName: isEvm ? 'events' : 'instructions',
    contractsDescription: isEvm ? 'generated ABIs and typed decoders' : 'types generated from the program IDL',
    docs: docLinks(networkType, target),
  })
}
