import { toSnakeCase } from 'drizzle-orm/casing'
import Mustache from 'mustache'

import type { NetworkType } from '~/types/init.js'

const DOCS = 'https://docs.sqd.dev/en/sdk/pipes-sdk'

const readmeTemplate = `# {{projectTitle}} - Pipes SDK 🦑

Stream blockchain data from SQD's Portal, transform it however you need, and send it anywhere. Use the built-ins, write your own, or mix both—everything composes together with \`outputs\`.

## Portal API key

The pipe reads \`PORTAL_API_KEY\` from \`.env\` and sends it to the Portal. Leave it empty for a portal that does not need a key.

\`\`\`bash
PORTAL_API_KEY=your-key
\`\`\`

## Running the pipeline

### Using Docker Compose

\`\`\`bash
docker compose --profile with-pipeline up -d --remove-orphans
\`\`\`

The databases keep their data in named volumes: \`docker compose down\` keeps it, \`docker compose down -v\` deletes it.

### Using Node.js

#### 1. Install dependencies
_If starting a new project using the Pipes CLI, this step is already handled for you_
\`\`\`bash
{{packageManager}} install
\`\`\`

#### 2. Start {{databaseName}} (Docker)
\`\`\`bash
docker compose up -d
\`\`\`

{{#hasPostgresScripts}}
#### 3. Generate migrations
_If starting a new project using the Pipes CLI, this step is already handled for you_
\`\`\`bash
{{packageManager}} run db:generate
\`\`\`

#### 4. Apply migrations
\`\`\`bash
{{packageManager}} run db:migrate
\`\`\`

#### 5. Start the pipeline
\`\`\`bash
{{packageManager}} run dev
\`\`\`
{{/hasPostgresScripts}}
{{^hasPostgresScripts}}
#### 3. Start the pipeline
\`\`\`bash
{{packageManager}} run dev
\`\`\`
{{/hasPostgresScripts}}
{{#hasPostgresScripts}}


## Changing the schema

1. Edit the tables in \`src/schemas.ts\`.
2. Generate a migration: \`{{packageManager}} run db:generate\`.
3. Apply it: \`{{packageManager}} run db:migrate\`.
4. Start the pipeline again. In Docker, rebuild the image, because it applies the migrations in \`migrations/\` when it starts: \`docker compose --profile with-pipeline up -d --build --remove-orphans\`.

Do not use \`db:push\` against a database that a pipe has used. It compares the database with \`src/schemas.ts\` only, so it can drop the \`sync\` and \`*__snapshots\` tables that the SDK keeps for the cursor and for fork handling. \`drizzle.config.ts\` excludes these tables, but migrations are the safe path.
{{/hasPostgresScripts}}
{{#hasRpcFallback}}


## RPC fallback

This pipe is generated with an RPC fallback source: SQD's Portal is the primary
data source, and your RPC endpoint takes over automatically while the Portal is
unavailable. Set the endpoint in \`.env\`:

\`\`\`bash
RPC_URL=https://your-rpc-endpoint.example.com/v2/YOUR_KEY
\`\`\`

\`RPC_URL\` is required — the pipeline refuses to start until it is set. When
running with Docker Compose the variable is passed through to the indexer
container from your shell or the \`.env\` file.
{{/hasRpcFallback}}


## Build and deploy
You can deploy your pipelines built with the Pipes SDK to any cloud provider that supports Node.js.

#### Docker
For providers that support containerization, you can use the \`Dockerfile\` provided with this template. \`docker-compose.yml\` builds the same image and runs it next to the database:
\`\`\`bash
docker compose --profile with-pipeline up -d --remove-orphans
\`\`\`

The \`pipe\` service restarts after a failure, at most 5 times. It does not restart after it completes a bounded range.

#### Node.js
You can also deploy your pipeline to any platform that provides a Node.js runtime, by using the \`package.json\` file provided with this template.
\`\`\`bash
{{packageManager}} run build
\`\`\`


## Pipeline metrics
In order to track pipeline metrics the Pipes SDK provides a metrics server along with a UI dashboard.

#### 1. Enable the metrics server in the pipeline's Portal source
Add the \`metrics\` option to \`{{streamFunction}}\` in \`src/index.ts\`.
\`\`\`ts
import { metricsServer } from '@subsquid/pipes/metrics/node'

await {{streamFunction}}({
  // ...the options that src/index.ts already has
  /**
   * Enables the metrics server.
   * Default port is 9090, but you can change it by passing a custom port.
   */
  metrics: metricsServer(/* { port: 9091 } */),
})
\`\`\`

#### 2. Run the Pipes UI dashboard
This will start the Pipes UI dashboard at http://localhost:3000. _Learn more about Pipes UI [here]({{{docsSection}}}/guides/basic-development/pipes-ui)_
\`\`\`bash
npx @subsquid/pipes-ui@beta
\`\`\`

#### 3. Custom metrics
Need to track custom metrics? Explore the [custom metrics guide]({{{docsSection}}}/guides/advanced-topics/metrics) in the Pipes SDK docs.


## Going deeper
Check our [documentation]({{{docsSection}}}/quickstart) to learn more about the Pipes SDK and Portal.
`

interface ReadmeTemplateValues {
  packageManager: string
  projectName: string
  networkType: NetworkType
  hasPostgresScripts: boolean
  hasRpcFallback: boolean
}

export function renderReadme(values: ReadmeTemplateValues): string {
  const isEvm = values.networkType === 'evm'

  return Mustache.render(readmeTemplate, {
    ...values,
    projectTitle: toSnakeCase(values.projectName).replace(/[_-]/g, ' '),
    databaseName: values.hasPostgresScripts ? 'PostgreSQL' : 'ClickHouse',
    streamFunction: isEvm ? (values.hasRpcFallback ? 'evmStream' : 'evmPortalStream') : 'solanaPortalStream',
    docsSection: `${DOCS}/${isEvm ? 'evm' : 'solana'}`,
  })
}
