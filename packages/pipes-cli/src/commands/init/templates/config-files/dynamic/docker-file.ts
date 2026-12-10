import Mustache from 'mustache'

import { PackageManager, packageManagerTypes } from '~/types/init.js'

export const dockerfileTemplate = `
# Multi-stage Dockerfile for {{projectName}}
FROM {{{image}}} AS builder

WORKDIR /app

{{^isBun}}
# Corepack ships with Node 22. It installs the package manager version that package.json pins.
RUN corepack enable

{{/isBun}}
# System deps to build native modules (e.g., keccak)
RUN apt-get update \\
  && apt-get install -y --no-install-recommends python3 make g++ \\
  && rm -rf /var/lib/apt/lists/*

# Install dependencies
COPY {{{installFiles}}} ./
RUN {{{installCommand}}}

# Build sources
COPY tsconfig.json ./
COPY src ./src
RUN {{packageManager}} run build

# Keep only the production dependencies for the runner
RUN {{{productionInstallCommand}}}

FROM {{{image}}} AS runner

WORKDIR /app

ENV NODE_ENV=production

COPY --from=builder /app/node_modules ./node_modules
COPY --from=builder /app/package.json ./package.json
COPY --from=builder /app/dist ./dist
COPY migrations ./migrations
{{#isPostgres}}

# Files needed for Postgres migrations
COPY drizzle.config.ts ./drizzle.config.ts
COPY src/schemas.ts ./src/schemas.ts
{{/isPostgres}}

CMD ["sh", "-lc", "{{{startCommand}}}"]
`

interface DockerfileTemplateValues {
  projectName: string
  isPostgres: boolean
  packageManager: PackageManager
}

const installCommands: Record<PackageManager, string> = {
  pnpm: 'pnpm install --frozen-lockfile',
  bun: 'bun install --frozen-lockfile',
  npm: 'npm ci',
  yarn: 'yarn config set nodeLinker node-modules && yarn install --immutable',
}

// pnpm keeps the dev packages in node_modules/.pnpm when it installs over an existing node_modules
const productionInstallCommands: Record<PackageManager, string> = {
  pnpm: 'rm -rf node_modules && pnpm install --frozen-lockfile --prod',
  bun: 'rm -rf node_modules && bun install --frozen-lockfile --production',
  npm: 'npm prune --omit=dev',
  // Yarn 1 has no `workspaces focus`. Yarn 2 and 3 have it only in the workspace-tools plugin.
  yarn: [
    'case "$(yarn --version)" in',
    '1.*) yarn install --frozen-lockfile --production ;;',
    '2.*|3.*) yarn plugin import workspace-tools && yarn workspaces focus --all --production ;;',
    '*) yarn workspaces focus --all --production ;;',
    'esac',
  ].join(' '),
}

/**
 * The runner has no package manager, so the command calls the binaries directly.
 * It applies only the committed migrations: a migration generated in the container is lost with the container,
 * and a later `db:generate` writes a different one for the same change.
 */
function containerStartCommand(isPostgres: boolean): string {
  const migrate = 'node_modules/.bin/drizzle-kit migrate && '

  return `${isPostgres ? migrate : ''}exec node dist/index.js`
}

export function renderDockerfile(values: DockerfileTemplateValues): string {
  const packageManager = packageManagerTypes.find((p) => p.name === values.packageManager)

  if (!packageManager) {
    throw new Error(`Invalid package manager: ${values.packageManager}`)
  }

  // pnpm-workspace.yaml holds the build policy and the release-age exceptions that the lockfile needs
  const workspaceFiles = values.packageManager === 'pnpm' ? ['pnpm-workspace.yaml'] : []
  const installFiles = ['package.json', packageManager.lockFile, ...workspaceFiles]

  return Mustache.render(dockerfileTemplate, {
    ...values,
    installFiles: installFiles.join(' '),
    isBun: values.packageManager === 'bun',
    installCommand: installCommands[values.packageManager],
    productionInstallCommand: productionInstallCommands[values.packageManager],
    startCommand: containerStartCommand(values.isPostgres),
    image: values.packageManager === 'bun' ? 'oven/bun:1' : 'node:22-slim',
  })
}
