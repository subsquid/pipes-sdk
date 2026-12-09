import { describe, expect, it } from 'vitest'

import { renderDockerfile } from './docker-file.js'

describe('Dockerfile generation', () => {
  it('generates Dockerfile for pnpm + clickhouse', () => {
    const dockerFile = renderDockerfile({ projectName: 'proj', isPostgres: false, packageManager: 'pnpm' })

    expect(dockerFile).toMatchInlineSnapshot(`
      "
      # Multi-stage Dockerfile for proj
      FROM node:22-slim AS builder

      WORKDIR /app

      # Corepack ships with Node 22. It installs the package manager version that package.json pins.
      RUN corepack enable

      # System deps to build native modules (e.g., keccak)
      RUN apt-get update \\
        && apt-get install -y --no-install-recommends python3 make g++ \\
        && rm -rf /var/lib/apt/lists/*

      # Install dependencies
      COPY package.json pnpm-lock.yaml pnpm-workspace.yaml ./
      RUN pnpm install --frozen-lockfile

      # Build sources
      COPY tsconfig.json ./
      COPY src ./src
      RUN pnpm run build

      # Keep only the production dependencies for the runner
      RUN rm -rf node_modules && pnpm install --frozen-lockfile --prod

      FROM node:22-slim AS runner

      WORKDIR /app

      ENV NODE_ENV=production

      COPY --from=builder /app/node_modules ./node_modules
      COPY --from=builder /app/package.json ./package.json
      COPY --from=builder /app/dist ./dist
      COPY migrations ./migrations

      CMD ["sh", "-lc", "exec node dist/index.js"]
      "
    `)
  })

  it('generates Dockerfile for pnpm', () => {
    const dockerFile = renderDockerfile({ projectName: 'proj', isPostgres: true, packageManager: 'pnpm' })

    expect(dockerFile).toMatchInlineSnapshot(`
      "
      # Multi-stage Dockerfile for proj
      FROM node:22-slim AS builder

      WORKDIR /app

      # Corepack ships with Node 22. It installs the package manager version that package.json pins.
      RUN corepack enable

      # System deps to build native modules (e.g., keccak)
      RUN apt-get update \\
        && apt-get install -y --no-install-recommends python3 make g++ \\
        && rm -rf /var/lib/apt/lists/*

      # Install dependencies
      COPY package.json pnpm-lock.yaml pnpm-workspace.yaml ./
      RUN pnpm install --frozen-lockfile

      # Build sources
      COPY tsconfig.json ./
      COPY src ./src
      RUN pnpm run build

      # Keep only the production dependencies for the runner
      RUN rm -rf node_modules && pnpm install --frozen-lockfile --prod

      FROM node:22-slim AS runner

      WORKDIR /app

      ENV NODE_ENV=production

      COPY --from=builder /app/node_modules ./node_modules
      COPY --from=builder /app/package.json ./package.json
      COPY --from=builder /app/dist ./dist
      COPY migrations ./migrations

      # Files needed for Postgres migrations
      COPY drizzle.config.ts ./drizzle.config.ts
      COPY src/schemas.ts ./src/schemas.ts

      CMD ["sh", "-lc", "node_modules/.bin/drizzle-kit generate && node_modules/.bin/drizzle-kit migrate && exec node dist/index.js"]
      "
    `)
  })

  it('generates Dockerfile for npm', () => {
    const dockerFile = renderDockerfile({ projectName: 'proj', isPostgres: true, packageManager: 'npm' })

    expect(dockerFile).toMatchInlineSnapshot(`
      "
      # Multi-stage Dockerfile for proj
      FROM node:22-slim AS builder

      WORKDIR /app

      # Corepack ships with Node 22. It installs the package manager version that package.json pins.
      RUN corepack enable

      # System deps to build native modules (e.g., keccak)
      RUN apt-get update \\
        && apt-get install -y --no-install-recommends python3 make g++ \\
        && rm -rf /var/lib/apt/lists/*

      # Install dependencies
      COPY package.json package-lock.json ./
      RUN npm ci

      # Build sources
      COPY tsconfig.json ./
      COPY src ./src
      RUN npm run build

      # Keep only the production dependencies for the runner
      RUN npm prune --omit=dev

      FROM node:22-slim AS runner

      WORKDIR /app

      ENV NODE_ENV=production

      COPY --from=builder /app/node_modules ./node_modules
      COPY --from=builder /app/package.json ./package.json
      COPY --from=builder /app/dist ./dist
      COPY migrations ./migrations

      # Files needed for Postgres migrations
      COPY drizzle.config.ts ./drizzle.config.ts
      COPY src/schemas.ts ./src/schemas.ts

      CMD ["sh", "-lc", "node_modules/.bin/drizzle-kit generate && node_modules/.bin/drizzle-kit migrate && exec node dist/index.js"]
      "
    `)
  })

  it('generates Dockerfile for bun', () => {
    const dockerFile = renderDockerfile({ projectName: 'proj', isPostgres: true, packageManager: 'bun' })

    expect(dockerFile).toMatchInlineSnapshot(`
      "
      # Multi-stage Dockerfile for proj
      FROM oven/bun:1 AS builder

      WORKDIR /app

      # System deps to build native modules (e.g., keccak)
      RUN apt-get update \\
        && apt-get install -y --no-install-recommends python3 make g++ \\
        && rm -rf /var/lib/apt/lists/*

      # Install dependencies
      COPY package.json bun.lock ./
      RUN bun install --frozen-lockfile

      # Build sources
      COPY tsconfig.json ./
      COPY src ./src
      RUN bun run build

      # Keep only the production dependencies for the runner
      RUN rm -rf node_modules && bun install --frozen-lockfile --production

      FROM oven/bun:1 AS runner

      WORKDIR /app

      ENV NODE_ENV=production

      COPY --from=builder /app/node_modules ./node_modules
      COPY --from=builder /app/package.json ./package.json
      COPY --from=builder /app/dist ./dist
      COPY migrations ./migrations

      # Files needed for Postgres migrations
      COPY drizzle.config.ts ./drizzle.config.ts
      COPY src/schemas.ts ./src/schemas.ts

      CMD ["sh", "-lc", "node_modules/.bin/drizzle-kit generate && node_modules/.bin/drizzle-kit migrate && exec node dist/index.js"]
      "
    `)
  })

  it('generates Dockerfile for yarn', () => {
    const dockerFile = renderDockerfile({ projectName: 'proj', isPostgres: true, packageManager: 'yarn' })

    expect(dockerFile).toMatchInlineSnapshot(`
      "
      # Multi-stage Dockerfile for proj
      FROM node:22-slim AS builder

      WORKDIR /app

      # Corepack ships with Node 22. It installs the package manager version that package.json pins.
      RUN corepack enable

      # System deps to build native modules (e.g., keccak)
      RUN apt-get update \\
        && apt-get install -y --no-install-recommends python3 make g++ \\
        && rm -rf /var/lib/apt/lists/*

      # Install dependencies
      COPY package.json yarn.lock ./
      RUN yarn config set nodeLinker node-modules && yarn install --immutable

      # Build sources
      COPY tsconfig.json ./
      COPY src ./src
      RUN yarn run build

      # Keep only the production dependencies for the runner
      RUN case "$(yarn --version)" in 1.*) yarn install --frozen-lockfile --production ;; 2.*|3.*) yarn plugin import workspace-tools && yarn workspaces focus --all --production ;; *) yarn workspaces focus --all --production ;; esac

      FROM node:22-slim AS runner

      WORKDIR /app

      ENV NODE_ENV=production

      COPY --from=builder /app/node_modules ./node_modules
      COPY --from=builder /app/package.json ./package.json
      COPY --from=builder /app/dist ./dist
      COPY migrations ./migrations

      # Files needed for Postgres migrations
      COPY drizzle.config.ts ./drizzle.config.ts
      COPY src/schemas.ts ./src/schemas.ts

      CMD ["sh", "-lc", "node_modules/.bin/drizzle-kit generate && node_modules/.bin/drizzle-kit migrate && exec node dist/index.js"]
      "
    `)
  })

  // pnpm-workspace.yaml has the release-age exceptions that pnpm wrote at the first install.
  it('copies pnpm-workspace.yaml before the pnpm install', () => {
    const dockerFile = renderDockerfile({ projectName: 'proj', isPostgres: false, packageManager: 'pnpm' })

    expect(dockerFile).toContain('COPY package.json pnpm-lock.yaml pnpm-workspace.yaml ./')
    expect(dockerFile).not.toContain('--dangerously-allow-all-builds')
  })
})
