import Mustache from 'mustache'

import { Target } from '~/types/init.js'

interface DbConfig {
  user: string
  password: string
  db: string
  port: string
}

export const postgresDefaults: DbConfig = {
  user: 'postgres',
  password: 'password',
  db: 'pipes',
  port: '5432',
}

export const clickhouseDefaults: DbConfig = {
  user: 'default',
  password: 'password',
  db: 'pipes',
  port: '8123',
}

// A fixed service name: a project folder named like the database service would give two services with one name.
// `on-failure` does not restart a pipe that completes its range, and the limit stops a loop on a fatal error.
// The grace period is longer than the 30 s shutdown timeout of the SDK.
const pipeService = `pipe:
    build:
      context: .
      dockerfile: Dockerfile
    environment:
      PORTAL_API_KEY: \${PORTAL_API_KEY:-}
    {{#isPostgres}}
      DB_CONNECTION_STR: postgresql://{{user}}:{{password}}@postgres:{{port}}/{{db}}
    {{/isPostgres}}
    {{^isPostgres}}
      CLICKHOUSE_URL: http://clickhouse:{{port}}
      CLICKHOUSE_DATABASE: {{db}}
      CLICKHOUSE_USER: {{user}}
      CLICKHOUSE_PASSWORD: {{password}}
    {{/isPostgres}}
    {{#hasRpcFallback}}
      RPC_URL: \${RPC_URL:-}
    {{/hasRpcFallback}}
    {{#hasDataDir}}
    volumes:
      - pipe-data:/app/data
    {{/hasDataDir}}
    depends_on:
      {{#isPostgres}}postgres{{/isPostgres}}{{^isPostgres}}clickhouse{{/isPostgres}}:
        condition: service_healthy
    restart: on-failure:5
    stop_grace_period: 40s
    profiles: ["with-pipeline"]`

const clickhouseService = `clickhouse:
    image: clickhouse/clickhouse-server:26.8
    ports:
      - "127.0.0.1:{{port}}:{{port}}"
    environment:
      CLICKHOUSE_DB: {{db}}
      CLICKHOUSE_USER: {{user}}
      CLICKHOUSE_PASSWORD: {{password}}
    volumes:
      - clickhouse-data:/var/lib/clickhouse
    healthcheck:
      test: ["CMD", "clickhouse-client", "--query", "SELECT 1"]
      interval: 3s
      timeout: 5s
      retries: 5`

// Postgres 18 keeps its data under a versioned folder in /var/lib/postgresql.
const postgresService = `postgres:
    image: postgres:18
    environment:
      POSTGRES_USER: {{user}}
      POSTGRES_PASSWORD: {{password}}
      POSTGRES_DB: {{db}}
    ports:
      - "127.0.0.1:{{port}}:{{port}}"
    volumes:
      - postgres-data:/var/lib/postgresql
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U postgres"]
      interval: 3s
      timeout: 5s
      retries: 5`

const dockerComposeTemplate = `services:
{{#services}}
  {{{.}}}

{{/services}}
volumes:
{{#volumes}}
  {{.}}:
{{/volumes}}
`

interface DockerComposeTemplateValues {
  target: Target
  hasRpcFallback: boolean
  /** A named volume keeps `./data/` when the container is recreated. */
  hasDataDir: boolean
}

export function renderDockerCompose(values: DockerComposeTemplateValues): string {
  const isPostgres = values.target === 'postgresql'

  const pipe = Mustache.render(pipeService, {
    ...values,
    ...(isPostgres ? postgresDefaults : clickhouseDefaults),
    isPostgres,
  })

  const db = isPostgres
    ? Mustache.render(postgresService, postgresDefaults)
    : Mustache.render(clickhouseService, clickhouseDefaults)

  const dbVolume = isPostgres ? 'postgres-data' : 'clickhouse-data'
  const volumes = values.hasDataDir ? [dbVolume, 'pipe-data'] : [dbVolume]

  return Mustache.render(dockerComposeTemplate, { services: [pipe, db], volumes })
}
