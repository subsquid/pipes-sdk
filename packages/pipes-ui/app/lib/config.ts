import fs from 'fs'
import path from 'path'

import yaml from 'js-yaml'

type MetricsServerEntry = {
  url: string
  name?: string
}

type Config = {
  metrics_server_url: MetricsServerEntry[]
}

const DEFAULT_CONFIG: Config = {
  metrics_server_url: [{ url: 'http://localhost:9090' }],
}

export const CONFIG_PATH_ENV = 'PIPES_UI_CONFIG'

export function loadConfig(): Config {
  // The standalone server changes its cwd to the package directory, so the CLI passes the user's path.
  const configPath = process.env[CONFIG_PATH_ENV] ?? path.resolve(process.cwd(), 'config.yaml')

  try {
    const raw = fs.readFileSync(configPath, 'utf-8')
    const parsed = yaml.load(raw) as Partial<Config>

    return {
      metrics_server_url: parsed?.metrics_server_url ?? DEFAULT_CONFIG.metrics_server_url,
    }
  } catch {
    return DEFAULT_CONFIG
  }
}

export type { Config, MetricsServerEntry }
