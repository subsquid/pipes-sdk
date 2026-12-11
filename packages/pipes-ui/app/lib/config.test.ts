import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'

import { test as base, expect, vi } from 'vitest'

import { CONFIG_PATH_ENV, loadConfig } from './config'

const test = base.extend<{ dir: string }>({
  dir: async ({}, use) => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pipes-ui-config-'))
    await use(dir)
    fs.rmSync(dir, { recursive: true, force: true })
    vi.unstubAllEnvs()
  },
})

test('reads the file that the CLI passes in the environment', ({ dir }) => {
  const configPath = path.join(dir, 'config.yaml')
  fs.writeFileSync(configPath, 'metrics_server_url:\n  - url: http://localhost:9091\n    name: Box A\n')
  vi.stubEnv(CONFIG_PATH_ENV, configPath)

  expect(loadConfig()).toEqual({ metrics_server_url: [{ url: 'http://localhost:9091', name: 'Box A' }] })
})

test('uses the default server when the file does not exist', ({ dir }) => {
  vi.stubEnv(CONFIG_PATH_ENV, path.join(dir, 'missing.yaml'))

  expect(loadConfig()).toEqual({ metrics_server_url: [{ url: 'http://localhost:9090' }] })
})
