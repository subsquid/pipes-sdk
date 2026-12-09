import { expect, it } from 'vitest'

import { InitHandler } from '~/commands/init/init.handler.js'

import { formatError } from './error-handling.js'

const stripAnsi = (text: string) => text.replace(/\u001b\[[0-9;]*m/g, '')

function configError(config: object): string {
  try {
    InitHandler.parseConfig(JSON.stringify(config))
  } catch (error) {
    return stripAnsi(formatError(error))
  }

  throw new Error('The config is valid')
}

it('names the path of a key that the config schema does not know', () => {
  const message = configError({
    projectFolder: './balances',
    networkType: 'svm',
    defaultNetwork: 'solana-mainnet',
    packageManager: 'pnpm',
    target: 'clickhouse',
    templates: [{ templateId: 'tokenBalances', params: { range: { from: '1' } }, rogueKey: true }],
  })

  expect(message).toBe('[🦑 PIPES SDK] ✗ Error: Unrecognized key: "rogueKey" at `templates.0`')
})

it('lists the allowed values of a field with a wrong value', () => {
  const message = configError({
    projectFolder: './balances',
    networkType: 'svm',
    defaultNetwork: 'solana-mainnet',
    packageManager: 'pnpm',
    target: 'memory',
    templates: [{ templateId: 'tokenBalances' }],
  })

  expect(message).toBe('[🦑 PIPES SDK] ✗ Error: Invalid value for `target`. Expected one of: clickhouse, postgresql')
})

it('gives the SDK message for a range that the SDK rejects, with the path on the first line', () => {
  const message = configError({
    projectFolder: './balances',
    networkType: 'svm',
    defaultNetwork: 'solana-mainnet',
    packageManager: 'pnpm',
    target: 'clickhouse',
    templates: [{ templateId: 'tokenBalances', params: { range: { from: 'latest', to: '2024-01-01' } } }],
  })

  expect(message.split('\n')).toEqual([
    "[🦑 PIPES SDK] ✗ Error: Cannot use a Date for 'to' when 'from' is 'latest'. The portal cannot resolve a timestamp to a block number for blocks that have not been produced yet. Use a block number instead. at `templates.0.params.range`",
    '',
    'See: https://docs.sqd.dev/en/sdk/pipes-sdk/errors/E0002',
  ])
})
