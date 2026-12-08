import { describe, expect, it, onTestFinished, vi } from 'vitest'

import type { RawAbiEvent } from '~/services/sqd-abi.js'
import type { Config, NetworkType, Target } from '~/types/init.js'

import { fixtures } from '../templates/test-fixtures.js'
import { prepareColumns } from './column-names.js'

function config(networkType: NetworkType, target: Target, event: RawAbiEvent): Config<NetworkType> {
  const contracts = [
    { contractName: 'tracked', contractEvents: [event], deployments: [{ address: 'a', range: { from: '0' } }] },
  ]

  return {
    projectFolder: 'mock-folder',
    networkType,
    defaultNetwork: networkType === 'evm' ? 'ethereum-mainnet' : 'solana-mainnet',
    target,
    packageManager: 'pnpm',
    templates: [networkType === 'evm' ? fixtures.evmCustom(contracts) : fixtures.svmCustom(contracts)],
  }
}

function inputNames(prepared: Config<NetworkType>): string[] {
  const { contracts } = prepared.templates[0]!.params as { contracts: { contractEvents: RawAbiEvent[] }[] }

  return contracts[0]!.contractEvents[0]!.inputs.map(({ name }) => name)
}

function silentWarn() {
  const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
  onTestFinished(() => warn.mockRestore())

  return warn
}

const event = (...names: string[]): RawAbiEvent => ({
  name: 'Paid',
  type: 'event',
  inputs: names.map((name) => ({ name, type: 'uint256' })),
})

describe('prepareColumns', () => {
  it('removes an event field with the column of a metadata field, and gives a warning', () => {
    const warn = silentWarn()
    const prepared = config('evm', 'clickhouse', event('amount', 'timestamp', 'block_number'))

    prepareColumns(prepared)

    expect(inputNames(prepared)).toEqual(['amount'])
    expect(warn).toHaveBeenCalledWith(
      'tracked.Paid: the field "timestamp" has the column of the metadata field "timestamp", so the table does not store it.',
    )
    expect(warn).toHaveBeenCalledWith(
      'tracked.Paid: the field "block_number" has the column of the metadata field "blockNumber", so the table does not store it.',
    )
  })

  it('keeps a field that has a different Postgres column than the metadata field', () => {
    silentWarn()
    const prepared = config('evm', 'postgresql', event('block_number', 'blockNumber'))

    prepareColumns(prepared)

    expect(inputNames(prepared)).toEqual(['block_number'])
  })

  it('uses the Solana metadata fields for a Solana config', () => {
    silentWarn()
    const prepared = config('svm', 'clickhouse', event('amount', 'programId', 'txHash'))

    prepareColumns(prepared)

    expect(inputNames(prepared)).toEqual(['amount', 'txHash'])
  })

  it('refuses two fields with one column', () => {
    const prepared = config('evm', 'clickhouse', event('amountUSD', 'amount_u_s_d'))

    expect(() => prepareColumns(prepared)).toThrow(
      'tracked.Paid: the fields "amountUSD", "amount_u_s_d" give the column "amount_u_s_d". Keep one of them.',
    )
  })

  it('refuses a field with the ClickHouse sign column, and accepts it for Postgres', () => {
    const clickhouse = config('evm', 'clickhouse', event('sign'))
    const postgres = config('evm', 'postgresql', event('sign'))

    expect(() => prepareColumns(clickhouse)).toThrow(
      'tracked.Paid: the field "sign" gives the column "sign", which ClickHouse uses to collapse rows. The CLI cannot store this event.',
    )
    expect(() => prepareColumns(postgres)).not.toThrow()
  })
})
