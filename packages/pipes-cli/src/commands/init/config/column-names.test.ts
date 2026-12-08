import { describe, expect, it, onTestFinished, vi } from 'vitest'

import type { RawAbiEvent } from '~/services/sqd-abi.js'
import type { Config, NetworkType, Target } from '~/types/init.js'

import { fixtures } from '../templates/test-fixtures.js'
import { columnProblems, storedInputs } from './column-names.js'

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

function contractsOf(prepared: Config<NetworkType>) {
  return (prepared.templates[0]!.params as { contracts: { contractName: string; contractEvents: RawAbiEvent[] }[] })
    .contracts
}

function problemsOf(prepared: Config<NetworkType>): string[] {
  return columnProblems(contractsOf(prepared), prepared)
}

const names = (inputs: { name: string }[]) => inputs.map(({ name }) => name)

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

describe('storedInputs', () => {
  it('drops a field with the column of a metadata field', () => {
    const { inputs } = event('amount', 'timestamp', 'block_number')

    expect(names(storedInputs(inputs, 'evm', 'clickhouse'))).toEqual(['amount'])
  })

  it('keeps a field that has a different Postgres column than the metadata field', () => {
    const { inputs } = event('block_number', 'blockNumber')

    expect(names(storedInputs(inputs, 'evm', 'postgresql'))).toEqual(['block_number'])
  })

  it('uses the Solana metadata fields for a Solana table', () => {
    const { inputs } = event('amount', 'programId', 'txHash')

    expect(names(storedInputs(inputs, 'svm', 'clickhouse'))).toEqual(['amount', 'txHash'])
  })
})

describe('columnProblems', () => {
  it('warns about a field with the column of a metadata field, and keeps it in the config', () => {
    const warn = silentWarn()
    const prepared = config('evm', 'clickhouse', event('amount', 'timestamp', 'block_number'))

    expect(problemsOf(prepared)).toEqual([])
    expect(names(contractsOf(prepared)[0]!.contractEvents[0]!.inputs)).toEqual(['amount', 'timestamp', 'block_number'])
    expect(warn).toHaveBeenCalledWith(
      'tracked.Paid: the field "timestamp" has the column of the metadata field "timestamp", so the table does not store it.',
    )
    expect(warn).toHaveBeenCalledWith(
      'tracked.Paid: the field "block_number" has the column of the metadata field "blockNumber", so the table does not store it.',
    )
  })

  it('refuses two fields with one column', () => {
    const prepared = config('evm', 'clickhouse', event('amountUSD', 'amount_u_s_d'))

    expect(problemsOf(prepared)).toEqual([
      'tracked.Paid: the fields "amountUSD", "amount_u_s_d" give the column "amount_u_s_d". Keep one of them.',
    ])
  })

  it('refuses a field with the ClickHouse sign column, and accepts it for Postgres', () => {
    const clickhouse = config('evm', 'clickhouse', event('sign'))
    const postgres = config('evm', 'postgresql', event('sign'))

    expect(problemsOf(clickhouse)).toEqual([
      'tracked.Paid: the field "sign" gives the column "sign", which ClickHouse uses to collapse rows. The CLI cannot store this event.',
    ])
    expect(problemsOf(postgres)).toEqual([])
  })
})
