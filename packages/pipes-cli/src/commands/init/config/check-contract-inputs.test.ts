import { describe, expect, it, onTestFinished, vi } from 'vitest'

import { type ContractMetadata, ProgramIdlNotFoundError, type RawAbiEvent } from '~/services/sqd-abi.js'
import type { Config, NetworkType } from '~/types/init.js'

import { fixtures } from '../templates/test-fixtures.js'
import { checkContractInputs } from './check-contract-inputs.js'

function config<N extends NetworkType>(networkType: N, address: string, contractEvents: RawAbiEvent[]): Config<N> {
  const contracts = [{ contractName: 'tracked', contractEvents, deployments: [{ address, range: { from: '0' } }] }]

  return {
    projectFolder: 'mock-folder',
    networkType,
    defaultNetwork: networkType === 'evm' ? 'ethereum-mainnet' : 'solana-mainnet',
    target: 'clickhouse',
    packageManager: 'pnpm',
    templates: [networkType === 'evm' ? fixtures.evmCustom(contracts) : fixtures.svmCustom(contracts)],
  } as Config<N>
}

const source = (known: ContractMetadata) => ({ getContractData: vi.fn(async () => [known]) })

describe('checkContractInputs for Solana', () => {
  const programAddress = 'whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc'

  const swap: RawAbiEvent = {
    name: 'swap',
    type: 'event',
    inputs: [
      { name: 'amount', type: 'u64' },
      { name: 'otherAmountThreshold', type: 'u64' },
      { name: 'tokenAuthority', type: 'publicKey' },
    ],
  }

  const idl = source({
    contractAddress: programAddress,
    contractName: 'whirlpool',
    contractEvents: [swap, { name: 'initializePool', type: 'event', inputs: [] }],
  })

  it('accepts the names and types of the IDL', async () => {
    await checkContractInputs(config('svm', programAddress, [swap]), idl)

    expect(idl.getContractData).toHaveBeenCalledWith('svm', 'solana-mainnet', [programAddress])
  })

  // The transformer reads the decoded field by the config name, also when both names give one ClickHouse column
  it('refuses a name that is not the IDL name', async () => {
    const snakeCase = { ...swap, inputs: [{ name: 'other_amount_threshold', type: 'u64' }] }

    await expect(checkContractInputs(config('svm', programAddress, [snakeCase]), idl)).rejects.toThrow(
      'tracked.swap: no argument "other_amount_threshold". The IDL has: amount, otherAmountThreshold, tokenAuthority',
    )
  })

  // Typegen then takes a local IDL file
  it('warns and goes on for a program with no IDL on chain', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    onTestFinished(() => warn.mockRestore())
    const noIdl = { getContractData: vi.fn(async () => Promise.reject(new ProgramIdlNotFoundError(programAddress))) }

    await expect(checkContractInputs(config('svm', programAddress, [swap]), noIdl)).resolves.toBeUndefined()

    expect(warn).toHaveBeenCalledWith(
      `The program ${programAddress} has no Anchor IDL on chain. The config of tracked was not checked against it.`,
    )
  })

  it('refuses a type that is not the IDL type', async () => {
    const smaller = { ...swap, inputs: [{ name: 'amount', type: 'u8' }] }

    await expect(checkContractInputs(config('svm', programAddress, [smaller]), idl)).rejects.toThrow(
      'tracked.swap: argument "amount" has type u8, but the IDL gives u64',
    )
  })

  it('refuses an argument that the IDL does not have', async () => {
    const wrongArgument = { ...swap, inputs: [{ name: 'amountIn', type: 'u64' }] }

    await expect(checkContractInputs(config('svm', programAddress, [wrongArgument]), idl)).rejects.toThrow(
      'tracked.swap: no argument "amountIn". The IDL has: amount, otherAmountThreshold, tokenAuthority',
    )
  })

  it('refuses an instruction that the IDL does not have', async () => {
    const wrongInstruction = { ...swap, name: 'swapExactIn' }

    await expect(checkContractInputs(config('svm', programAddress, [wrongInstruction]), idl)).rejects.toThrow(
      'tracked: no instruction "swapExactIn". The IDL has: initializePool, swap',
    )
  })
})

describe('checkContractInputs for EVM', () => {
  const tokenAddress = '0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2'

  const transfer: RawAbiEvent = {
    name: 'Transfer',
    type: 'event',
    inputs: [
      { name: 'from', type: 'address' },
      { name: 'to', type: 'address' },
      { name: 'value', type: 'uint256' },
    ],
  }

  const transferWithId: RawAbiEvent = {
    name: 'Transfer',
    type: 'event',
    inputs: [
      { name: 'from', type: 'address' },
      { name: 'to', type: 'address' },
      { name: 'tokenId', type: 'uint256' },
    ],
  }

  const swap: RawAbiEvent = {
    name: 'Swap',
    type: 'event',
    inputs: [
      { name: '_from', type: 'address' },
      { name: 'amountUSD', type: 'uint256' },
    ],
  }

  // Two fields with one ClickHouse column: `token_i_d`.
  const mint: RawAbiEvent = {
    name: 'Mint',
    type: 'event',
    inputs: [
      { name: 'tokenID', type: 'uint256' },
      { name: 'token_i_d', type: 'uint256' },
    ],
  }

  const abi = source({
    contractAddress: tokenAddress,
    contractName: 'Token',
    contractEvents: [transfer, transferWithId, swap, mint, { name: 'Approval', type: 'event', inputs: [] }],
  })

  it('accepts some of the parameters of an event', async () => {
    const amountOnly = { ...swap, inputs: [{ name: 'amountUSD', type: 'uint256' }] }

    await checkContractInputs(config('evm', tokenAddress, [amountOnly]), abi)

    expect(abi.getContractData).toHaveBeenCalledWith('evm', 'ethereum-mainnet', [tokenAddress])
  })

  it('refuses a name that gives a different ClickHouse column', async () => {
    // The column of `amountUSD` is `amount_u_s_d`, and the column of `_from` is `_from`.
    const otherColumns = {
      ...swap,
      inputs: [
        { name: 'from', type: 'address' },
        { name: 'amount_usd', type: 'uint256' },
      ],
    }

    await expect(checkContractInputs(config('evm', tokenAddress, [otherColumns]), abi)).rejects.toThrow(
      'tracked.Swap: no parameter "from", "amount_usd". The ABI has: _from, amountUSD',
    )
  })

  it('accepts uint for uint256, because Solidity reads them as one type', async () => {
    const alias = { ...swap, inputs: [{ name: 'amountUSD', type: 'uint' }] }

    await expect(checkContractInputs(config('evm', tokenAddress, [alias]), abi)).resolves.toBeUndefined()
  })

  it('refuses an event with two ABI fields in one column, also when the config selects one of them', async () => {
    const oneField = { ...mint, inputs: [{ name: 'tokenID', type: 'uint256' }] }

    await expect(checkContractInputs(config('evm', tokenAddress, [oneField]), abi)).rejects.toThrow(
      'tracked.Mint: the ABI parameters "tokenID", "token_i_d" give the same column "token_i_d". The CLI cannot store this event.',
    )
  })

  it('refuses an ABI field with the ClickHouse sign column, also when the config does not select it', async () => {
    const signed: RawAbiEvent = {
      name: 'Signed',
      type: 'event',
      inputs: [
        { name: 'amount', type: 'uint256' },
        { name: 'sign', type: 'int8' },
      ],
    }
    const withSign = source({ contractAddress: tokenAddress, contractName: 'Token', contractEvents: [signed] })
    const amountOnly = { ...signed, inputs: [{ name: 'amount', type: 'uint256' }] }

    await expect(checkContractInputs(config('evm', tokenAddress, [amountOnly]), withSign)).rejects.toThrow(
      'tracked.Signed: the ABI parameter "sign" gives the column "sign", which ClickHouse uses to collapse rows. The CLI cannot store this event.',
    )
  })

  it('refuses an overloaded event, because the generated decoder cannot select one signature', async () => {
    await expect(checkContractInputs(config('evm', tokenAddress, [transferWithId]), abi)).rejects.toThrow(
      'tracked.Transfer: the ABI has 2 events with this name. The CLI cannot decode an overloaded event.',
    )
  })

  it('refuses a parameter that the event does not have', async () => {
    const wrongParameter = { ...swap, inputs: [{ name: 'amount', type: 'uint256' }] }

    await expect(checkContractInputs(config('evm', tokenAddress, [wrongParameter]), abi)).rejects.toThrow(
      'tracked.Swap: no parameter "amount". The ABI has: _from, amountUSD',
    )
  })

  it('stops when the ABI lookup fails', async () => {
    const offline = { getContractData: vi.fn(async () => Promise.reject(new Error('fetch failed'))) }

    await expect(checkContractInputs(config('evm', tokenAddress, [swap]), offline)).rejects.toThrow(
      'Could not read the ABI of tracked to check the config: fetch failed\nRun the same command again.',
    )
  })

  it('refuses an event that the ABI does not have', async () => {
    const wrongEvent = { ...transfer, name: 'Transferred' }

    await expect(checkContractInputs(config('evm', tokenAddress, [wrongEvent]), abi)).rejects.toThrow(
      'tracked: no event "Transferred". The ABI has: Approval, Mint, Swap, Transfer',
    )
  })

  it('does not read an ABI for a template with a fixed ABI', async () => {
    const erc20 = source({ contractAddress: tokenAddress, contractName: 'Token', contractEvents: [] })
    const fixed = { ...config('evm', tokenAddress, []), templates: [fixtures.erc20Transfers()] }

    await checkContractInputs(fixed, erc20)

    expect(erc20.getContractData).not.toHaveBeenCalled()
  })
})
