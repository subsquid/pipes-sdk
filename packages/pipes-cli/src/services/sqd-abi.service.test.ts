import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'

import { test as base, describe, expect, it } from 'vitest'

import { SqdAbiService, parseEvents, svmContractData } from './sqd-abi.js'
import { TypegenError } from './typegen.js'

const test = base.extend<{ projectDir: string }>({
  projectDir: async ({}, use) => {
    const projectDir = await mkdtemp(path.join(tmpdir(), 'sqd-abi-'))
    await use(projectDir)
    await rm(projectDir, { recursive: true, force: true })
  },
})

const pingEvent = {
  type: 'event',
  name: 'Ping',
  anonymous: false,
  inputs: [{ name: 'n', type: 'uint256', indexed: false }],
}

async function saveAbi(projectDir: string, address: string, abi: unknown[]) {
  await mkdir(path.join(projectDir, 'abi'), { recursive: true })
  await writeFile(path.join(projectDir, 'abi', `${address}.json`), JSON.stringify(abi))
}

describe('SQD Typegen Service', () => {
  it('should fetch the contract data', async () => {
    const contracts = ['0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2']
    const s = new SqdAbiService()
    const wethData = await s.getContractData('evm', 'ethereum-mainnet', contracts)

    expect(wethData).toEqual([
      {
        contractAddress: '0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2',
        contractEvents: [
          {
            anonymous: false,
            inputs: [
              {
                indexed: true,
                name: 'src',
                type: 'address',
              },
              {
                indexed: true,
                name: 'guy',
                type: 'address',
              },
              {
                indexed: false,
                name: 'wad',
                type: 'uint256',
              },
            ],
            name: 'Approval',
            type: 'event',
          },
          {
            anonymous: false,
            inputs: [
              {
                indexed: true,
                name: 'src',
                type: 'address',
              },
              {
                indexed: true,
                name: 'dst',
                type: 'address',
              },
              {
                indexed: false,
                name: 'wad',
                type: 'uint256',
              },
            ],
            name: 'Transfer',
            type: 'event',
          },
          {
            anonymous: false,
            inputs: [
              {
                indexed: true,
                name: 'dst',
                type: 'address',
              },
              {
                indexed: false,
                name: 'wad',
                type: 'uint256',
              },
            ],
            name: 'Deposit',
            type: 'event',
          },
          {
            anonymous: false,
            inputs: [
              {
                indexed: true,
                name: 'src',
                type: 'address',
              },
              {
                indexed: false,
                name: 'wad',
                type: 'uint256',
              },
            ],
            name: 'Withdrawal',
            type: 'event',
          },
        ],
        contractName: 'WETH9',
        abi: expect.arrayContaining([expect.objectContaining({ name: 'Deposit', type: 'event' })]),
      },
    ])
  })

  it('should resolve implementation ABI for an EIP-1967 proxy contract', async () => {
    // Aave V3 Pool proxy on ethereum-mainnet. Proxy resolution should recurse
    // into the PoolInstance implementation and return its DeFi-specific events,
    // not the proxy's bare ABI (which only exposes `Upgraded`).
    const aaveV3Proxy = '0x87870Bca3F3fD6335C3F4ce8392D69350B4fA4E2'
    const s = new SqdAbiService()
    const [aaveV3ProxyData] = await s.getContractData('evm', 'ethereum-mainnet', [aaveV3Proxy])

    expect(aaveV3ProxyData).toBeDefined()
    // The service recurses into the implementation (`sqd-abi.ts:140`), so the
    // returned `contractAddress` is the implementation — not the proxy address
    // we passed in. Asserting they differ proves the recursion ran.
    expect(aaveV3ProxyData!.contractAddress.toLowerCase()).not.toBe(aaveV3Proxy.toLowerCase())
    expect(aaveV3ProxyData!.contractAddress).toMatch(/^0x[0-9a-fA-F]{40}$/)
    expect(aaveV3ProxyData!.contractName).not.toMatch(/proxy/i)

    const eventNames = aaveV3ProxyData!.contractEvents.map((e) => e.name)
    // These are PoolInstance events — they do not exist on the proxy ABI
    // (which only has `Upgraded`), so their presence proves the proxy-resolution
    // path in SqdAbiService.fetchEvmContractData ran.
    for (const required of ['Supply', 'Borrow', 'Repay', 'LiquidationCall']) {
      expect(eventNames).toContain(required)
    }
  }, 30_000)

  it('keeps the deepest hop with events through a multi-level proxy chain', async () => {
    // USDC's chain is FiatTokenProxy (Proxy=1, only AdminChanged/Upgraded) →
    // FiatTokenV2_2 (Proxy=1, the real ERC-20 events) → SignatureChecker (a linked
    // library with no events). Both earlier hops report Proxy=1, so the walk must
    // land on FiatTokenV2_2's events rather than the proxy shell or the library.
    const usdc = '0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48'
    const s = new SqdAbiService()
    const [usdcData] = await s.getContractData('evm', 'ethereum-mainnet', [usdc])

    expect(usdcData).toBeDefined()
    const eventNames = usdcData!.contractEvents.map((e) => e.name)
    for (const required of ['Transfer', 'Approval', 'Mint', 'Burn']) {
      expect(eventNames).toContain(required)
    }
    // Not the bare proxy shell (AdminChanged/Upgraded only) and not the empty library.
    expect(usdcData!.contractName).not.toMatch(/proxy/i)
    expect(eventNames.length).toBeGreaterThan(2)
  }, 30_000)

  // Typegen by address reads the proxy ABI, which has only AdminChanged and Upgraded.
  test('generates the types of a proxy from the ABI of its implementation', async ({ projectDir }) => {
    const usdc = '0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48'

    await new SqdAbiService().generateTypes('evm', 'ethereum-mainnet', projectDir, [usdc])

    const types = await readFile(path.join(projectDir, 'src/contracts', `${usdc}.ts`), 'utf8')
    expect(types).toContain('Transfer: event(')
    expect(types).toContain('Approval: event(')
  }, 120_000)

  // Typegen by address would pass for a proxy with only the proxy events, so a failed lookup is a failure.
  test('reports a failed ABI lookup, and does not generate types by address', async ({ projectDir }) => {
    const unverified = '0x000000000000000000000000000000000000dead'

    const error = await new SqdAbiService()
      .generateTypes('evm', 'ethereum-mainnet', projectDir, [unverified])
      .catch((e: unknown) => e)

    expect(error).toBeInstanceOf(TypegenError)
    expect((error as TypegenError).failures[0]?.cause).toMatch(/^Could not read the ABI: /)
    expect((error as TypegenError).failures[0]?.command).toBe(
      `npx --yes @subsquid/evm-typegen@^4 src/contracts/ abi/${unverified}.json`,
    )
    await expect(readFile(path.join(projectDir, 'src/contracts', `${unverified}.ts`))).rejects.toThrow('ENOENT')
  }, 60_000)

  test('generates the types from an ABI file that the user saved, when the lookup fails', async ({ projectDir }) => {
    const unverified = '0x000000000000000000000000000000000000dead'
    await saveAbi(projectDir, unverified, [pingEvent])

    await new SqdAbiService().generateTypes('evm', 'ethereum-mainnet', projectDir, [unverified])

    const types = await readFile(path.join(projectDir, 'src/contracts', `${unverified}.ts`), 'utf8')
    expect(types).toContain('Ping: event(')
  }, 120_000)

  test('keeps an ABI file that the user edited', async ({ projectDir }) => {
    const usdc = '0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48'
    await saveAbi(projectDir, usdc, [pingEvent])

    await new SqdAbiService().generateTypes('evm', 'ethereum-mainnet', projectDir, [usdc])

    const types = await readFile(path.join(projectDir, 'src/contracts', `${usdc}.ts`), 'utf8')
    expect(types).toContain('Ping: event(')
    expect(types).not.toContain('Transfer: event(')
  }, 120_000)
})

describe('parseEvents', () => {
  it('names an unnamed input as evm-typegen decodes it: _<index>', () => {
    const abi = [
      {
        type: 'event',
        name: 'Paid',
        inputs: [
          { name: '', type: 'address', indexed: true },
          { name: 'amount', type: 'uint256' },
          { name: '', type: 'uint256' },
        ],
      },
    ]

    const names = parseEvents(abi)[0]!.inputs.map(({ name }) => name)

    expect(names).toEqual(['_0', 'amount', '_2'])
  })
})

describe('svmContractData', () => {
  // fetchIdl gives no IDL for a program such as Raydium AMM v4. The message must say that, not the internal TypeError.
  it.each([null, undefined])('says that the program has no IDL on chain when the IDL is %s', (idl) => {
    expect(() => svmContractData('675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8', idl)).toThrow(
      'The program 675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8 has no Anchor IDL on chain.',
    )
  })
})
