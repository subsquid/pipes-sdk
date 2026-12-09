import type { NetworkType } from '~/types/init.js'

import { getTemplate } from './registry.js'
import type { ConfiguredTemplate } from './template.js'

export function configured<N extends NetworkType>(
  networkType: N,
  templateId: string,
  params: any,
): ConfiguredTemplate<N, any> {
  const template = getTemplate(networkType, templateId)
  if (!template) {
    throw new Error(`Fixture: template ${networkType}/${templateId} not found in registry`)
  }
  return { template, params }
}

export const fixtures = {
  erc20Transfers: (
    overrides: Partial<{ deployments: Array<{ address: string; range: { from: string; to?: string } }> }> = {},
  ) =>
    configured('evm', 'erc20Transfers', {
      deployments: overrides.deployments ?? [
        { address: '0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2', range: { from: '12,369,621' } },
      ],
    }),

  uniswapV3Swaps: (overrides: Partial<{ factoryAddress: string; range: { from: string; to?: string } }> = {}) =>
    configured('evm', 'uniswapV3Swaps', {
      factoryAddress: overrides.factoryAddress ?? '0x1f98431c8ad98523631ae4a59f267346ea31f984',
      range: overrides.range ?? { from: '12,369,621' },
    }),

  evmCustom: (contracts: any[]) => configured('evm', 'custom', { contracts }),

  svmCustom: (contracts: any[]) => configured('svm', 'custom', { contracts }),

  tokenBalances: (overrides: Partial<{ range: { from: string; to?: string } }> = {}) =>
    configured('svm', 'tokenBalances', { range: overrides.range ?? { from: '372,195,730' } }),
}

export const wethContract = {
  contractName: 'WETH9',
  contractEvents: [
    {
      name: 'Approval',
      type: 'event',
      inputs: [
        { name: 'src', type: 'address' },
        { name: 'guy', type: 'address' },
        { name: 'wad', type: 'uint256' },
      ],
    },
    {
      name: 'Transfer',
      type: 'event',
      inputs: [
        { name: 'src', type: 'address' },
        { name: 'dst', type: 'address' },
        { name: 'wad', type: 'uint256' },
      ],
    },
  ],
  deployments: [{ address: '0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2', range: { from: 'latest' } }],
}

export const overloadedApprovalContract = {
  contractName: 'OverloadedToken',
  contractEvents: [
    {
      name: 'Transfer',
      type: 'event',
      inputs: [
        { name: 'from', type: 'address' },
        { name: 'to', type: 'address' },
        { name: 'value', type: 'uint256' },
      ],
    },
    {
      name: 'Approval',
      type: 'event',
      inputs: [
        { name: 'owner', type: 'address' },
        { name: 'spender', type: 'address' },
        { name: 'value', type: 'uint256' },
      ],
    },
    {
      name: 'Approval',
      type: 'event',
      inputs: [
        { name: 'owner', type: 'address' },
        { name: 'spender', type: 'address' },
        { name: 'value', type: 'uint256' },
        { name: 'deadline', type: 'uint256' },
      ],
    },
  ],
  deployments: [{ address: '0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2', range: { from: 'latest' } }],
}

export const seaportContract = {
  contractName: 'Seaport',
  contractEvents: [
    {
      name: 'OrderFulfilled',
      type: 'event',
      inputs: [
        { name: 'orderHash', type: 'bytes32' },
        { name: 'offerer', type: 'address' },
        { name: 'zone', type: 'address' },
        { name: 'recipient', type: 'address' },
        {
          name: 'offer',
          type: 'tuple[]',
          components: [
            { name: 'itemType', type: 'uint8' },
            { name: 'token', type: 'address' },
            { name: 'identifier', type: 'uint256' },
            { name: 'amount', type: 'uint256' },
          ],
        },
        {
          name: 'consideration',
          type: 'tuple[]',
          components: [
            { name: 'itemType', type: 'uint8' },
            { name: 'token', type: 'address' },
            { name: 'identifier', type: 'uint256' },
            { name: 'amount', type: 'uint256' },
            { name: 'recipient', type: 'address' },
          ],
        },
      ],
    },
  ],
  deployments: [{ address: '0x00000000000001ad428e4906aE43D8F9852d0dD6', range: { from: 'latest' } }],
}

export const whirlpoolContract = {
  contractName: 'whirpool',
  contractEvents: [
    {
      name: 'Swap',
      type: 'event',
      inputs: [
        { name: 'amount0', type: 'i128' },
        { name: 'amount1', type: 'i128' },
        { name: 'sqrt_price_x96', type: 'i128' },
      ],
    },
  ],
  deployments: [{ address: '0x0000000000000000000000000000000000000000', range: { from: 'latest' } }],
}
