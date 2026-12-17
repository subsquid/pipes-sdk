import type { NetworkType, Target } from '~/types/init.js'

import pipesPackage from '../../../../../../../pipes/package.json' with { type: 'json' }

const baseDependencies: Record<string, string> = {
  // Exact, and the SDK version of this workspace: the release of the CLI requires it on npm
  '@subsquid/pipes': pipesPackage.version,
  dotenv: '^18.0.10',
  zod: '^4.3.4',
}

const networkDependencies: Record<NetworkType, Record<string, string>> = {
  evm: {
    '@subsquid/evm-codec': '0.3.0',
    '@subsquid/evm-abi': '0.3.1',
  },
  svm: {
    '@subsquid/borsh': '^0.3.0',
  },
}

// The optional peerDependencies of @subsquid/pipes that the `{ type: 'rpc' }` source requires
const rpcFallbackDependencies: Record<string, string> = {
  '@subsquid/evm-rpc': pipesPackage.peerDependencies['@subsquid/evm-rpc'],
  '@subsquid/evm-normalization': pipesPackage.peerDependencies['@subsquid/evm-normalization'],
  '@subsquid/rpc-client': pipesPackage.peerDependencies['@subsquid/rpc-client'],
  '@subsquid/http-client': pipesPackage.peerDependencies['@subsquid/http-client'],
}

const baseDevDependencies: Record<string, string> = {
  typescript: '^5.9.2',
  // Exact: biome.json follows the schema of this version.
  '@biomejs/biome': '2.6.10',
  tsx: '^4.20.6',
  tsup: '^8.5.0',
  '@types/node': '^22.14.1',
}

const targetDependencies: Record<Target, Record<string, string>> = {
  clickhouse: {
    '@clickhouse/client': '^1.25.0',
  },
  postgresql: {
    'drizzle-kit': '^0.31.11',
    'drizzle-orm': '^0.45.4',
    pg: '^8.23.1',
  },
}

export function renderDependencies(
  target: Target,
  networkType: NetworkType,
  options: { rpcFallback?: boolean; templateDependencies?: Record<string, string> } = {},
): {
  dependencies: Record<string, string>
  devDependencies: Record<string, string>
} {
  const dependencies = {
    ...baseDependencies,
    ...networkDependencies[networkType],
    ...targetDependencies[target],
    ...(options.rpcFallback ? rpcFallbackDependencies : {}),
    ...options.templateDependencies,
  }
  const devDependencies = { ...baseDevDependencies }

  return {
    dependencies,
    devDependencies,
  }
}
