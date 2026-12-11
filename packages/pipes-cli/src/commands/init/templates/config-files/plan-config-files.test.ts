import { describe, expect, it } from 'vitest'

import type { Config, NetworkType, PackageManager, Target } from '~/types/init.js'

import pipesPackage from '../../../../../../pipes/package.json' with { type: 'json' }
import { erc20TransfersTemplate } from '../pipes/evm/erc20-transfers/template.config.js'
import { uniswapV3SwapsTemplate } from '../pipes/evm/uniswap-v3-swaps/template.config.js'
import { planConfigFiles } from './plan-config-files.js'

function makeConfig(overrides: Partial<Config<NetworkType>> = {}): Config<NetworkType> {
  return {
    projectFolder: '/tmp/proj',
    networkType: 'evm',
    defaultNetwork: 'ethereum-mainnet',
    templates: [],
    target: 'clickhouse',
    packageManager: 'pnpm',
    ...overrides,
  }
}

type Slice = {
  packageManager: PackageManager
  target: Target
  networkType: NetworkType
}

const slices: Slice[] = [
  { packageManager: 'pnpm', target: 'clickhouse', networkType: 'evm' },
  { packageManager: 'pnpm', target: 'postgresql', networkType: 'evm' },
  { packageManager: 'npm', target: 'clickhouse', networkType: 'evm' },
  { packageManager: 'pnpm', target: 'clickhouse', networkType: 'svm' },
]

const basePaths = [
  'biome.json',
  'tsconfig.json',
  '.gitignore',
  'AGENTS.md',
  'package.json',
  'Dockerfile',
  '.dockerignore',
  'docker-compose.yml',
  'README.md',
  'src/utils/index.ts',
]

function expectedPaths(packageManager: PackageManager): string[] {
  if (packageManager !== 'pnpm') return basePaths
  return [...basePaths.slice(0, 4), 'pnpm-workspace.yaml', ...basePaths.slice(4)]
}

describe('planConfigFiles', () => {
  describe.each(slices)('$packageManager + $target + $networkType', ({ packageManager, target, networkType }) => {
    const specs = planConfigFiles(makeConfig({ packageManager, target, networkType }), 'proj')
    const paths = specs.map((s) => s.path)

    it('returns the expected ordered list of file paths', () => {
      expect(paths).toEqual(expectedPaths(packageManager))
    })

    it('includes pnpm-workspace.yaml iff packageManager is pnpm', () => {
      if (packageManager === 'pnpm') {
        expect(paths).toContain('pnpm-workspace.yaml')
      } else {
        expect(paths).not.toContain('pnpm-workspace.yaml')
      }
    })

    it('does not include drizzle.config.ts', () => {
      expect(paths).not.toContain('drizzle.config.ts')
    })

    it('does not include .env', () => {
      expect(paths).not.toContain('.env')
    })
  })

  describe('package.json snapshots per (packageManager, target)', () => {
    const pairs: Array<{ packageManager: PackageManager; target: Target }> = [
      { packageManager: 'pnpm', target: 'clickhouse' },
      { packageManager: 'npm', target: 'clickhouse' },
      { packageManager: 'pnpm', target: 'postgresql' },
    ]

    it.each(pairs)('matches snapshot for $packageManager + $target', ({ packageManager, target }) => {
      const specs = planConfigFiles(makeConfig({ packageManager, target }), 'proj')
      const pkg = specs.find((s) => s.path === 'package.json')!
      // The SDK version changes with each release of the SDK
      const contents = pkg.contents.replaceAll(pipesPackage.version, '<sdk version>')

      expect(contents).toMatchSnapshot()
    })
  })

  describe('src/utils/index.ts snapshots per (networkType, target)', () => {
    const pairs: Array<{ networkType: NetworkType; target: Target }> = [
      { networkType: 'evm', target: 'clickhouse' },
      { networkType: 'evm', target: 'postgresql' },
      { networkType: 'svm', target: 'clickhouse' },
    ]

    it.each(pairs)('matches snapshot for $networkType + $target', ({ networkType, target }) => {
      const specs = planConfigFiles(makeConfig({ networkType, target }), 'proj')
      const utils = specs.find((s) => s.path === 'src/utils/index.ts')!
      expect(utils.contents).toMatchSnapshot()
    })
  })

  it('package.json contains postgres drizzle scripts when target is postgresql', () => {
    const specs = planConfigFiles(makeConfig({ target: 'postgresql' }), 'proj')
    const pkg = specs.find((s) => s.path === 'package.json')!
    expect(pkg.contents).toContain('"db:migrate": "drizzle-kit migrate"')
  })

  it('package.json omits postgres drizzle scripts when target is clickhouse', () => {
    const specs = planConfigFiles(makeConfig({ target: 'clickhouse' }), 'proj')
    const pkg = specs.find((s) => s.path === 'package.json')!
    expect(pkg.contents).not.toContain('"db:migrate": "drizzle-kit migrate"')
  })

  describe('rpcFallback', () => {
    const rpcPeers = [
      '@subsquid/evm-rpc',
      '@subsquid/evm-normalization',
      '@subsquid/rpc-client',
      '@subsquid/http-client',
    ]

    const contentsOf = (specs: ReturnType<typeof planConfigFiles>, path: string) =>
      specs.find((s) => s.path === path)!.contents

    it('package.json gains the optional RPC peers of @subsquid/pipes when on, none when off', () => {
      const on = planConfigFiles(makeConfig({ rpcFallback: true }), 'proj')
      const off = planConfigFiles(makeConfig(), 'proj')
      for (const peer of rpcPeers) {
        expect(contentsOf(on, 'package.json')).toContain(`"${peer}"`)
        expect(contentsOf(off, 'package.json')).not.toContain(`"${peer}"`)
      }
    })

    it('README documents the fallback and RPC_URL only when on', () => {
      expect(contentsOf(planConfigFiles(makeConfig({ rpcFallback: true }), 'proj'), 'README.md')).toContain('RPC_URL')
      expect(contentsOf(planConfigFiles(makeConfig(), 'proj'), 'README.md')).not.toContain('RPC_URL')
    })

    it('docker-compose passes RPC_URL through to the indexer container only when on', () => {
      const composeOn = contentsOf(planConfigFiles(makeConfig({ rpcFallback: true }), 'proj'), 'docker-compose.yml')
      expect(composeOn).toContain('RPC_URL: ${RPC_URL:-}')
      expect(contentsOf(planConfigFiles(makeConfig(), 'proj'), 'docker-compose.yml')).not.toContain('RPC_URL')
    })
  })

  describe('template dependencies', () => {
    const packageJsonOf = (templates: Config<NetworkType>['templates']) => {
      const specs = planConfigFiles(makeConfig({ target: 'postgresql', templates }), 'proj')

      return JSON.parse(specs.find((s) => s.path === 'package.json')!.contents)
    }

    it('adds better-sqlite3 for a template that uses the factory store', () => {
      const pkg = packageJsonOf([{ template: uniswapV3SwapsTemplate, params: uniswapV3SwapsTemplate.defaultParams }])

      expect(pkg.dependencies['better-sqlite3']).toBe('^13.2.0')
    })

    it('does not add better-sqlite3 for a template without a factory', () => {
      const pkg = packageJsonOf([{ template: erc20TransfersTemplate, params: erc20TransfersTemplate.defaultParams }])

      expect(pkg.dependencies['better-sqlite3']).toBeUndefined()
    })
  })

  describe('data directory', () => {
    const factoryTemplates = [{ template: uniswapV3SwapsTemplate, params: uniswapV3SwapsTemplate.defaultParams }]
    const plainTemplates = [{ template: erc20TransfersTemplate, params: erc20TransfersTemplate.defaultParams }]

    const contentsOf = (specs: ReturnType<typeof planConfigFiles>, path: string) =>
      specs.find((s) => s.path === path)?.contents

    it.each(['clickhouse', 'postgresql'] as const)(
      'keeps the factory store on a named volume and in git for %s',
      (target) => {
        const specs = planConfigFiles(makeConfig({ target, templates: factoryTemplates }), 'proj')
        const compose = contentsOf(specs, 'docker-compose.yml')

        expect(contentsOf(specs, 'data/.gitkeep')).toBe('')
        expect(compose).toContain('    volumes:\n      - pipe-data:/app/data\n')
        expect(compose).toMatch(/\nvolumes:\n {2}[\w-]+-data:\n {2}pipe-data:\n$/)
      },
    )

    it('adds no data directory and no volume for a template without a factory', () => {
      const specs = planConfigFiles(makeConfig({ templates: plainTemplates }), 'proj')

      expect(contentsOf(specs, 'data/.gitkeep')).toBeUndefined()
      expect(contentsOf(specs, 'docker-compose.yml')).not.toContain('pipe-data')
    })

    it('ignores the SQLite files and their WAL files in git', () => {
      const gitignore = contentsOf(planConfigFiles(makeConfig(), 'proj'), '.gitignore')

      expect(gitignore).toContain('\n*.sqlite*\n')
    })
  })

  describe('docker-compose.yml', () => {
    const composeOf = (overrides: Partial<Config<NetworkType>> = {}, projectName = 'proj') =>
      planConfigFiles(makeConfig(overrides), projectName).find((s) => s.path === 'docker-compose.yml')!.contents

    it('names the pipe service "pipe", also for a project folder with the name of the database service', () => {
      const compose = composeOf({ target: 'clickhouse' }, 'clickhouse')
      const services = compose.match(/^ {2}[\w-]+:$/gm)

      expect(services).toEqual(['  pipe:', '  clickhouse:', '  clickhouse-data:'])
    })

    // A pipe that completes its range exits with 0, and a fatal error must not restart forever.
    it('restarts the pipe only after a failure, a limited number of times', () => {
      expect(composeOf()).toContain('    restart: on-failure:5\n')
    })

    // The SDK stops within its 30 s shutdown timeout; Docker kills the container after the grace period.
    it('gives the pipe more time to stop than the shutdown timeout of the SDK', () => {
      expect(composeOf()).toContain('    stop_grace_period: 40s\n')
    })

    it('passes PORTAL_API_KEY through to the pipe', () => {
      expect(composeOf()).toContain('      PORTAL_API_KEY: ${PORTAL_API_KEY:-}\n')
    })

    it.each([
      { target: 'clickhouse' as const, volume: 'clickhouse-data:/var/lib/clickhouse', port: '8123' },
      { target: 'postgresql' as const, volume: 'postgres-data:/var/lib/postgresql', port: '5432' },
    ])('keeps the $target data on a named volume and publishes it on localhost only', ({ target, volume, port }) => {
      const compose = composeOf({ target })

      expect(compose).toContain(`      - ${volume}\n`)
      expect(compose).toContain(`      - "127.0.0.1:${port}:${port}"\n`)
    })

    it('pins the major version of Postgres, because the data folder layout changes between majors', () => {
      expect(composeOf({ target: 'postgresql' })).toContain('    image: postgres:18\n')
    })
  })

  describe('README.md', () => {
    const readmeOf = (overrides: Partial<Config<NetworkType>> = {}) =>
      planConfigFiles(makeConfig(overrides), 'proj').find((s) => s.path === 'README.md')!.contents

    it('describes a schema change and warns against db:push for postgresql only', () => {
      expect(readmeOf({ target: 'postgresql' })).toContain('## Changing the schema')
      expect(readmeOf({ target: 'postgresql' })).toContain('Do not use `db:push`')
      expect(readmeOf({ target: 'clickhouse' })).not.toContain('db:push')
    })

    it('uses the Solana stream and the Solana docs for a Solana project', () => {
      const readme = readmeOf({ networkType: 'svm' })

      expect(readme).toContain('solanaPortalStream')
      expect(readme).not.toMatch(/evm/i)
    })

    // A regenerated compose file names the pipe service `pipe`, so the container of the old service name is an orphan
    it('removes the orphan containers when it starts the pipe', () => {
      expect(readmeOf()).toContain('docker compose --profile with-pipeline up -d --remove-orphans')
    })

    it('does not tell the user to build an image that compose does not use', () => {
      expect(readmeOf()).not.toContain('docker build')
    })
  })

  describe('AGENTS.md', () => {
    const agentsOf = (overrides: Partial<Config<NetworkType>> = {}) =>
      planConfigFiles(makeConfig(overrides), 'proj').find((s) => s.path === 'AGENTS.md')!.contents
    const docLinks = (text: string) => text.match(/https:\/\/docs\.sqd\.dev\/\S+/g) ?? []

    it('gives only Solana docs and code to a Solana project', () => {
      const agents = agentsOf({ networkType: 'svm' })

      expect(agents).toContain('solanaPortalStream')
      expect(agents).not.toMatch(/evm/i)
    })

    // The `evm.autogenerated` pages of the docs moved, and some of them return 404.
    it.each(['evm', 'svm'] as const)('links only to the current %s docs pages', (networkType) => {
      for (const link of docLinks(agentsOf({ networkType }))) {
        expect(link).not.toContain('autogenerated')
      }
    })

    it('warns against db:push for postgresql only', () => {
      expect(agentsOf({ target: 'postgresql' })).toContain('Do not run `db:push`')
      expect(agentsOf({ target: 'clickhouse' })).not.toContain('db:push')
    })
  })

  it('pins Biome to the version of the biome.json schema', () => {
    const specs = planConfigFiles(makeConfig(), 'proj')
    const biome = JSON.parse(specs.find((s) => s.path === 'biome.json')!.contents)
    const pkg = JSON.parse(specs.find((s) => s.path === 'package.json')!.contents)

    expect(biome.$schema).toBe(`https://biomejs.dev/schemas/${pkg.devDependencies['@biomejs/biome']}/schema.json`)
  })

  it('pins @subsquid/pipes to one version, because a later beta can break the generated code', () => {
    const specs = planConfigFiles(makeConfig(), 'proj')
    const pkg = JSON.parse(specs.find((s) => s.path === 'package.json')!.contents)

    expect(pkg.dependencies['@subsquid/pipes']).toMatch(/^\d+\.\d+\.\d+(-[\w.]+)?$/)
  })

  it('keeps dependencies, build output, local state and secrets out of the Docker build context', () => {
    const dockerignore = planConfigFiles(makeConfig(), 'proj').find((s) => s.path === '.dockerignore')!.contents

    expect(dockerignore.split('\n')).toEqual(expect.arrayContaining(['node_modules', 'dist', 'data', '.env']))
  })
})
