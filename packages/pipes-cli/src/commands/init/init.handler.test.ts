import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { mkdtemp, readFile, readdir, rm, stat } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'

import { afterEach, test as base, beforeEach, describe, expect, it, onTestFinished, vi } from 'vitest'

import { SqdAbiService } from '~/services/sqd-abi.js'
import { TypegenError } from '~/services/typegen.js'
import { Config } from '~/types/init.js'

import { ContractMismatchError } from './config/check-contract-inputs.js'
import { NestedProjectError } from './init.errors.js'
import { InitHandler } from './init.handler.js'
import { InitPipelineError } from './pipeline/index.js'
import { getTemplate } from './templates/registry.js'

const runIntegration = process.env['RUN_INTEGRATION'] === '1'
const describeIntegration = runIntegration ? describe : describe.skip

async function exists(p: string) {
  try {
    await stat(p)
    return true
  } catch {
    return false
  }
}

async function isDir(p: string) {
  const st = await stat(p)
  return st.isDirectory()
}

async function isDirEmpty(p: string) {
  const files = await readdir(p)
  return files.length === 0
}

async function isFile(p: string) {
  const st = await stat(p)
  return st.isFile()
}

function fileContent(p: string) {
  return readFile(p, 'utf8')
}

function configuredErc20(range: { from: string; to?: string } = { from: '12,369,621' }) {
  const template = getTemplate('evm', 'erc20Transfers')!
  return {
    template,
    params: {
      deployments: [{ address: '0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2', range }],
    },
  }
}

function configuredUniswap() {
  const template = getTemplate('evm', 'uniswapV3Swaps')!
  return {
    template,
    params: {
      factoryAddress: '0x1f98431c8ad98523631ae4a59f267346ea31f984',
      range: { from: '12,369,621' },
    },
  }
}

function configuredCustomWeth() {
  const template = getTemplate('evm', 'custom')!
  return {
    template,
    params: {
      contracts: [
        {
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
        },
      ],
    },
  }
}

const withTmp = base.extend<{ tmpRoot: string }>({
  tmpRoot: async ({}, use) => {
    const dir = mkdtempSync(path.join(tmpdir(), 'init-from-file-'))
    await use(dir)
    rmSync(dir, { recursive: true, force: true })
  },
})

describe('InitHandler.fromFile', () => {
  withTmp('refuses the saved config of a project when it runs inside that project', async ({ tmpRoot }) => {
    const projectDir = path.join(tmpRoot, 'clickhouse')
    mkdirSync(projectDir)
    const configPath = path.join(projectDir, 'pipes.config.json')
    writeFileSync(
      path.join(projectDir, 'package.json'),
      JSON.stringify({ dependencies: { '@subsquid/pipes': '1.0.0' } }),
    )
    const savedConfig = {
      projectFolder: './clickhouse',
      networkType: 'evm',
      defaultNetwork: 'ethereum-mainnet',
      packageManager: 'pnpm',
      target: 'clickhouse',
      templates: [{ templateId: 'erc20Transfers' }],
    }
    writeFileSync(configPath, JSON.stringify(savedConfig))
    const cwd = vi.spyOn(process, 'cwd').mockReturnValue(projectDir)
    onTestFinished(() => cwd.mockRestore())

    const error = await InitHandler.fromFile(configPath).catch((e: unknown) => e)

    expect(error).toBeInstanceOf(NestedProjectError)
    expect((error as Error).message).toContain('  cd .. && pipes init --config clickhouse/pipes.config.json --force')
  })

  withTmp('quotes a path with a space in the suggested command', async ({ tmpRoot }) => {
    const projectDir = path.join(tmpRoot, 'my pipe')
    mkdirSync(projectDir)
    writeFileSync(
      path.join(projectDir, 'package.json'),
      JSON.stringify({ dependencies: { '@subsquid/pipes': '1.0.0' } }),
    )
    const configPath = path.join(projectDir, 'pipes.config.json')
    const savedConfig = {
      projectFolder: './my pipe',
      networkType: 'evm',
      defaultNetwork: 'ethereum-mainnet',
      packageManager: 'pnpm',
      target: 'clickhouse',
      templates: [{ templateId: 'erc20Transfers' }],
    }
    writeFileSync(configPath, JSON.stringify(savedConfig))
    const cwd = vi.spyOn(process, 'cwd').mockReturnValue(projectDir)
    onTestFinished(() => cwd.mockRestore())

    const error = await InitHandler.fromFile(configPath).catch((e: unknown) => e)

    expect((error as Error).message).toContain("  cd .. && pipes init --config 'my pipe/pipes.config.json' --force")
  })

  // From another folder, the target is not inside the project
  // A folder name that starts with '..' is not the parent folder
  withTmp('refuses a run inside a project in a folder named ..scratch', async ({ tmpRoot }) => {
    const projectDir = path.join(tmpRoot, '..scratch', 'demo')
    mkdirSync(projectDir, { recursive: true })
    writeFileSync(
      path.join(projectDir, 'package.json'),
      JSON.stringify({ dependencies: { '@subsquid/pipes': '1.0.0' } }),
    )
    const configPath = path.join(projectDir, 'pipes.config.json')
    const savedConfig = {
      projectFolder: './..scratch/demo',
      networkType: 'evm',
      defaultNetwork: 'ethereum-mainnet',
      packageManager: 'pnpm',
      target: 'clickhouse',
      templates: [{ templateId: 'erc20Transfers' }],
    }
    writeFileSync(configPath, JSON.stringify(savedConfig))
    const cwd = vi.spyOn(process, 'cwd').mockReturnValue(projectDir)
    onTestFinished(() => cwd.mockRestore())

    await expect(InitHandler.fromFile(configPath)).rejects.toBeInstanceOf(NestedProjectError)
  })

  describe('a config with no pipeId, for a folder with a pipes project', () => {
    const config = {
      projectFolder: './demo',
      networkType: 'evm',
      defaultNetwork: 'ethereum-mainnet',
      packageManager: 'pnpm',
      target: 'clickhouse',
      templates: [{ templateId: 'erc20Transfers' }],
    }

    function saveProject(tmpRoot: string, savedConfig: string): void {
      mkdirSync(path.join(tmpRoot, 'demo'))
      writeFileSync(path.join(tmpRoot, 'demo', 'pipes.config.json'), savedConfig)
      const cwd = vi.spyOn(process, 'cwd').mockReturnValue(tmpRoot)
      onTestFinished(() => cwd.mockRestore())
    }

    // A new id would leave the cursor of the target behind, and the pipe would index again into the same tables
    withTmp('stops and names the saved pipe id', async ({ tmpRoot }) => {
      saveProject(tmpRoot, JSON.stringify({ ...config, pipeId: 'saved-id' }))

      await expect(InitHandler.fromJson(JSON.stringify(config))).rejects.toThrow(
        'To keep its saved cursor, set "pipeId": "saved-id".',
      )
    })

    withTmp('points to src/index.ts when the saved config cannot be read', async ({ tmpRoot }) => {
      saveProject(tmpRoot, '{"projectFolder": "./de')

      await expect(InitHandler.fromJson(JSON.stringify(config))).rejects.toThrow(
        'To keep its saved cursor, set "pipeId" to the id in src/index.ts of the project.',
      )
    })

    withTmp('accepts a config that sets the pipeId', async ({ tmpRoot }) => {
      saveProject(tmpRoot, JSON.stringify({ ...config, pipeId: 'saved-id' }))

      await expect(InitHandler.fromJson(JSON.stringify({ ...config, pipeId: 'new-id' }))).resolves.toBeInstanceOf(
        InitHandler,
      )
    })
  })

  withTmp('accepts a saved config that runs from a sibling folder', async ({ tmpRoot }) => {
    const projectDir = path.join(tmpRoot, 'demo')
    const sibling = path.join(tmpRoot, 'sibling')
    mkdirSync(projectDir)
    mkdirSync(sibling)
    writeFileSync(
      path.join(projectDir, 'package.json'),
      JSON.stringify({ dependencies: { '@subsquid/pipes': '1.0.0' } }),
    )
    const configPath = path.join(projectDir, 'pipes.config.json')
    const savedConfig = {
      projectFolder: './demo',
      networkType: 'evm',
      defaultNetwork: 'ethereum-mainnet',
      packageManager: 'pnpm',
      target: 'clickhouse',
      templates: [{ templateId: 'erc20Transfers' }],
    }
    writeFileSync(configPath, JSON.stringify(savedConfig))
    const cwd = vi.spyOn(process, 'cwd').mockReturnValue(sibling)
    onTestFinished(() => cwd.mockRestore())

    await expect(InitHandler.fromFile(configPath)).resolves.toBeInstanceOf(InitHandler)
  })

  // A new config in a Node project with the name of its projectFolder is not a saved config
  withTmp('accepts a new config in a Node project that does not use the SDK', async ({ tmpRoot }) => {
    const repo = path.join(tmpRoot, 'demo')
    mkdirSync(repo)
    writeFileSync(path.join(repo, 'package.json'), JSON.stringify({ dependencies: { express: '5.0.0' } }))
    const configPath = path.join(repo, 'pipes.config.json')
    const newConfig = {
      projectFolder: './demo',
      networkType: 'evm',
      defaultNetwork: 'ethereum-mainnet',
      packageManager: 'pnpm',
      target: 'clickhouse',
      templates: [{ templateId: 'erc20Transfers' }],
    }
    writeFileSync(configPath, JSON.stringify(newConfig))
    const cwd = vi.spyOn(process, 'cwd').mockReturnValue(repo)
    onTestFinished(() => cwd.mockRestore())

    await expect(InitHandler.fromFile(configPath)).resolves.toBeInstanceOf(InitHandler)
  })

  // A new config can have the name of a saved config
  withTmp('accepts a new config named pipes.config.json in the folder that init runs in', async ({ tmpRoot }) => {
    const configPath = path.join(tmpRoot, 'pipes.config.json')
    const newConfig = {
      projectFolder: 'my-pipe',
      networkType: 'evm',
      defaultNetwork: 'ethereum-mainnet',
      packageManager: 'pnpm',
      target: 'clickhouse',
      templates: [{ templateId: 'erc20Transfers' }],
    }
    writeFileSync(configPath, JSON.stringify(newConfig))
    const cwd = vi.spyOn(process, 'cwd').mockReturnValue(tmpRoot)
    onTestFinished(() => cwd.mockRestore())

    await expect(InitHandler.fromFile(configPath)).resolves.toBeInstanceOf(InitHandler)
  })
})

describe('InitHandler.fromJson', () => {
  const cases = {
    svm: {
      network: 'solana-mainnet',
      address: 'whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc',
      member: { name: 'swap', type: 'event', inputs: [{ name: 'amount', type: 'u64' }] },
      wrongInput: { name: 'amountIn', type: 'u64' },
    },
    evm: {
      network: 'ethereum-mainnet',
      address: '0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2',
      member: { name: 'Transfer', type: 'event', inputs: [{ name: 'value', type: 'uint256' }] },
      wrongInput: { name: 'amount', type: 'uint256' },
    },
  }

  function customJson(networkType: keyof typeof cases, inputs: { name: string; type: string }[]) {
    const { network, address, member } = cases[networkType]

    return JSON.stringify({
      projectFolder: 'tracked-contract',
      networkType,
      defaultNetwork: network,
      packageManager: 'pnpm',
      target: 'clickhouse',
      templates: [
        {
          templateId: 'custom',
          params: {
            contracts: [
              {
                contractName: 'tracked',
                contractEvents: [{ ...member, inputs }],
                deployments: [{ address, range: { from: '0' } }],
              },
            ],
          },
        },
      ],
    })
  }

  function stubContractData(networkType: keyof typeof cases) {
    const { address, member } = cases[networkType]
    const spy = vi
      .spyOn(SqdAbiService.prototype, 'getContractData')
      .mockResolvedValue([{ contractAddress: address, contractName: 'tracked', contractEvents: [member] }])
    onTestFinished(() => spy.mockRestore())
  }

  describe.each(['svm', 'evm'] as const)('%s', (networkType) => {
    it('accepts a config with the names of the ABI or IDL', async () => {
      stubContractData(networkType)

      const json = customJson(networkType, cases[networkType].member.inputs)

      await expect(InitHandler.fromJson(json)).resolves.toBeInstanceOf(InitHandler)
    })

    it('refuses a config with a name that the ABI or IDL does not have', async () => {
      stubContractData(networkType)

      const json = customJson(networkType, [cases[networkType].wrongInput])

      await expect(InitHandler.fromJson(json)).rejects.toThrow(ContractMismatchError)
    })
  })
})

describeIntegration('InitHandler', () => {
  const PROJECT_NAME = 'my-project'
  let tmpRoot: string
  let projectDir: string

  beforeEach(async () => {
    tmpRoot = await mkdtemp(path.join(tmpdir(), 'my-cli-'))
    projectDir = path.join(tmpRoot, PROJECT_NAME)
  })

  afterEach(async () => {
    await rm(tmpRoot, { recursive: true, force: true })
  })

  it('creates expected base folder structure', async () => {
    const config: Config<'evm'> = {
      projectFolder: projectDir,
      networkType: 'evm',
      defaultNetwork: 'ethereum-mainnet',
      templates: [configuredErc20()],
      target: 'clickhouse',
      packageManager: 'pnpm',
    }

    await new InitHandler(config).handle()

    await expect(exists(projectDir)).resolves.toBe(true)
    await expect(isDir(projectDir)).resolves.toBe(true)
    await expect(isDir(path.join(projectDir, 'src'))).resolves.toBe(true)
    await expect(isDir(path.join(projectDir, 'node_modules'))).resolves.toBe(true)
  })

  it('creates project base files', async () => {
    const config: Config<'evm'> = {
      projectFolder: projectDir,
      networkType: 'evm',
      defaultNetwork: 'ethereum-mainnet',
      templates: [configuredErc20()],
      target: 'clickhouse',
      packageManager: 'pnpm',
    }

    await new InitHandler(config).handle()

    const filesInRoot = await readdir(projectDir)

    expect(filesInRoot).toEqual(
      expect.arrayContaining([
        'package.json',
        'biome.json',
        'tsconfig.json',
        '.env',
        '.gitignore',
        'pnpm-lock.yaml',
        'Dockerfile',
        'docker-compose.yml',
      ]),
    )
  })

  it('creates project specific folders and files for pre-built template target is clickhouse ', async () => {
    const config: Config<'evm'> = {
      projectFolder: projectDir,
      networkType: 'evm',
      defaultNetwork: 'ethereum-mainnet',
      templates: [configuredErc20()],
      target: 'clickhouse',
      packageManager: 'pnpm',
    }

    await new InitHandler(config).handle()

    const packageJsonContent = await fileContent(path.join(projectDir, 'package.json'))
    expect(packageJsonContent).to.not.include('"db:generate": "drizzle-kit generate"')
    expect(packageJsonContent).to.not.include('"db:migrate": "drizzle-kit migrate"')
    expect(packageJsonContent).to.not.include('"db:push": "drizzle-kit push"')

    await expect(isDir(path.join(projectDir, 'migrations'))).resolves.toBe(true)
    await expect(isDirEmpty(path.join(projectDir, 'migrations'))).resolves.toBe(false)

    const dockerComposePath = path.join(projectDir, 'docker-compose.yml')
    await expect(isFile(dockerComposePath)).resolves.toBe(true)
    await expect(fileContent(dockerComposePath)).resolves.toMatchInlineSnapshot(`
      "services:
        my-project:
          build:
            context: .
            dockerfile: Dockerfile
          environment:
            CLICKHOUSE_URL: http://clickhouse:8123
            CLICKHOUSE_DATABASE: pipes
            CLICKHOUSE_USER: default
            CLICKHOUSE_PASSWORD: password
          command: ["sh", "-lc", "exec node dist/index.js"]
          depends_on:
            clickhouse:
              condition: service_healthy
          restart: unless-stopped
          profiles: ["with-pipeline"]

        clickhouse:
          image: clickhouse/clickhouse-server:26.8
          ports:
            - "8123:8123"
          environment:
            CLICKHOUSE_DB: pipes
            CLICKHOUSE_USER: default
            CLICKHOUSE_PASSWORD: password
          healthcheck:
            test: ["CMD", "clickhouse-client", "--query", "SELECT 1"]
            interval: 3s
            timeout: 5s
            retries: 5

      "
    `)
  })

  it('creates migration folder and file for custom template when target is clickhouse', async () => {
    const config: Config<'evm'> = {
      projectFolder: projectDir,
      networkType: 'evm',
      defaultNetwork: 'ethereum-mainnet',
      templates: [configuredCustomWeth()],
      target: 'clickhouse',
      packageManager: 'pnpm',
    }

    await new InitHandler(config).handle()

    await expect(isDir(path.join(projectDir, 'migrations'))).resolves.toBeTruthy()
    await expect(isDirEmpty(path.join(projectDir, 'migrations'))).resolves.toBeFalsy()
  })

  it('creates project specific folders and files for postgresql target', async () => {
    const config: Config<'evm'> = {
      projectFolder: projectDir,
      networkType: 'evm',
      defaultNetwork: 'ethereum-mainnet',
      templates: [configuredErc20()],
      target: 'postgresql',
      packageManager: 'pnpm',
    }

    await new InitHandler(config).handle()

    const packageJsonContent = await fileContent(path.join(projectDir, 'package.json'))
    expect(packageJsonContent).to.include('"db:generate": "drizzle-kit generate"')
    expect(packageJsonContent).to.include('"db:migrate": "drizzle-kit migrate"')
    expect(packageJsonContent).to.include('"db:push": "drizzle-kit push"')

    await expect(isDir(path.join(projectDir, 'migrations'))).resolves.toBe(true)
    await expect(isFile(path.join(projectDir, 'src/schemas.ts'))).resolves.toBe(true)

    const dockerComposePath = path.join(projectDir, 'docker-compose.yml')
    await expect(isFile(dockerComposePath)).resolves.toBe(true)
    await expect(fileContent(dockerComposePath)).resolves.toMatchInlineSnapshot(`
      "services:
        my-project:
          build:
            context: .
            dockerfile: Dockerfile
          environment:
            DB_CONNECTION_STR: postgresql://postgres:password@postgres:5432/pipes
          command: ["sh", "-lc", "pnpm run db:generate && pnpm run db:migrate && exec node dist/index.js"]
          depends_on:
            postgres:
              condition: service_healthy
          restart: unless-stopped
          profiles: ["with-pipeline"]

        postgres:
          image: postgres:latest
          environment:
            POSTGRES_USER: postgres
            POSTGRES_PASSWORD: password
            POSTGRES_DB: pipes
          ports:
            - "5432:5432"
          healthcheck:
            test: ["CMD-SHELL", "pg_isready -U postgres"]
            interval: 3s
            timeout: 5s
            retries: 5

      "
    `)
  })

  it('generates additional folders from pipe templates', async () => {
    const config: Config<'evm'> = {
      projectFolder: projectDir,
      networkType: 'evm',
      defaultNetwork: 'ethereum-mainnet',
      templates: [configuredUniswap()],
      target: 'clickhouse',
      packageManager: 'pnpm',
    }

    await new InitHandler(config).handle()

    const contractsDir = path.join(projectDir, 'src/contracts')
    await expect(isDir(contractsDir)).resolves.toBe(true)

    const filesInContractsDir = await readdir(contractsDir)
    expect(filesInContractsDir).toEqual(expect.arrayContaining(['factory.ts', 'pool.ts']))
  })

  it('install dependencies using pnpm as package manager', async () => {
    const config: Config<'evm'> = {
      projectFolder: projectDir,
      networkType: 'evm',
      defaultNetwork: 'ethereum-mainnet',
      templates: [configuredErc20()],
      target: 'clickhouse',
      packageManager: 'pnpm',
    }

    await new InitHandler(config).handle()

    await expect(isFile(path.join(projectDir, 'pnpm-lock.yaml'))).resolves.toBe(true)
  })

  it('install dependencies using yarn as package manager', async () => {
    const config: Config<'evm'> = {
      projectFolder: projectDir,
      networkType: 'evm',
      defaultNetwork: 'ethereum-mainnet',
      templates: [configuredErc20()],
      target: 'clickhouse',
      packageManager: 'yarn',
    }

    await new InitHandler(config).handle()

    await expect(isFile(path.join(projectDir, 'yarn.lock'))).resolves.toBe(true)
  })

  it.skip('install dependencies using bun as package manager', async () => {
    const config: Config<'evm'> = {
      projectFolder: projectDir,
      networkType: 'evm',
      defaultNetwork: 'ethereum-mainnet',
      templates: [configuredErc20()],
      target: 'clickhouse',
      packageManager: 'bun',
    }

    await new InitHandler(config).handle()

    await expect(isFile(path.join(projectDir, 'bun.lock'))).resolves.toBe(true)
  })

  it('cleans up the project directory and surfaces the failing stage id when a stage fails', async () => {
    // An invalid target (cast past the type system, as a hand-written --config could produce
    // before validation) makes buildTarget throw inside the `write-index-ts` stage; this is
    // a real stage failure occurring after the safe-to-clean check-project-path stage.
    const config: Config<'evm'> = {
      projectFolder: projectDir,
      networkType: 'evm',
      defaultNetwork: 'ethereum-mainnet',
      templates: [configuredErc20()],
      target: 'bogus' as unknown as Config<'evm'>['target'],
      packageManager: 'pnpm',
    }

    const thrown = await new InitHandler(config).handle().catch((e) => e)

    expect(thrown).toBeInstanceOf(InitPipelineError)
    expect((thrown as InitPipelineError).stageId).toBe('write-index-ts')
    await expect(exists(projectDir)).resolves.toBe(false)
  })
})

describe('InitHandler next steps', () => {
  const handler = () =>
    new InitHandler({
      projectFolder: 'my-project',
      networkType: 'svm',
      defaultNetwork: 'solana-mainnet',
      templates: [],
      target: 'clickhouse',
      packageManager: 'pnpm',
    })

  const typegenFailure = {
    stageId: 'generate-types',
    label: 'Generating contract types',
    error: new TypegenError([
      {
        address: '675kPX',
        command: 'npx --yes @subsquid/solana-typegen@latest src/contracts/ 675kPX',
        cause: 'no IDL',
      },
    ]),
  }

  // A regenerate puts back the template schema, so the migration can drop columns that the user added
  it('tells a Postgres project to read the migration after a regenerate', () => {
    const postgres = new InitHandler({
      projectFolder: 'my-project',
      networkType: 'evm',
      defaultNetwork: 'ethereum-mainnet',
      templates: [],
      target: 'postgresql',
      packageManager: 'pnpm',
    })

    const message = postgres.nextStepsMessage([], true)

    expect(message).toContain('3) Generate a migration\n     pnpm run db:generate')
    expect(message).toContain('the migration can drop columns that you added')
    expect(message).toContain('To keep a column, add it back to src/schemas.ts before you generate.')
    expect(message).toContain('To remove a migration that you did not apply: pnpm run db:drop')
    expect(message).toContain('4) Apply the migration\n     pnpm run db:migrate')
  })

  // The Postgres image applies only the migrations in migrations/
  it('tells a Postgres project to generate a migration before the Docker start after a regenerate', () => {
    const postgres = new InitHandler({
      projectFolder: 'my-project',
      networkType: 'evm',
      defaultNetwork: 'ethereum-mainnet',
      templates: [],
      target: 'postgresql',
      packageManager: 'pnpm',
    })

    const message = postgres.nextStepsMessage([], true)

    expect(message).toContain('pnpm run db:drop\n\n  3) Start collecting data')
    expect(message).toContain('docker compose --profile with-pipeline up --build')
  })

  // A regenerate changes the code, and without --build compose starts the old image
  it('tells a ClickHouse project to build the image again after a regenerate', () => {
    const message = handler().nextStepsMessage([], true)

    expect(message).toContain('docker compose --profile with-pipeline up --build')
  })

  it('says the project is ready when every step finished', () => {
    const message = handler().nextStepsMessage([])

    expect(message).toContain('YOUR PIPES SDK PROJECT IS READY TO GO')
    expect(message).not.toContain('FIRST')
  })

  it('does not say the project is ready when typegen failed, and gives the command to run again', () => {
    const message = handler().nextStepsMessage([typegenFailure])

    expect(message).not.toContain('READY TO GO')
    expect(message).toContain('YOUR PIPES SDK PROJECT NEEDS ATTENTION')
    expect(message).toContain('⚠ FIRST — GENERATE CONTRACT TYPES')
    expect(message).toContain('    npx --yes @subsquid/solana-typegen@latest src/contracts/ 675kPX')
  })

  it('gives the typegen commands when the step also failed for another reason', () => {
    const failure = { ...typegenFailure, error: new AggregateError([new Error('boom'), typegenFailure.error], 'both') }

    const message = handler().nextStepsMessage([failure])

    expect(message).toContain('⚠ FIRST — GENERATE CONTRACT TYPES')
    expect(message).toContain('    npx --yes @subsquid/solana-typegen@latest src/contracts/ 675kPX')
  })

  it('gives the command for a local IDL file, for a program with no IDL on chain', () => {
    const [run] = typegenFailure.error.failures
    const idlFileCommand = 'npx --yes @subsquid/solana-typegen@latest src/contracts/ path/to/idl.json#675kPX'
    const failure = { ...typegenFailure, error: new TypegenError([{ ...run!, idlFileCommand }]) }

    const message = handler().nextStepsMessage([failure])

    expect(message).toContain('If a program has no IDL on chain, get its IDL JSON file and give the file to typegen:')
    expect(message).toContain(`    ${idlFileCommand}`)
  })

  it('lists the warnings of the package manager install', () => {
    const warnings = ['WARN  1 deprecated subdependencies found: glob@7.2.3']

    const message = handler()
      .installWarningsMessage(warnings)
      .replace(/\u001b\[[0-9;]*m/g, '')

    expect(message).toBe('  ⚠ pnpm install printed warnings:\n    WARN  1 deprecated subdependencies found: glob@7.2.3')
  })

  it('does not say the project is ready when another step failed', () => {
    const lint = { stageId: 'lint-project', label: 'Linting project', error: new Error('lint failed') }

    const message = handler().nextStepsMessage([lint])

    expect(message).toContain('YOUR PIPES SDK PROJECT NEEDS ATTENTION')
    expect(message).not.toContain('GENERATE CONTRACT TYPES')
  })
})
