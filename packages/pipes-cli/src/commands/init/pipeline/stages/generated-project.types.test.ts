import { readFileSync, readdirSync, statSync } from 'node:fs'
import { createRequire } from 'node:module'
import path from 'node:path'

import ts from 'typescript'
import { describe, expect, it } from 'vitest'

import type { NetworkType, Target } from '~/types/init.js'

import { tsconfigConfigTemplate } from '../../templates/config-files/static/tsconfig.js'
import { getTemplate } from '../../templates/registry.js'
import { FakeProjectWriter } from '../testing/fake-project-writer.js'
import { makeTestContext } from '../testing/make-context.js'
import { copySrcContentStage } from './copy-src-content.js'
import { writeConfigFilesStage } from './write-config-files.js'
import { writeIndexTsStage } from './write-index-ts.js'
import { writeTargetFilesStage } from './write-target-files.js'

// The project must sit inside this package, so that `@subsquid/pipes` resolves from its node_modules.
const projectRoot = path.resolve(__dirname, '__generated__')

// The SDK package has the target clients that this package does not depend on, such as `@clickhouse/client`.
const sdkEntry = createRequire(import.meta.url).resolve('@subsquid/pipes')

// `dotenv` is in no package here, and it has no exports that the generated code uses.
const ambientModules = { 'src/ambient.d.ts': "declare module 'dotenv/config'\n" }

type Case = { networkType: NetworkType; target: Target; templateId: string; rpcFallback?: boolean }

const targets: Target[] = ['clickhouse', 'postgresql']

// The custom templates import types that typegen generates from a live ABI or IDL, so they are not here.
const cases: Case[] = targets.flatMap((target) => [
  { networkType: 'evm', target, templateId: 'erc20Transfers' },
  { networkType: 'evm', target, templateId: 'erc20Transfers', rpcFallback: true },
  { networkType: 'evm', target, templateId: 'uniswapV3Swaps' },
  { networkType: 'svm', target, templateId: 'tokenBalances' },
])

async function generateProject({ networkType, target, templateId, rpcFallback }: Case): Promise<Map<string, string>> {
  const template = getTemplate(networkType, templateId)!
  const writer = new FakeProjectWriter(projectRoot)
  const { ctx } = makeTestContext({
    networkType,
    target,
    defaultNetwork: networkType === 'evm' ? 'ethereum-mainnet' : 'solana-mainnet',
    templates: [{ template, params: template.defaultParams }],
    rpcFallback,
    writer,
  })

  for (const stage of [writeConfigFilesStage, copySrcContentStage, writeIndexTsStage, writeTargetFilesStage]) {
    await stage.run(ctx)
  }

  const files = new Map<string, string>()

  for (const { relativePath, content } of [...writer.createFileCalls, ...writer.createFileIfAbsentCalls]) {
    files.set(path.join(projectRoot, relativePath), content)
  }

  for (const { absoluteSourcePath, relativeTargetPath } of writer.copyFileCalls) {
    for (const file of filesIn(absoluteSourcePath)) {
      const target = path.join(projectRoot, relativeTargetPath, path.relative(absoluteSourcePath, file))
      files.set(target, readFileSync(file, 'utf8'))
    }
  }

  for (const [relativePath, content] of Object.entries(ambientModules)) {
    files.set(path.join(projectRoot, relativePath), content)
  }

  return files
}

function filesIn(dir: string): string[] {
  return readdirSync(dir).flatMap((name) => {
    const file = path.join(dir, name)

    return statSync(file).isDirectory() ? filesIn(file) : [file]
  })
}

function typeErrors(files: Map<string, string>): string[] {
  const { options, errors: tsconfigErrors } = ts.convertCompilerOptionsFromJson(
    JSON.parse(tsconfigConfigTemplate).compilerOptions,
    projectRoot,
  )
  options.noEmit = true

  const host = ts.createCompilerHost(options)
  const fileExists = host.fileExists
  const readFile = host.readFile
  const getSourceFile = host.getSourceFile

  const directoryExists = host.directoryExists?.bind(host)
  const isGeneratedDirectory = (dir: string) => [...files.keys()].some((file) => file.startsWith(dir + path.sep))

  host.fileExists = (fileName) => files.has(fileName) || fileExists(fileName)
  host.directoryExists = (dir) => isGeneratedDirectory(dir) || (directoryExists?.(dir) ?? false)
  host.readFile = (fileName) => files.get(fileName) ?? readFile(fileName)
  host.getSourceFile = (fileName, languageVersion, ...rest) => {
    const source = files.get(fileName)

    if (source !== undefined) {
      return ts.createSourceFile(fileName, source, languageVersion, true)
    }

    return getSourceFile(fileName, languageVersion, ...rest)
  }

  host.resolveModuleNameLiterals = (literals, containingFile) =>
    literals.map(({ text }) => {
      const resolved = ts.resolveModuleName(text, containingFile, options, host)

      if (resolved.resolvedModule || !files.has(containingFile)) {
        return resolved
      }

      return ts.resolveModuleName(text, sdkEntry, options, host)
    })

  // drizzle.config.ts is outside `rootDir`, and drizzle-kit is in no package here.
  const sourceDir = path.join(projectRoot, 'src')
  const roots = [...files.keys()].filter((file) => file.startsWith(sourceDir) && file.endsWith('.ts'))
  const program = ts.createProgram(roots, options, host)
  const programErrors = roots.flatMap((root) => ts.getPreEmitDiagnostics(program, program.getSourceFile(root)))

  return [...tsconfigErrors, ...programErrors].map((d) => {
    const where = d.file ? `${path.relative(projectRoot, d.file.fileName)}: ` : ''

    return where + ts.flattenDiagnosticMessageText(d.messageText, '\n')
  })
}

describe('generated project', () => {
  it.each(cases)(
    'type-checks: $templateId on $target (RPC fallback: $rpcFallback)',
    async (testCase) => {
      const files = await generateProject(testCase)

      expect(typeErrors(files)).toEqual([])
    },
    60_000,
  )
})
