import { describe, expect, it } from 'vitest'

import type { PackageManager } from '~/types/init.js'

import { FakeProjectWriter } from '../testing/fake-project-writer.js'
import { makeTestContext } from '../testing/make-context.js'
import { installDependenciesStage } from './install-dependencies.js'

const packageJson = '{\n  "name": "proj",\n  "private": true\n}'

function pinnedContext(version: string, packageManager: PackageManager = 'pnpm') {
  const writer = new FakeProjectWriter('/tmp/proj', { 'package.json': packageJson })
  writer.commandStdout[`${packageManager} --version`] = version

  return makeTestContext({ packageManager, writer })
}

describe('installDependenciesStage', () => {
  it.each<[PackageManager, string]>([
    ['npm', 'npm install'],
    ['bun', 'bun install'],
  ])('runs `%s install` for %s package manager', async (pm, expectedCommand) => {
    const { ctx, writer } = makeTestContext({ packageManager: pm })

    await installDependenciesStage.run(ctx)

    expect(writer.executeCommandCalls).toEqual([expectedCommand])
  })

  // Without the pin, corepack in the Docker image takes the newest pnpm.
  it('pins the local pnpm version in package.json, then installs', async () => {
    const { ctx, writer } = pinnedContext('12.26.0\n')

    await installDependenciesStage.run(ctx)

    const written = writer.createFileCalls.find((c) => c.relativePath === 'package.json')!
    expect(writer.executeCommandCalls).toEqual(['pnpm --version', 'pnpm install'])
    expect(JSON.parse(written.content)).toEqual({ name: 'proj', private: true, packageManager: 'pnpm@12.26.0' })
  })

  // Without the pin, corepack in the Docker image takes Yarn 1, which has no `workspaces focus`.
  it('pins the local Yarn version in package.json, then installs', async () => {
    const { ctx, writer } = pinnedContext('4.19.0\n', 'yarn')

    await installDependenciesStage.run(ctx)

    const written = writer.createFileCalls.find((c) => c.relativePath === 'package.json')!
    expect(writer.executeCommandCalls).toEqual(['yarn --version', 'yarn install'])
    expect(JSON.parse(written.content)).toEqual({ name: 'proj', private: true, packageManager: 'yarn@4.19.0' })
  })

  it('does not pin a pnpm version that it cannot read', async () => {
    const { ctx, writer } = pinnedContext('not a version\n')

    await installDependenciesStage.run(ctx)

    expect(writer.createFileCalls).toEqual([])
    expect(writer.executeCommandCalls).toEqual(['pnpm --version', 'pnpm install'])
  })

  it('does not pin pnpm when the project has no package.json', async () => {
    const { ctx, writer } = makeTestContext({ packageManager: 'pnpm' })
    writer.commandStdout['pnpm --version'] = '12.26.0\n'

    await installDependenciesStage.run(ctx)

    expect(writer.createFileCalls).toEqual([])
  })

  it('keeps the warnings of the install to show them after the spinner', async () => {
    const { ctx, writer } = makeTestContext({ packageManager: 'npm' })
    writer.commandStdout['npm install'] = [
      'npm warn deprecated inflight@1.0.6: This module is not supported',
      'added 120 packages in 3s',
      ' WARN  1 deprecated subdependencies found: glob@7.2.3',
    ].join('\n')

    await installDependenciesStage.run(ctx)

    expect(ctx.installWarnings).toEqual([
      'npm warn deprecated inflight@1.0.6: This module is not supported',
      'WARN  1 deprecated subdependencies found: glob@7.2.3',
    ])
  })

  // Lines as pnpm 12.14 prints them
  it('keeps the pnpm 12 warnings, which start with [WARN]', async () => {
    const { ctx, writer } = makeTestContext({ packageManager: 'npm' })
    writer.commandStdout['npm install'] = [
      'Packages: +312',
      '[WARN] 4 deprecated subdependencies found: node-domexception@1.0.0, yaeti@0.0.6',
      'Done in 4.2s',
      '[WARN] Issues with peer dependencies found. Run "pnpm peers check" to list them.',
    ].join('\n')

    await installDependenciesStage.run(ctx)

    expect(ctx.installWarnings).toEqual([
      '[WARN] 4 deprecated subdependencies found: node-domexception@1.0.0, yaeti@0.0.6',
      '[WARN] Issues with peer dependencies found. Run "pnpm peers check" to list them.',
    ])
  })

  it('keeps Yarn 1 warnings and warnings with a color code', async () => {
    const { ctx, writer } = makeTestContext({ packageManager: 'npm' })
    writer.commandStdout['npm install'] = [
      'warning glob@7.2.3: Glob versions prior to v9 are no longer supported',
      '\x1b[33mWARN\x1b[39m  Issues with peer dependencies found',
      'success Saved lockfile.',
    ].join('\n')

    await installDependenciesStage.run(ctx)

    expect(ctx.installWarnings).toEqual([
      'warning glob@7.2.3: Glob versions prior to v9 are no longer supported',
      'WARN  Issues with peer dependencies found',
    ])
  })
})
