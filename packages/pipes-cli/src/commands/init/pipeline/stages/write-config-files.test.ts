import { describe, expect, it } from 'vitest'

import { pnpmWorkspaceTemplate } from '../../templates/config-files/index.js'
import { FakeProjectWriter } from '../testing/fake-project-writer.js'
import { makeTestContext } from '../testing/make-context.js'
import { writeConfigFilesStage } from './write-config-files.js'

describe('writeConfigFilesStage', () => {
  it('writes the ordered config files for pnpm + clickhouse', async () => {
    const { ctx, writer } = makeTestContext({ packageManager: 'pnpm', target: 'clickhouse' })

    await writeConfigFilesStage.run(ctx)

    const written = writer.createFileCalls.map((c) => c.relativePath)
    expect(written).toEqual([
      'biome.json',
      'tsconfig.json',
      '.gitignore',
      'AGENTS.md',
      'pnpm-workspace.yaml',
      'package.json',
      'Dockerfile',
      '.dockerignore',
      'docker-compose.yml',
      'README.md',
      'src/utils/index.ts',
    ])
  })

  it('omits pnpm-workspace.yaml when package manager is not pnpm', async () => {
    const { ctx, writer } = makeTestContext({ packageManager: 'yarn' })

    await writeConfigFilesStage.run(ctx)

    const written = writer.createFileCalls.map((c) => c.relativePath)
    expect(written).not.toContain('pnpm-workspace.yaml')
  })

  it('uses the single "Writing config files" label', () => {
    expect(writeConfigFilesStage.label).toBe('Writing config files')
  })

  it('does not write .env or drizzle.config.ts', async () => {
    const { ctx, writer } = makeTestContext({ target: 'postgresql' })

    await writeConfigFilesStage.run(ctx)

    const written = writer.createFileCalls.map((c) => c.relativePath)
    expect(written).not.toContain('.env')
    expect(written).not.toContain('drizzle.config.ts')
  })

  it('keeps the settings that pnpm wrote into pnpm-workspace.yaml on a regenerate', async () => {
    const existing = "minimumReleaseAgeExclude:\n  - '@subsquid/pipes@1.0.0-beta.14'\n"
    const writer = new FakeProjectWriter('/tmp/proj', { 'pnpm-workspace.yaml': existing })
    const { ctx } = makeTestContext({ packageManager: 'pnpm', writer, regenerate: true })

    await writeConfigFilesStage.run(ctx)

    const workspace = writer.createFileCalls.find((c) => c.relativePath === 'pnpm-workspace.yaml')!
    expect(workspace.content).toBe(`${pnpmWorkspaceTemplate}${existing}`)
  })

  it('writes no file when it cannot merge the existing pnpm-workspace.yaml', async () => {
    const existing = '{minimumReleaseAgeExclude: [foo]}\n'
    const writer = new FakeProjectWriter('/tmp/proj', { 'pnpm-workspace.yaml': existing })
    const { ctx } = makeTestContext({ packageManager: 'pnpm', writer, regenerate: true })

    await expect(writeConfigFilesStage.run(ctx)).rejects.toThrow(/cannot merge pnpm-workspace.yaml/)
    expect(writer.createFileCalls).toEqual([])
  })
})
