import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import path from 'node:path'

import { test as base, describe, expect, it } from 'vitest'

import { ProjectWriter } from './project-writer.js'

describe('ProjectWriter.executeCommand', () => {
  it('gives the stderr and the stdout of a failed command', async () => {
    const command = `node -e 'console.log("out"); console.error("err"); process.exit(1)'`

    const error = await new ProjectWriter(tmpdir()).executeCommand(command).catch((e: unknown) => e)

    expect((error as Error).message).toBe(`\`${command}\` failed:\nerr\nout`)
  })

  it('gives the error message when a failed command prints nothing', async () => {
    const command = `node -e 'process.exit(1)'`

    const error = await new ProjectWriter(tmpdir()).executeCommand(command).catch((e: unknown) => e)

    expect((error as Error).message).toBe(`\`${command}\` failed:\nCommand failed: ${command}\n`)
  })
})

const test = base.extend<{ projectDir: string }>({
  projectDir: async ({}, use) => {
    const dir = mkdtempSync(path.join(tmpdir(), 'project-writer-'))
    await use(dir)
    rmSync(dir, { recursive: true, force: true })
  },
})

describe('ProjectWriter.readFileIfExists', () => {
  test('reads a file of the project, and gives undefined for a missing file', ({ projectDir }) => {
    const writer = new ProjectWriter(projectDir)
    writer.createFile('pnpm-workspace.yaml', 'minimumReleaseAge: 1440\n')

    expect(writer.readFileIfExists('pnpm-workspace.yaml')).toBe('minimumReleaseAge: 1440\n')
    expect(writer.readFileIfExists('missing.yaml')).toBeUndefined()
  })
})
