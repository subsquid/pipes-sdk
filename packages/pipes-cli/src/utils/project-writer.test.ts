import { tmpdir } from 'node:os'

import { describe, expect, it } from 'vitest'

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
