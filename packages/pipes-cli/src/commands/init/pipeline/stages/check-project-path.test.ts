import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import path from 'node:path'

import { test as base, describe, expect } from 'vitest'

import { ProjectAlreadyExistError, ProjectPathIsFileError } from '../../init.errors.js'
import { makeTestContext } from '../testing/make-context.js'
import { checkProjectPathStage } from './check-project-path.js'

const test = base.extend<{ tmpRoot: string }>({
  tmpRoot: async ({}, use) => {
    const dir = mkdtempSync(path.join(tmpdir(), 'check-path-'))
    await use(dir)
    rmSync(dir, { recursive: true, force: true })
  },
})

describe('checkProjectPathStage', () => {
  test('creates a missing project directory, and records that this run created it', async ({ tmpRoot }) => {
    const projectFolder = path.join(tmpRoot, 'parent', 'missing-project')
    const { ctx } = makeTestContext({ projectFolder })

    await checkProjectPathStage.run(ctx)

    expect(existsSync(projectFolder)).toBe(true)
    expect(ctx.createdFolder).toBe(true)
  })

  // --force cannot help: init cannot write files into a file
  test('refuses a file at the project path, also with --force', async ({ tmpRoot }) => {
    const projectFolder = path.join(tmpRoot, 'occupied')
    writeFileSync(projectFolder, '')
    const { ctx } = makeTestContext({ projectFolder })
    ctx.force = true

    await expect(checkProjectPathStage.run(ctx)).rejects.toBeInstanceOf(ProjectPathIsFileError)
  })

  test('throws ProjectAlreadyExistError when the project directory exists', async ({ tmpRoot }) => {
    const { ctx } = makeTestContext({ projectFolder: tmpRoot })

    await expect(checkProjectPathStage.run(ctx)).rejects.toBeInstanceOf(ProjectAlreadyExistError)
  })

  // A regenerate replaces the generated files, also the ones that the user changed
  test('refuses to regenerate a pipes project without --force', async ({ tmpRoot }) => {
    const { ctx } = makeTestContext({ projectFolder: tmpRoot, regenerate: true })

    await expect(checkProjectPathStage.run(ctx)).rejects.toThrow(
      `This folder already has a pipes project: ${tmpRoot}\nTo regenerate it, run the same command with --force.`,
    )
  })

  test('allows an existing directory with --force', async ({ tmpRoot }) => {
    const { ctx } = makeTestContext({ projectFolder: tmpRoot, regenerate: true })
    ctx.force = true

    await expect(checkProjectPathStage.run(ctx)).resolves.toBeUndefined()
    expect(ctx.createdFolder).toBeUndefined()
  })
})
