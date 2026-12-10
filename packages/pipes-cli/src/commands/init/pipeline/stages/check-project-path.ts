import { mkdirSync, statSync } from 'node:fs'
import path from 'node:path'

import { ProjectAlreadyExistError, ProjectPathIsFileError } from '../../init.errors.js'
import type { InitStage } from '../types.js'

export const checkProjectPathStage: InitStage = {
  id: 'check-project-path',
  label: 'Checking project path',
  run: async (ctx) => {
    mkdirSync(path.dirname(ctx.projectPath), { recursive: true })

    // One atomic call: of two runs into one folder, only one creates it, and only that one may delete it on failure
    try {
      mkdirSync(ctx.projectPath)
      ctx.createdFolder = true
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'EEXIST') {
        throw error
      }

      if (!statSync(ctx.projectPath).isDirectory()) {
        throw new ProjectPathIsFileError(ctx.projectPath)
      }

      if (!ctx.force) {
        throw new ProjectAlreadyExistError(ctx.projectPath, ctx.regenerate === true)
      }
    }
  },
}
