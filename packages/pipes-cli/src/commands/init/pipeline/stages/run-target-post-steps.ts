import { buildTarget } from '../../builders/target-builder/index.js'
import type { InitStage } from '../types.js'

export const runTargetPostStepsStage: InitStage = {
  id: 'target-post-steps',
  label: 'Finalizing target setup',
  // Non-fatal: the target's post-steps (e.g. Postgres `db:generate`) run the
  // package manager and need installed deps, so they shouldn't discard the
  // project when install failed.
  optional: true,
  run: async (ctx) => {
    // A regenerate puts back the template schema, so `db:generate` could write a migration that drops the user's columns
    if (ctx.regenerate) {
      return
    }

    const { postSteps } = buildTarget(ctx.config)
    for (const step of postSteps) {
      await ctx.projectWriter.executeCommand(step.command)
    }
  },
}
