import { mergePnpmWorkspace, planConfigFiles } from '../../templates/config-files/index.js'
import type { InitStage } from '../types.js'

export const writeConfigFilesStage: InitStage = {
  id: 'write-config-files',
  label: 'Writing config files',
  run: async (ctx) => {
    // The merge can refuse the existing file: compute all contents before the first write
    const files = planConfigFiles(ctx.config, ctx.projectName).map(({ path, contents }) => {
      const merged =
        path === 'pnpm-workspace.yaml' ? mergePnpmWorkspace(ctx.projectWriter.readFileIfExists(path)) : contents

      return { path, contents: merged }
    })

    for (const { path, contents } of files) {
      ctx.projectWriter.createFile(path, contents)
    }
  },
}
