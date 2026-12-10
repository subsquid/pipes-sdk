import { stripVTControlCharacters } from 'node:util'

import type { PackageManager } from '~/types/init.js'

import type { InitContext, InitStage } from '../types.js'

// corepack in the Docker image reads the pin. npm and bun do not go through corepack there.
const pinnedPackageManagers: PackageManager[] = ['pnpm', 'yarn']

export const installDependenciesStage: InitStage = {
  id: 'install-dependencies',
  label: 'Installing dependencies',
  // Non-fatal: registry/version/network issues shouldn't discard the project.
  // The project is still generated and the user can install manually.
  optional: true,
  run: async (ctx) => {
    const { packageManager } = ctx.config

    if (pinnedPackageManagers.includes(packageManager)) {
      await pinPackageManager(ctx, packageManager)
    }

    const { stdout, stderr } = await ctx.projectWriter.executeCommand(`${packageManager} install`)

    ctx.installWarnings = warningLines(`${stdout}\n${stderr}`)
  },
}

/**
 * Pins the local package manager version in `package.json`. Without the pin, corepack in the Docker image
 * takes its default version: the newest pnpm, or Yarn 1. That version can read the lockfile differently.
 */
async function pinPackageManager(ctx: InitContext, packageManager: PackageManager): Promise<void> {
  const { stdout } = await ctx.projectWriter.executeCommand(`${packageManager} --version`)
  const version = stdout.trim().split('\n').at(-1)?.trim() ?? ''

  if (!/^\d+\.\d+\.\d+(-[\w.]+)?$/.test(version)) {
    return
  }

  const packageJson = ctx.projectWriter.readFileIfExists('package.json')

  if (packageJson === undefined) {
    return
  }

  const pinned = { ...JSON.parse(packageJson), packageManager: `${packageManager}@${version}` }

  ctx.projectWriter.createFile('package.json', `${JSON.stringify(pinned, null, 2)}\n`)
}

// pnpm 10 starts a warning line with `WARN`, pnpm 12 with `[WARN]`, npm with `npm warn`, bun with `warn:`,
// Yarn 1 with `warning`.
const warningLine = /^(npm )?(\[warn\]|warn(ing)?\b)/i

// An ANSI color code in front of the word would hide the warning from the pattern
function warningLines(output: string): string[] {
  return output
    .split('\n')
    .map((line) => stripVTControlCharacters(line).trim())
    .filter((line) => warningLine.test(line))
}
