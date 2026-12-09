import type { Config, NetworkType } from '~/types/init.js'

import { renderAgents } from './dynamic/agents.js'
import { renderDependencies } from './dynamic/dependencies.js'
import { renderDockerCompose } from './dynamic/docker-compose.js'
import { renderDockerfile } from './dynamic/docker-file.js'
import { renderPackageJson } from './dynamic/package-json.js'
import { renderReadme } from './dynamic/readme.js'
import { renderUtilsTemplate } from './dynamic/utils.js'
import { biomeConfigTemplate } from './static/biome.js'
import { dockerignoreTemplate } from './static/dockerignore.js'
import { gitignoreTemplate } from './static/gitignore.js'
import { pnpmWorkspaceTemplate } from './static/pnpm-workspace.js'
import { tsconfigConfigTemplate } from './static/tsconfig.js'

export type ConfigFileSpec = {
  path: string
  contents: string
}

export function planConfigFiles(config: Config<NetworkType>, projectName: string): ConfigFileSpec[] {
  const isPostgres = config.target === 'postgresql'
  const hasRpcFallback = config.rpcFallback === true
  const hasDataDir = config.templates.some(({ template }) => template.usesDataDir)
  const templateDependencies = Object.assign({}, ...config.templates.map(({ template }) => template.dependencies))
  const { dependencies, devDependencies } = renderDependencies(config.target, config.networkType, {
    rpcFallback: hasRpcFallback,
    templateDependencies,
  })

  const specs: ConfigFileSpec[] = [
    { path: 'biome.json', contents: biomeConfigTemplate },
    { path: 'tsconfig.json', contents: tsconfigConfigTemplate },
    { path: '.gitignore', contents: gitignoreTemplate },
    {
      path: 'AGENTS.md',
      contents: renderAgents({
        networkType: config.networkType,
        target: config.target,
        packageManager: config.packageManager,
      }),
    },
  ]

  if (config.packageManager === 'pnpm') {
    specs.push({ path: 'pnpm-workspace.yaml', contents: pnpmWorkspaceTemplate })
  }

  specs.push(
    {
      path: 'package.json',
      contents: renderPackageJson({
        projectName,
        dependencies,
        devDependencies,
        hasPostgresScripts: isPostgres,
        packageManager: config.packageManager,
      }),
    },
    {
      path: 'Dockerfile',
      contents: renderDockerfile({
        projectName,
        isPostgres,
        packageManager: config.packageManager,
      }),
    },
    { path: '.dockerignore', contents: dockerignoreTemplate },
    {
      path: 'docker-compose.yml',
      contents: renderDockerCompose({
        target: config.target,
        hasRpcFallback,
        hasDataDir,
      }),
    },
    {
      path: 'README.md',
      contents: renderReadme({
        packageManager: config.packageManager,
        projectName,
        networkType: config.networkType,
        hasPostgresScripts: isPostgres,
        hasRpcFallback,
      }),
    },
    { path: 'src/utils/index.ts', contents: renderUtilsTemplate(config) },
  )

  if (hasDataDir) {
    // The SQLite store does not create its directory, and git does not keep an empty one.
    specs.push({ path: 'data/.gitkeep', contents: '' })
  }

  return specs
}
