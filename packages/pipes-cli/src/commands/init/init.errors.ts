import { NetworkType } from '~/types/init.js'

import { templateRegistry } from './templates/registry.js'

export class TemplateNotFoundError extends Error {
  constructor(templateId: unknown, network: NetworkType) {
    super(
      `Template '${templateId}' not found for ${network.toUpperCase()} networks
The available templates for this blockchain are:
${Object.keys(templateRegistry[network])
  .map((id) => `  - ${id}`)
  .join('\n')}
  `,
    )
  }
}

export class TemplateFileNotFoundError extends Error {
  constructor(path: string) {
    super(
      `File not found for template.
File path: ${path}`,
    )
  }
}

export class UnexpectedTemplateFileError extends Error {
  constructor(path: string) {
    super(
      `Unexpected file format for template.
Expected a file or directory but got: ${path}`,
    )
  }
}

export class ProjectAlreadyExistError extends Error {
  constructor(path: string, isProject: boolean) {
    const fix = isProject
      ? 'To regenerate it, run the same command with --force. Init replaces the generated files, also the ones that you changed: save a copy of your changes first.'
      : 'Select a new location. Or, with --config, run the same command with --force: init then writes the project into this folder.'

    super(`${isProject ? 'This folder already has a pipes project' : 'The project folder already exists'}: ${path}
${fix}`)
  }
}

export class ProjectPathIsFileError extends Error {
  constructor(path: string) {
    super(`A file has the path of the project folder: ${path}\nSelect a new location.`)
  }
}

export class PipeIdRequiredError extends Error {
  constructor(savedConfigPath: string, savedPipeId: string | undefined) {
    const keep =
      savedPipeId === undefined
        ? 'To keep its saved cursor, set "pipeId" to the id in src/index.ts of the project.'
        : `To keep its saved cursor, set "pipeId": "${savedPipeId}".`

    super(`The folder already has a pipes project (${savedConfigPath}), and the config has no "pipeId".
${keep} With a new id, the pipe indexes again from the start, so delete the old rows first or write to new tables.`)
  }
}

export class NestedProjectError extends Error {
  constructor(configPath: string, projectFolder: string, command: string) {
    super(
      `${configPath} is the saved config of a project, and its "projectFolder": "${projectFolder}" is relative to the folder above that project.
From this folder, init would make a second project inside the first one. Run it from the folder above the project:
  ${command}`,
    )
  }
}
