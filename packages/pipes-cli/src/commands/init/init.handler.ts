import { existsSync, readFileSync } from 'node:fs'
import path from 'node:path'

import chalk from 'chalk'
import { z } from 'zod'

import { SqdAbiService } from '~/services/sqd-abi.js'
import { NON_ANCHOR_IDL_NOTE, TypegenError } from '~/services/typegen.js'
import { type Config, type NetworkType, targetTypes } from '~/types/init.js'
import { deriveProjectName } from '~/utils/project-name.js'
import { ProjectWriter } from '~/utils/project-writer.js'
import { createSpinner } from '~/utils/spinner.js'

import { checkContractInputs } from './config/check-contract-inputs.js'
import { CONFIG_SCHEMA_URL, configJsonSchema, configJsonSchemaRaw } from './config/params.js'
import { prepareConfig } from './config/prepare-config.js'
import { PIPE_CONFIG_FILENAME } from './config/serialize-config.js'
import { NestedProjectError, PipeIdRequiredError } from './init.errors.js'
import { type InitContext, type StageFailure, initStages, runStages } from './pipeline/index.js'

export type InitOptions = {
  rpcUrl?: string
  /** Write into an existing project folder, and replace the generated files in it */
  force?: boolean
}

export class InitHandler {
  private readonly projectName: string
  private readonly projectWriter: ProjectWriter

  constructor(
    private config: Config<NetworkType>,
    private readonly options: InitOptions = {},
  ) {
    this.projectName = deriveProjectName(config.projectFolder)
    this.projectWriter = new ProjectWriter(this.config.projectFolder)
  }

  /** Creates the project. Returns the optional steps that failed: with any of them, the project is not ready. */
  async handle(): Promise<StageFailure[]> {
    const spinner = createSpinner('Setting up new Pipes SDK project...')
    spinner.start()

    const projectPath = this.projectWriter.getAbsolutePath()
    const ctx: InitContext = {
      config: this.config,
      projectName: this.projectName,
      projectPath,
      projectWriter: this.projectWriter,
      // An existing pipes project, identified by its saved config. With --force, init regenerates it in place.
      regenerate: existsSync(path.join(projectPath, PIPE_CONFIG_FILENAME)),
      force: this.options.force,
      rpcUrl: this.options.rpcUrl,
    }

    let failures: StageFailure[]
    try {
      failures = await runStages(initStages, ctx, { spinner })
    } catch (error) {
      spinner.fail('Failed to initialize project')
      throw error
    }

    if (failures.length > 0) {
      spinner.warn(`${this.config.projectFolder} created — some steps need your attention`)
      this.reportFailures(failures)
    } else {
      spinner.succeed(`${this.config.projectFolder} project initialized successfully`)
    }

    this.reportInstallWarnings(ctx.installWarnings ?? [])

    console.log(this.nextStepsMessage(failures, ctx.regenerate === true))

    return failures
  }

  private reportFailures(failures: StageFailure[]): void {
    for (const { label, error } of failures) {
      const detail = (error.message || String(error))
        .trimEnd()
        .split('\n')
        .map((line) => `    ${line}`)
        .join('\n')

      console.log('')
      console.log(`  ${chalk.yellow('⚠')} ${chalk.bold(label)} didn't finish:`)
      console.log(detail)
    }
  }

  private reportInstallWarnings(warnings: string[]): void {
    if (warnings.length === 0) {
      return
    }

    console.log('')
    console.log(this.installWarningsMessage(warnings))
  }

  installWarningsMessage(warnings: string[]): string {
    const title = `  ${chalk.yellow('⚠')} ${chalk.bold(`${this.config.packageManager} install`)} printed warnings:`
    const lines = warnings.map((warning) => chalk.gray(`    ${warning}`))

    return [title, ...lines].join('\n')
  }

  nextStepsMessage(failures: StageFailure[] = [], regenerate = false): string {
    const sep = `${chalk.green('─'.repeat(64))}`
    const installFailed = failures.some((failure) => failure.stageId === 'install-dependencies')
    const typegen = failures.flatMap(({ error }) => errorsOf(error)).find((error) => error instanceof TypegenError)
    const configPath = path.join(this.config.projectFolder, PIPE_CONFIG_FILENAME)

    const installFirst = installFailed
      ? `  ${chalk.bold.yellow('⚠ FIRST — INSTALL DEPENDENCIES')}
  They didn't install automatically (see the error above). Once you've resolved it:
    ${chalk.gray.italic(`cd ${this.config.projectFolder} && ${this.config.packageManager} install`)}

`
      : ''

    const typegenCommands = typegen?.failures.map(({ command }) => `    ${chalk.gray.italic(command)}`).join('\n')
    const idlFileCommands = typegen?.failures.flatMap(({ idlFileCommand }) =>
      idlFileCommand ? [`    ${chalk.gray.italic(idlFileCommand)}`] : [],
    )
    const idlFileHint = idlFileCommands?.length
      ? `\n  If a program has no IDL on chain, get its IDL JSON file and give the file to typegen:\n${idlFileCommands.join('\n')}\n  ${NON_ANCHOR_IDL_NOTE}`
      : ''
    const typegenFirst = typegen
      ? `  ${chalk.bold.yellow('⚠ FIRST — GENERATE CONTRACT TYPES')}
  The project does not compile without them (see the error above). Once you've fixed the cause, run in the project folder:
${typegenCommands}${idlFileHint}

`
      : ''

    const title =
      failures.length === 0
        ? chalk.bold.green('🦑 YOUR PIPES SDK PROJECT IS READY TO GO 🦑')
        : chalk.bold.yellow('🦑 YOUR PIPES SDK PROJECT NEEDS ATTENTION 🦑')

    const configNote = `  ${chalk.gray('Config saved to')} ${chalk.cyan(configPath)}${chalk.gray('.')}
  ${chalk.gray('To change the generated code, edit this config and re-run')} ${chalk.gray.italic(`pipes init --config ${configPath} --force`)}
`

    const generateMigration = (indent: string) => `Generate a migration
${indent}${chalk.gray.italic(`${this.config.packageManager} run db:generate`)}

${indent}${chalk.yellow('⚠ The regenerate restored the template schema, so the migration can drop columns that you added.')}
${indent}${chalk.yellow('  To keep a column, add it back to src/schemas.ts before you generate.')}
${indent}${chalk.yellow(`  To remove a migration that you did not apply: ${this.config.packageManager} run db:drop`)}`

    const pgMessage = regenerate
      ? `3) ${generateMigration('     ')}

  4) Apply the migration
     ${chalk.gray.italic(`${this.config.packageManager} run db:migrate`)}

  5) Start the pipeline
     ${chalk.gray.italic(`${this.config.packageManager} run dev`)}`
      : `3) Apply migrations
     ${chalk.gray.italic(`${this.config.packageManager} run db:migrate`)}

  4) Start the pipeline
     ${chalk.gray.italic(`${this.config.packageManager} run dev`)}`

    // A regenerate changes the code, and without --build compose starts the old image
    const composeUp = regenerate
      ? 'docker compose --profile with-pipeline up --build'
      : 'docker compose --profile with-pipeline up'

    // The Postgres image applies only the migrations in migrations/, so a regenerate needs one before the build
    const dockerStart =
      regenerate && this.config.target === 'postgresql'
        ? `  2) ${generateMigration('    ')}

  3) Start collecting data
    ${chalk.gray.italic(composeUp)}`
        : `  2) Start collecting data
    ${chalk.gray.italic(composeUp)}`

    const clickhouseMessage = `3) Start the pipeline
     ${chalk.gray.italic(`${this.config.packageManager} run dev`)}`

    const message = `
  ${sep}

            ${title}

  ${sep}

  ${chalk.gray.bold("What's next?")}


${installFirst}${typegenFirst}  ${chalk.bold.yellow('⚡ QUICKSTART')}

  1) Enter the project folder
    ${chalk.gray.italic(`cd ${this.config.projectFolder}`)}

${dockerStart}


  ${chalk.bold.blue('💻 DEVELOPMENT')}

  1) Enter the project folder
     ${chalk.gray.italic(`cd ${this.config.projectFolder}`)}

  2) Start your ${targetTypes.find((t) => t.value === this.config.target)?.name} database
     ${chalk.gray.italic('docker compose up -d')}

  ${this.config.target === 'postgresql' ? pgMessage : clickhouseMessage}

${configNote}
  ${chalk.gray('Need help? Check our documentation at')} ${chalk.bold.gray.underline('https://docs.sqd.dev/en/sdk/pipes-sdk')}`

    return message
  }

  static async fromFile(filePath: string, options: InitOptions = {}): Promise<InitHandler> {
    const config = InitHandler.parseConfig(readFileSync(filePath, 'utf8'))
    refuseNestedProject(filePath, config.projectFolder)

    return InitHandler.fromConfig(config, options)
  }

  static async fromJson(jsonString: string, options: InitOptions = {}): Promise<InitHandler> {
    return InitHandler.fromConfig(InitHandler.parseConfig(jsonString), options)
  }

  // A config file can name events, instructions and arguments that the ABI or IDL does not have. The prompt reads them from the ABI or IDL.
  private static async fromConfig(config: Config<NetworkType>, options: InitOptions): Promise<InitHandler> {
    refuseMissingPipeId(config)
    await prepareConfig(config)
    await checkContractInputs(config, new SqdAbiService())

    return new InitHandler(config, options)
  }

  static parseConfig(jsonString: string): Config<NetworkType> {
    return configJsonSchema.parse(JSON.parse(jsonString))
  }

  static jsonSchema() {
    const { $schema, ...rest } = z.toJSONSchema(configJsonSchemaRaw) as Record<string, unknown>
    const schema = { $schema, $id: CONFIG_SCHEMA_URL, title: 'Subsquid Pipes CLI configuration', ...rest }
    console.log(JSON.stringify(schema, null, 2))
  }
}

/** A failed step can carry several errors, such as typegen failures together with another error. */
function errorsOf(error: Error): unknown[] {
  return error instanceof AggregateError ? error.errors : [error]
}

/**
 * A saved config gives `projectFolder` relative to the folder that init ran in, above the project. Run inside
 * the project, the same command would make a second project inside the first one.
 */
function refuseNestedProject(filePath: string, projectFolder: string): void {
  const configPath = path.resolve(filePath)
  const configFolder = path.dirname(configPath)

  if (path.basename(configPath) !== PIPE_CONFIG_FILENAME || path.isAbsolute(projectFolder)) {
    return
  }

  // The folder that init ran in, if this config is the saved config of the project around it
  const depth = path
    .normalize(projectFolder)
    .split(path.sep)
    .filter((part) => part !== '' && part !== '.').length
  const runFolder = path.resolve(configFolder, ...Array<string>(depth).fill('..'))
  const savedHere = path.resolve(runFolder, projectFolder) === configFolder
  const target = path.relative(configFolder, path.resolve(projectFolder))
  const outside = target === '..' || target.startsWith(`..${path.sep}`) || path.isAbsolute(target)
  const insideProject = target !== '' && !outside

  if (!savedHere || !insideProject || !isPipesProject(configFolder)) {
    return
  }

  const cd = shellQuote(path.relative(process.cwd(), runFolder))
  const command = `cd ${cd} && pipes init --config ${shellQuote(path.relative(runFolder, configPath))} --force`

  throw new NestedProjectError(filePath, projectFolder, command)
}

/** A folder that init made: its package.json depends on the SDK. Another Node project can have a new config. */
function isPipesProject(folder: string): boolean {
  const packageJsonPath = path.join(folder, 'package.json')

  if (!existsSync(packageJsonPath)) {
    return false
  }

  try {
    const packageJson = JSON.parse(readFileSync(packageJsonPath, 'utf8')) as { dependencies?: Record<string, string> }

    return packageJson.dependencies?.['@subsquid/pipes'] !== undefined
  } catch {
    return false
  }
}

function shellQuote(value: string): string {
  return /^[\w./-]+$/.test(value) ? value : `'${value.replaceAll("'", "'\\''")}'`
}

/**
 * A config with no `pipeId` gets a new id. In a folder with a pipes project, the pipe would then leave the cursor of
 * the target behind and index again into the same tables. Only the user knows if that is the intent.
 */
function refuseMissingPipeId(config: Config<NetworkType>): void {
  if (config.pipeId !== undefined) {
    return
  }

  const savedConfig = new ProjectWriter(config.projectFolder).readFileIfExists(PIPE_CONFIG_FILENAME)
  if (savedConfig === undefined) {
    return
  }

  const savedConfigPath = path.join(config.projectFolder, PIPE_CONFIG_FILENAME)

  throw new PipeIdRequiredError(savedConfigPath, savedPipeId(savedConfig))
}

function savedPipeId(savedConfig: string): string | undefined {
  try {
    const pipeId = (JSON.parse(savedConfig) as { pipeId?: unknown } | null)?.pipeId

    return typeof pipeId === 'string' && pipeId !== '' ? pipeId : undefined
  } catch {
    return undefined
  }
}
