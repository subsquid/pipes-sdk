import { execSync } from 'node:child_process'

import { COMMAND_MAX_BUFFER, commandOutput } from '~/utils/command-output.js'

/**
 * One typegen run: the contract, and the command that generates its types from the project folder.
 * `idlFileCommand` generates the same types from a local IDL file, for a program with no IDL on chain.
 */
export type TypegenRun = { address: string; command: string; idlFileCommand?: string }

export type TypegenFailure = TypegenRun & { cause: string }

// Typegen gives each instruction the Anchor discriminator when the IDL has none, and the pipe then matches no instruction.
export const NON_ANCHOR_IDL_NOTE =
  'For a program that is not built with Anchor, set the discriminators in the generated file to the ones of the program.'

/** Typegen failed for one or more contracts. The project does not compile without their types. */
export class TypegenError extends Error {
  constructor(readonly failures: TypegenFailure[]) {
    const lines = failures.map(({ address, cause }) => `  - ${address}: ${cause}`)
    const idlFileCommands = failures.flatMap(({ idlFileCommand }) => (idlFileCommand ? [`  ${idlFileCommand}`] : []))
    const idlFileHint =
      idlFileCommands.length > 0
        ? [
            'If a program has no IDL on chain, get its IDL JSON file and give the file to typegen:',
            ...idlFileCommands,
            NON_ANCHOR_IDL_NOTE,
          ]
        : []

    super(
      [
        'Could not generate the contract types. The project does not compile without them.',
        ...lines,
        'Fix the cause, then run these commands in the project folder:',
        ...failures.map(({ command }) => `  ${command}`),
        ...idlFileHint,
      ].join('\n'),
    )
    this.name = 'TypegenError'
  }
}

/**
 * Runs each typegen command in `projectPath`, and throws one `TypegenError` for all the commands that fail.
 * `failed` holds the contracts that failed before typegen could run, for the same error.
 */
export function runTypegen(projectPath: string, runs: TypegenRun[], failed: TypegenFailure[] = []): void {
  const failures: TypegenFailure[] = [...failed]

  // `npx --package=<cli> pipes` sets npm_config_package, and a nested npx then runs that package, not typegen.
  const { npm_config_package: _, ...env } = process.env

  for (const run of runs) {
    try {
      execSync(run.command, { cwd: projectPath, stdio: 'pipe', maxBuffer: COMMAND_MAX_BUFFER, env })
    } catch (error) {
      failures.push({ ...run, cause: typegenCause(error) })
    }
  }

  if (failures.length > 0) {
    throw new TypegenError(failures)
  }
}

/**
 * The reason a typegen command failed. The SQD typegen tools log JSON lines, and an error line has
 * level 5 or more with the error in `err`. Other tools print plain text. When npx cannot get the
 * tool, npm prints `npm error` lines.
 */
export function typegenCause(error: unknown): string {
  const { stdout, stderr } = commandOutput(error)
  const lines = `${stdout}\n${stderr}`
    .split('\n')
    .map((line) => line.trim())
    .filter((line) => line.length > 0)

  const logged = lines.map(loggedError).filter((cause) => cause !== undefined)
  if (logged.length > 0) {
    return logged[logged.length - 1]!
  }

  const plain = lines.filter((line) => !line.startsWith('{'))
  const npm = npmSummary(plain)
  if (npm !== undefined) {
    return npm
  }

  if (plain.length > 0) {
    return plain[plain.length - 1]!
  }

  return error instanceof Error ? error.message : String(error)
}

const NPM_LINE = /^npm (error|ERR!) /
const NPM_FIELD = /^npm (error|ERR!) (code|errno|syscall|path|dest) /

/**
 * npm prints fields such as `code` first, then a summary line, then details and a log footer.
 * The last line is not the reason, so take the summary line.
 */
function npmSummary(lines: string[]): string | undefined {
  return lines.find((line) => NPM_LINE.test(line) && !NPM_FIELD.test(line))
}

type LogEntry = { level?: unknown; msg?: unknown; err?: { message?: unknown; stack?: unknown } }

function loggedError(line: string): string | undefined {
  let parsed: unknown
  try {
    parsed = JSON.parse(line)
  } catch {
    return
  }

  // A line can be valid JSON that is not a log entry, such as `null` or `5`.
  if (typeof parsed !== 'object' || parsed === null) {
    return
  }

  const entry = parsed as LogEntry
  if (typeof entry.level !== 'number' || entry.level < 5) {
    return
  }

  const { err } = entry
  if (typeof err?.message === 'string') {
    return err.message
  }
  if (typeof err?.stack === 'string') {
    // The first line of a stack is `<name>: <message>`.
    return err.stack.split('\n')[0]!.replace(/^Error: /, '')
  }

  return typeof entry.msg === 'string' ? entry.msg : undefined
}
