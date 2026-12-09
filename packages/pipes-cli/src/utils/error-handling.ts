import chalk from 'chalk'
import { ZodError, type z } from 'zod'

function formatIssue(issue: z.core.$ZodIssue): string {
  const path = chalk.cyan(`\`${issue.path.join('.')}\``)

  if (issue.code === 'invalid_value') {
    return `${chalk.bold('Invalid value for')} ${path}. Expected one of: ${chalk.yellow(issue.values.join(', '))}`
  }

  if (issue.path.length === 0) {
    return issue.message
  }

  // An SDK message ends with a line that links to the docs: keep the path on the first line
  const [firstLine, ...otherLines] = issue.message.split('\n')

  return [`${firstLine} ${chalk.gray('at')} ${path}`, ...otherLines].join('\n')
}

export function formatError(error: unknown): string {
  let message: string | undefined = undefined

  if (error instanceof ZodError) {
    message = error.issues.map(formatIssue).join('\n')
  } else if (error instanceof Error) {
    message = error.message
  } else if (typeof error === 'string') {
    message = error
  }

  return message
    ? `${chalk.gray('[🦑 PIPES SDK]')} ${chalk.red('✗ Error:')} ${message}`
    : 'An unexpected error occurred'
}

export function withErrorHandling(fn: (options: any) => Promise<void>) {
  return async (options: any) => {
    try {
      await fn(options)
    } catch (error) {
      // Ctrl-C surfaces from @inquirer as ExitPromptError — exit quietly like a
      // normal SIGINT instead of printing it as an error.
      if (error instanceof Error && error.name === 'ExitPromptError') {
        process.exit(130)
      }

      console.log('')
      console.log(formatError(error))
      console.log('')
      process.exit(1)
    }
  }
}
