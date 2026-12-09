import chalk from 'chalk'
import ora from 'ora'

// ora animates only on an interactive terminal. In a log or a pipe, each frame would stay in the output.
export function createSpinner(message: string, stream: NodeJS.WriteStream = process.stdout) {
  return ora({
    prefixText: chalk.gray(`[🦑 PIPES SDK]`),
    text: message,
    stream,
    discardStdin: false,
  })
}
