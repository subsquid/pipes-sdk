/** Children may print more than the 1 MiB default of `exec` and `execSync`. Past the limit, Node stops the child. */
export const COMMAND_MAX_BUFFER = 64 * 1024 * 1024

/** The output of a failed child process. `exec` and `execSync` put it on the error, not in the error message. */
export function commandOutput(error: unknown): { stdout: string; stderr: string } {
  const { stdout, stderr } = (error ?? {}) as { stdout?: unknown; stderr?: unknown }

  return { stdout: streamText(stdout), stderr: streamText(stderr) }
}

function streamText(stream: unknown): string {
  return stream == null ? '' : String(stream).trim()
}
