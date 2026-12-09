import path from 'node:path'

import type { ProjectWriter } from '~/utils/project-writer.js'

export type CreateFileCall = { relativePath: string; content: string }
export type CopyFileCall = { absoluteSourcePath: string; relativeTargetPath: string }

export class FakeProjectWriter {
  readonly createFileCalls: CreateFileCall[] = []
  readonly createFileIfAbsentCalls: CreateFileCall[] = []
  readonly copyFileCalls: CopyFileCall[] = []
  readonly executeCommandCalls: string[] = []
  /** The stdout that `executeCommand` returns, by command */
  readonly commandStdout: Record<string, string> = {}
  private readonly projectAbsolutePath: string

  /** @param existingFiles the project files before the run, by relative path */
  constructor(
    projectFolder = '/tmp/fake-project',
    private readonly existingFiles: Record<string, string> = {},
  ) {
    this.projectAbsolutePath = path.resolve(projectFolder)
  }

  getAbsolutePath(): string {
    return this.projectAbsolutePath
  }

  createFile(relativePath: string, content: string): void {
    this.createFileCalls.push({ relativePath, content })
  }

  createFileIfAbsent(relativePath: string, content: string): void {
    this.createFileIfAbsentCalls.push({ relativePath, content })
  }

  readFileIfExists(relativePath: string): string | undefined {
    const created = this.createFileCalls.filter((call) => call.relativePath === relativePath).at(-1)

    return created?.content ?? this.existingFiles[relativePath]
  }

  copyFile(absoluteSourcePath: string, relativeTargetPath: string): void {
    this.copyFileCalls.push({ absoluteSourcePath, relativeTargetPath })
  }

  executeCommand(command: string): Promise<{ stdout: string; stderr: string }> {
    this.executeCommandCalls.push(command)

    return Promise.resolve({ stdout: this.commandStdout[command] ?? '', stderr: '' })
  }

  asProjectWriter(): ProjectWriter {
    return this as unknown as ProjectWriter
  }
}
