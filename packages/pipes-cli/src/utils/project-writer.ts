import { exec } from 'child_process'
import { copyFileSync, cpSync, existsSync, mkdirSync, readFileSync, statSync, writeFileSync } from 'fs'
import path from 'path'
import { promisify } from 'util'

import { TemplateFileNotFoundError, UnexpectedTemplateFileError } from '~/commands/init/init.errors.js'

import { COMMAND_MAX_BUFFER, commandOutput } from './command-output.js'

const execAsync = promisify(exec)

export class ProjectWriter {
  private readonly projectAbsolutePath: string
  constructor(projectFolder: string) {
    this.projectAbsolutePath = path.resolve(projectFolder)
  }

  getAbsolutePath() {
    return this.projectAbsolutePath
  }

  createFile(relativePath: string, content: string) {
    const filePath = path.join(this.projectAbsolutePath, relativePath)
    mkdirSync(path.dirname(filePath), { recursive: true })
    writeFileSync(filePath, content)
  }

  /** Writes the file only if it doesn't already exist, so regeneration keeps user edits. */
  createFileIfAbsent(relativePath: string, content: string) {
    const filePath = path.join(this.projectAbsolutePath, relativePath)
    if (existsSync(filePath)) return

    this.createFile(relativePath, content)
  }

  readFileIfExists(relativePath: string): string | undefined {
    const filePath = path.join(this.projectAbsolutePath, relativePath)

    return existsSync(filePath) ? readFileSync(filePath, 'utf8') : undefined
  }

  copyFile(absoluteSourcePath: string, relativeTargetPath: string) {
    const absoluteTargetFilePath = path.join(this.projectAbsolutePath, relativeTargetPath)

    if (!existsSync(absoluteSourcePath)) throw new TemplateFileNotFoundError(absoluteSourcePath)

    const sourceStat = statSync(absoluteSourcePath)

    if (sourceStat.isDirectory()) {
      cpSync(absoluteSourcePath, absoluteTargetFilePath, { recursive: true })
    } else if (sourceStat.isFile()) {
      mkdirSync(path.dirname(absoluteTargetFilePath), { recursive: true })
      copyFileSync(absoluteSourcePath, absoluteTargetFilePath)
    } else {
      throw new UnexpectedTemplateFileError(absoluteTargetFilePath)
    }
  }

  async executeCommand(command: string) {
    try {
      return await execAsync(command, {
        cwd: this.projectAbsolutePath,
        maxBuffer: COMMAND_MAX_BUFFER,
      })
    } catch (error) {
      // Package managers often write the real reason to stdout. Surface it
      // so "Command failed" isn't the whole story.
      const { stdout, stderr } = commandOutput(error)
      const output = [stderr, stdout].filter(Boolean).join('\n')
      const detail = output || (error as { message?: string }).message || 'unknown error'

      throw new Error(`\`${command}\` failed:\n${detail}`, { cause: error })
    }
  }
}
