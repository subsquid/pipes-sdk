import type { Config, NetworkType } from '~/types/init.js'
import type { ProjectWriter } from '~/utils/project-writer.js'

export type InitContext = {
  config: Config<NetworkType>
  projectName: string
  projectPath: string
  projectWriter: ProjectWriter
  /**
   * The target folder already exists and is a pipes project (has a saved config). Init regenerates into it only
   * with --force, and never deletes it on failure since it predates this run.
   */
  regenerate?: boolean
  /** This run created the target folder, so a failure may delete it. Set by the check-project-path stage. */
  createdFolder?: boolean
  /** Write into an existing project folder, and replace the generated files in it. */
  force?: boolean
  /**
   * RPC endpoint URL from the interactive prompt. In-memory only: written to
   * the generated .env, never serialized to pipes.config.json (it may embed
   * an API key). Absent on the --config / --config-id paths — the .env then
   * gets a blank RPC_URL= placeholder when config.rpcFallback is on.
   */
  rpcUrl?: string
  /** Warnings of the package manager install, to show after the spinner stops. */
  installWarnings?: string[]
}

export type InitStage = {
  id: string
  label: string
  /**
   * When true, a failure is non-fatal: the error is collected and surfaced, the
   * generated project is kept, and the pipeline continues. Used for stages that
   * shell out to the package manager (install, lint), which can fail for
   * environmental or registry reasons the user can resolve afterwards.
   */
  optional?: boolean
  run: (ctx: InitContext) => Promise<void>
}
