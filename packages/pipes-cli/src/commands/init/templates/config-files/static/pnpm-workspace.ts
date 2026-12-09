const builtDependencies = ['bufferutil', 'es5-ext', 'esbuild', 'keccak', 'utf-8-validate']
// better-sqlite3 13 ships prebuilt binaries, but pnpm still runs node-gyp for it when its build is allowed
const skippedBuilds = ['better-sqlite3']

// pnpm 10 reads onlyBuiltDependencies; pnpm 11 ignores it, reads allowBuilds, and fails the install on any build it skips
export const pnpmWorkspaceTemplate = `onlyBuiltDependencies:
${builtDependencies.map((name) => `  - ${name}`).join('\n')}
ignoredBuiltDependencies:
${skippedBuilds.map((name) => `  - ${name}`).join('\n')}
allowBuilds:
${builtDependencies.map((name) => `  ${name}: true`).join('\n')}
${skippedBuilds.map((name) => `  ${name}: false`).join('\n')}
`

const generatedKeys = new Set(['onlyBuiltDependencies', 'ignoredBuiltDependencies', 'allowBuilds'])

/**
 * The generated settings, followed by the other top-level settings of the existing file.
 * pnpm writes some settings itself, such as `minimumReleaseAgeExclude`, and the lockfile needs them.
 */
export function mergePnpmWorkspace(existing: string | undefined): string {
  if (existing === undefined) {
    return pnpmWorkspaceTemplate
  }

  const kept = topLevelBlocks(existing).filter((block) => !generatedKeys.has(block.key))

  if (kept.length === 0) {
    return pnpmWorkspaceTemplate
  }

  const keptText = kept.map((block) => block.lines.join('\n').trimEnd()).join('\n')

  return `${pnpmWorkspaceTemplate}${keptText}\n`
}

type Block = { key: string; lines: string[] }

/** Splits YAML at its top-level keys. A comment, a blank line or a `- item` at column 0 stays with the key above it. */
function topLevelBlocks(yaml: string): Block[] {
  const blocks: Block[] = []

  for (const line of yaml.split('\n')) {
    const key = /^("[^"]*"|'[^']*'|[\w@$][^:\s]*)\s*:(\s|$)/.exec(line)?.[1]

    if (key !== undefined) {
      blocks.push({ key: unquote(key), lines: [line] })
      continue
    }

    const continuation = line === '' || /^[\s#]|^-(\s|$)/.test(line)

    if (!continuation) {
      throw new Error(
        `pipes init cannot merge pnpm-workspace.yaml: the line "${line}" is not a top-level setting. Write the file in YAML block style, with one "key:" line for each setting.`,
      )
    }

    blocks.at(-1)?.lines.push(line)
  }

  return blocks
}

function unquote(key: string): string {
  return key.replace(/^(['"])(.*)\1$/, '$2')
}
