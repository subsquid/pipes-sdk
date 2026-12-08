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
