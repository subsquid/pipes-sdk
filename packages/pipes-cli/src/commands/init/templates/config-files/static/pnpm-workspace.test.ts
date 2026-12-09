import { describe, expect, it } from 'vitest'

import { mergePnpmWorkspace, pnpmWorkspaceTemplate } from './pnpm-workspace.js'

it('allows and skips the same build scripts for pnpm 10 and pnpm 11', () => {
  expect(pnpmWorkspaceTemplate).toMatchInlineSnapshot(`
    "onlyBuiltDependencies:
      - bufferutil
      - es5-ext
      - esbuild
      - keccak
      - utf-8-validate
    ignoredBuiltDependencies:
      - better-sqlite3
    allowBuilds:
      bufferutil: true
      es5-ext: true
      esbuild: true
      keccak: true
      utf-8-validate: true
      better-sqlite3: false
    "
  `)
})

describe('mergePnpmWorkspace', () => {
  it('writes the template when there is no file', () => {
    expect(mergePnpmWorkspace(undefined)).toBe(pnpmWorkspaceTemplate)
  })

  it('keeps the release-age exceptions that pnpm wrote, and replaces the build settings', () => {
    const existing = `onlyBuiltDependencies:
  - keccak
allowBuilds:
  keccak: true
minimumReleaseAgeExclude:
  - '@subsquid/pipes@1.0.0-beta.14'
`

    expect(mergePnpmWorkspace(existing)).toBe(`${pnpmWorkspaceTemplate}minimumReleaseAgeExclude:
  - '@subsquid/pipes@1.0.0-beta.14'
`)
  })

  it('keeps a list at column 0, a comment and a quoted key with their setting', () => {
    const existing = `"minimumReleaseAge": 1440
# Packages that are newer than one day
minimumReleaseAgeExclude:
- '@subsquid/pipes@1.0.0-beta.14'
ignoredBuiltDependencies:
  - better-sqlite3
`

    expect(mergePnpmWorkspace(existing)).toBe(`${pnpmWorkspaceTemplate}"minimumReleaseAge": 1440
# Packages that are newer than one day
minimumReleaseAgeExclude:
- '@subsquid/pipes@1.0.0-beta.14'
`)
  })

  // The merge keeps whole top-level lines, so a flow mapping or a second document would give invalid YAML
  it('refuses a file that is not in block style', () => {
    for (const existing of [
      '{minimumReleaseAgeExclude: [foo], sharedWorkspaceLockfile: false}\n',
      '---\nminimumReleaseAge: 1440\n',
    ]) {
      expect(() => mergePnpmWorkspace(existing)).toThrow(/cannot merge pnpm-workspace.yaml/)
    }
  })

  it('writes the template when the file has only generated settings', () => {
    expect(mergePnpmWorkspace(pnpmWorkspaceTemplate)).toBe(pnpmWorkspaceTemplate)
  })
})
