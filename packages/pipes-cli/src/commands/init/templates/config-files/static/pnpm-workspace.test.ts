import { expect, it } from 'vitest'

import { pnpmWorkspaceTemplate } from './pnpm-workspace.js'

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
