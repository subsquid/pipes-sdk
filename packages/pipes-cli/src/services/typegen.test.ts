import { tmpdir } from 'node:os'

import { test as base, describe, expect, it, vi } from 'vitest'

import { NON_ANCHOR_IDL_NOTE, TypegenError, runTypegen } from './typegen.js'

// A command that prints `output` and exits 1, as a failed typegen does.
function failing(output: string): string {
  return `node -e 'process.stdout.write(${JSON.stringify(output)}); process.exit(1)'`
}

function thrownBy(fn: () => void): TypegenError {
  try {
    fn()
  } catch (error) {
    if (error instanceof TypegenError) {
      return error
    }
    throw error
  }

  throw new Error('no TypegenError')
}

// The error line that `solana-typegen` logs for a program with no Anchor IDL.
const noIdlLine = JSON.stringify({
  level: 5,
  ns: 'sqd:solana-typegen',
  err: {
    stack:
      'Error: Failed to fetch IDL for 675kPX from explorer: Error: Error fetching IDL\n    at read (main.js:94:19)',
  },
})

// The CLI runs as `npx --package=@subsquid/pipes-cli pipes`, which sets npm_config_package.
const underNpxPackage = base.extend<{ npxPackage: string }>({
  npxPackage: async ({}, use) => {
    vi.stubEnv('npm_config_package', '@subsquid/pipes-cli')
    await use('@subsquid/pipes-cli')
    vi.unstubAllEnvs()
  },
})

describe('runTypegen', () => {
  it('passes when every command passes', () => {
    expect(() => runTypegen(tmpdir(), [{ address: 'a', command: 'node -e 0' }])).not.toThrow()
  })

  underNpxPackage('does not pass npm_config_package to the command, so a nested npx runs typegen', ({ npxPackage }) => {
    const command = `node -e 'process.exit(process.env.npm_config_package ? 1 : 0)'`

    expect(process.env['npm_config_package']).toBe(npxPackage)
    expect(() => runTypegen(tmpdir(), [{ address: 'a', command }])).not.toThrow()
  })

  it('reports a contract that failed before typegen, and runs the other commands', () => {
    const failed = [{ address: 'a', command: 'npx typegen a', cause: 'Could not read the ABI: down' }]
    const runs = [{ address: 'b', command: failing('boom\n') }]

    const error = thrownBy(() => runTypegen(tmpdir(), runs, failed))

    expect(error.failures.map(({ address, cause }) => `${address}: ${cause}`)).toEqual([
      'a: Could not read the ABI: down',
      'b: boom',
    ])
  })

  it('names the error that the typegen logged, not the failed command', () => {
    const info = JSON.stringify({ level: 2, msg: 'processing 675kPX' })
    const command = failing(`${info}\n${noIdlLine}\n`)

    const error = thrownBy(() => runTypegen(tmpdir(), [{ address: '675kPX', command }]))

    expect(error.failures).toEqual([
      { address: '675kPX', command, cause: 'Failed to fetch IDL for 675kPX from explorer: Error: Error fetching IDL' },
    ])
  })

  it('names the last line of plain output', () => {
    const command = failing('error: command-argument value x is invalid for argument abi\n')

    const error = thrownBy(() => runTypegen(tmpdir(), [{ address: 'a', command }]))

    expect(error.failures[0]?.cause).toBe('error: command-argument value x is invalid for argument abi')
  })

  it('names the npm summary line, not the details or the log footer, when npx cannot get the tool', () => {
    // npm 11 output for a package that is not in the registry.
    const npmOutput = [
      'npm error code E404',
      'npm error 404 Not Found - GET https://registry.npmjs.org/nope - Not found',
      'npm error 404',
      "npm error 404  The requested resource 'nope@*' could not be found or you do not have permission to access it.",
      'npm error 404',
      'npm error 404 Note that you can also install from a',
      'npm error 404 tarball, folder, http url, or git url.',
      'npm error A complete log of this run can be found in: /home/u/.npm/_logs/debug-0.log',
    ].join('\n')
    const command = failing(`${npmOutput}\n`)

    const error = thrownBy(() => runTypegen(tmpdir(), [{ address: 'a', command }]))

    expect(error.failures[0]?.cause).toBe('npm error 404 Not Found - GET https://registry.npmjs.org/nope - Not found')
  })

  it('reads past an output line that is JSON but not a log entry, and runs the next command', () => {
    const runs = [
      { address: 'a', command: failing('null\n5\nno IDL\n') },
      { address: 'b', command: failing('boom\n') },
    ]

    const error = thrownBy(() => runTypegen(tmpdir(), runs))

    expect(error.failures).toEqual([
      { ...runs[0]!, cause: 'no IDL' },
      { ...runs[1]!, cause: 'boom' },
    ])
  })

  it('passes a command that prints more than 1 MiB', () => {
    const command = `node -e 'process.stdout.write("x".repeat(2 * 1024 * 1024))'`

    expect(() => runTypegen(tmpdir(), [{ address: 'a', command }])).not.toThrow()
  })

  it('runs every command and reports all failures in one error', () => {
    const runs = [
      { address: 'a', command: failing(`${noIdlLine}\n`) },
      { address: 'b', command: 'node -e 0' },
      { address: 'c', command: failing('boom\n') },
    ]

    const error = thrownBy(() => runTypegen(tmpdir(), runs))

    expect(error.message).toBe(
      [
        'Could not generate the contract types. The project does not compile without them.',
        '  - a: Failed to fetch IDL for 675kPX from explorer: Error: Error fetching IDL',
        '  - c: boom',
        'Fix the cause, then run these commands in the project folder:',
        `  ${runs[0]!.command}`,
        `  ${runs[2]!.command}`,
      ].join('\n'),
    )
  })

  it('gives the command for a local IDL file when the run has one', () => {
    const runs = [
      {
        address: 'a',
        command: failing('boom\n'),
        idlFileCommand: 'npx --yes @subsquid/solana-typegen@latest src/contracts/ path/to/idl.json#a',
      },
    ]

    const error = thrownBy(() => runTypegen(tmpdir(), runs))

    expect(error.message.split('\n').slice(-3)).toEqual([
      'If a program has no IDL on chain, get its IDL JSON file and give the file to typegen:',
      '  npx --yes @subsquid/solana-typegen@latest src/contracts/ path/to/idl.json#a',
      NON_ANCHOR_IDL_NOTE,
    ])
  })
})
