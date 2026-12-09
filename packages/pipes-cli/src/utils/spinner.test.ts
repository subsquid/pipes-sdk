import { PassThrough } from 'node:stream'

import { expect, it } from 'vitest'

import { createSpinner } from './spinner.js'

it('writes no spinner frames to a stream that is not a terminal', async () => {
  const stream = new PassThrough()
  const chunks: string[] = []
  stream.on('data', (chunk) => chunks.push(String(chunk)))

  const spinner = createSpinner('Installing dependencies', stream as unknown as NodeJS.WriteStream)
  spinner.start()
  await new Promise((resolve) => setTimeout(resolve, 300))
  spinner.text = 'Linting project'
  await new Promise((resolve) => setTimeout(resolve, 300))
  spinner.succeed('done')

  const output = chunks.join('')
  const frames = output.match(/[⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏]/g) ?? []

  expect(frames).toEqual([])
})
