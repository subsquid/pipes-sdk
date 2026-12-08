import { describe, expect, it } from 'vitest'

import { TypegenError } from '~/services/typegen.js'

import { getTemplate } from '../../templates/registry.js'
import { makeTestContext } from '../testing/make-context.js'
import { generateTypesStage } from './generate-types.js'

const erc20 = getTemplate('evm', 'erc20Transfers')!
const erc20Params = { deployments: [{ address: '0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2', range: { from: '1' } }] }

// A template entry whose typegen fails, as a custom entry with a contract that has no ABI does.
function typegenFails(address: string) {
  const failure = { address, command: `typegen ${address}`, cause: 'no ABI' }
  const postSetup = () => {
    throw new TypegenError([failure])
  }

  return { template: { ...erc20, postSetup }, params: erc20Params }
}

describe('generateTypesStage', () => {
  it('is optional so a failed typegen does not discard the project', () => {
    expect(generateTypesStage.optional).toBe(true)
  })

  it('is a no-op (no shell-out) for templates without a postSetup hook', async () => {
    const { ctx } = makeTestContext({ templates: [{ template: erc20, params: erc20Params }] })

    await expect(generateTypesStage.run(ctx)).resolves.toBeUndefined()
  })

  it('reports the typegen failures of every template entry in one error', async () => {
    const { ctx } = makeTestContext({ templates: [typegenFails('0xa'), typegenFails('0xb')] })

    const error = await generateTypesStage.run(ctx).catch((e: unknown) => e)
    const commands = (error as TypegenError).failures.map(({ command }) => command)

    expect(error).toBeInstanceOf(TypegenError)
    expect(commands).toEqual(['typegen 0xa', 'typegen 0xb'])
  })

  it('keeps the typegen failures when another post-setup fails too', async () => {
    const boom = new Error('boom')
    const postSetup = () => {
      throw boom
    }
    const { ctx } = makeTestContext({
      templates: [typegenFails('0xa'), { template: { ...erc20, postSetup }, params: erc20Params }],
    })

    const error = await generateTypesStage.run(ctx).catch((e: unknown) => e)
    const [other, typegen] = (error as AggregateError).errors as [Error, TypegenError]
    const commands = typegen.failures.map(({ command }) => command)

    expect(error).toBeInstanceOf(AggregateError)
    expect(other).toBe(boom)
    expect(commands).toEqual(['typegen 0xa'])
    expect((error as AggregateError).message).toBe(`boom\n${typegen.message}`)
  })
})
