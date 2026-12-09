import { z } from 'zod'

import { getTemplateDirname } from '~/utils/fs.js'
import { TemplateReader } from '~/utils/template-reader.js'

import { extractCreateTableNames } from '../../../../builders/target-builder/shared.js'
import { BlockRangeSchema } from '../../../contract-params.js'
import { defineTemplate } from '../../../define-template.js'

const templateReader = new TemplateReader(getTemplateDirname('svm'), 'token-balances')

const defaults = {
  range: { from: '372,195,730' },
}

// The range line of templates/transformer.ts, which render() replaces
const templateRange = `range: { from: '${defaults.range.from}' },`

export const TokenBalancesTemplateParamsSchema = z
  .object({
    range: BlockRangeSchema.default(defaults.range).describe('Slot range to index'),
  })
  .strict()
export type TokenBalancesTemplateParams = z.infer<typeof TokenBalancesTemplateParamsSchema>

export function renderTransformer(params: TokenBalancesTemplateParams): string {
  const transformer = templateReader.readTransformer()

  if (!transformer.includes(templateRange)) {
    throw new Error(`templates/transformer.ts of tokenBalances has no line "${templateRange}"`)
  }

  const to = params.range.to === undefined ? '' : `, to: '${params.range.to}'`

  return transformer.replace(templateRange, `range: { from: '${params.range.from}'${to} },`)
}

export const tokenBalancesTemplate = defineTemplate({
  id: 'tokenBalances',
  name: 'Token Balances',
  networkType: 'svm',
  paramsSchema: TokenBalancesTemplateParamsSchema,
  defaultParams: defaults,
  async prompt(ctx) {
    return { range: await ctx.blockRange('Slot range') }
  },
  render: (params) => {
    const clickhouseTable = templateReader.readClickhouseTable()

    return {
      transformer: renderTransformer(params),
      postgresSchema: templateReader.readPgTable(),
      clickhouseTable,
      decoderIds: ['tokenBalances'],
      tables: extractCreateTableNames(clickhouseTable).map((table) => ({ decoderId: 'tokenBalances', table })),
    }
  },
})
