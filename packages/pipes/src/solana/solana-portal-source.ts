import { portalStreamOf } from '~/core/portal-stream-factory.js'
import * as solana from '~/portal-client/query/solana.js'

import { Outputs } from '../core/index.js'
import { SolanaQueryBuilder, solanaQuery } from './solana-query-builder.js'

export type SolanaFieldSelection = solana.FieldSelection

export type SolanaOutputs = Outputs<solana.FieldSelection, SolanaQueryBuilder<any>>

export const solanaPortalStream = portalStreamOf<SolanaQueryBuilder<any>>({
  query: () => solanaQuery().addFields({ block: { hash: true, number: true } }),
})
