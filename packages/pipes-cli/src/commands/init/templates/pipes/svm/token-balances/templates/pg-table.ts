import { bigint, integer, numeric, pgTable, primaryKey, varchar } from 'drizzle-orm/pg-core'

export const tokenBalancesTable = pgTable(
  'token_balances',
  {
    blockNumber: integer().notNull(),
    blockHash: varchar({ length: 88 }).notNull(),
    blockTime: bigint({ mode: 'number' }).notNull(),
    transactionIndex: integer().notNull(),
    account: varchar({ length: 44 }).notNull(),
    tokenAddress: varchar({ length: 44 }).notNull(),
    owner: varchar({ length: 44 }).notNull(),
    amount: numeric().notNull(),
  },
  (table) => [
    primaryKey({
      columns: [table.blockNumber, table.transactionIndex, table.account],
    }),
  ],
)
