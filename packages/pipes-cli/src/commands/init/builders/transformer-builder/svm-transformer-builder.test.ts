import crypto from 'node:crypto'

import { type MockInstance, afterAll, beforeAll, describe, expect, it, vi } from 'vitest'

import { Config } from '~/types/init.js'
import { ProjectWriter } from '~/utils/project-writer.js'

import { fixtures, whirlpoolContract } from '../../templates/test-fixtures.js'
import { TransformerBuilder } from './index.js'

describe('SVM Template Builder', () => {
  const projectWriter = new ProjectWriter('mock-folder')
  let spy: MockInstance

  beforeAll(() => {
    spy = vi.spyOn(crypto, 'randomBytes').mockImplementation(() => Buffer.from('a1b2c3d4', 'hex') as any)
  })

  afterAll(() => {
    spy.mockRestore()
  })

  it('should build index.ts file using custom template', async () => {
    const config: Config<'svm'> = {
      projectFolder: 'mock-folder',
      networkType: 'svm',
      defaultNetwork: 'ethereum-mainnet',
      templates: [fixtures.svmCustom([whirlpoolContract])],
      target: 'clickhouse',
      packageManager: 'pnpm',
    }

    const indexerContent = await new TransformerBuilder(config, projectWriter).render()

    expect(indexerContent).toMatchInlineSnapshot(`
      "import "dotenv/config";
      import { PipelineStoppedError } from "@subsquid/pipes";
      import { solanaInstructionDecoder, solanaPortalStream } from "@subsquid/pipes/solana";
      import { z } from "zod";
      import path from "node:path";
      import { clickhouseTarget } from "@subsquid/pipes/targets/clickhouse";
      import { createClient } from "@clickhouse/client";
      import { instructionMetadata, serializeJsonWithBigInt, toSnakeCaseKeysArray } from "./utils/index.js";
      import * as whirpoolProgram from "./contracts/0x0000000000000000000000000000000000000000/index.js";

      const env = z.object({
        CLICKHOUSE_USER: z.string(),
        CLICKHOUSE_PASSWORD: z.string(),
        CLICKHOUSE_URL: z.string(),
        CLICKHOUSE_DATABASE: z.string(),
        PORTAL_API_KEY: z.string().optional(),
      }).parse(process.env)

      const custom = solanaInstructionDecoder({
        range: { from: 'latest' },
        program: { ...whirpoolProgram, programId: "0x0000000000000000000000000000000000000000" },
        /**
         * Or pass every instruction of the program:
         * \`\`\`ts
         * instructions: whirpoolProgram.instructions,
         * \`\`\`
         */
        instructions: {
          Swap: whirpoolProgram.instructions.Swap,
        },
      }).pipe((instructions) => ({
        // Each row has the columns of its table. A new field needs a new column too.
        Swap: instructions.Swap.map((i) => {
          const fields = { ...i.instruction.data, ...i.instruction.accounts }

          return {
            amount0: fields.amount0,
            amount1: fields.amount1,
            sqrt_price_x96: fields.sqrt_price_x96,
            ...instructionMetadata(i),
          }
        }),
      }))

      export async function main() {
        await solanaPortalStream({
          id: 'a1b2c3d4',
          portal: { url: 'https://portal.sqd.dev/datasets/ethereum-mainnet', apiKey: env.PORTAL_API_KEY },
          outputs: {
            custom,
          },
        })
        .pipeTo(clickhouseTarget({
          client: createClient({
              username: env.CLICKHOUSE_USER,
              password: env.CLICKHOUSE_PASSWORD,
              url: env.CLICKHOUSE_URL,
              database: env.CLICKHOUSE_DATABASE,
              json: {
                  stringify: serializeJsonWithBigInt,
              },
              clickhouse_settings: {
                  date_time_input_format: 'best_effort',
                  date_time_output_format: 'iso',
                  output_format_json_named_tuples_as_objects: 1,
                  output_format_json_quote_64bit_floats: 1,
                  output_format_json_quote_64bit_integers: 1,
                  // ClickHouse skips unknown fields by default. Then a table without a new column drops its values with no error.
                  input_format_skip_unknown_fields: 0,
              },
          }),
          onStart: async ({ store }) => {
            const migrationsDir = path.join(process.cwd(), 'migrations')
            await store.executeFiles(migrationsDir)
          },
          onData: async ({ data, store }) => {
            await store.insert({
              table: 'whirpool_swap',
              values: toSnakeCaseKeysArray(data.custom.Swap),
              format: 'JSONEachRow',
            });
          },
          onRollback: async ({ safeCursor, store }) => {
            await store.removeRowsAfter(safeCursor, {
              tables: [
                'whirpool_swap',
              ],
            });
          },
        }))
      }

      void main().catch((error) => {
        // A stop on SIGINT or SIGTERM is not a failure. Exit now, because an open database pool can keep the process alive.
        if (error instanceof PipelineStoppedError) {
          process.exit(0)
        }

        throw error
      })
      "
    `)
  })

  it('should build index.ts file using token-balances template', async () => {
    const config: Config<'svm'> = {
      projectFolder: 'mock-folder',
      networkType: 'svm',
      defaultNetwork: 'solana-mainnet',
      templates: [fixtures.tokenBalances()],
      target: 'postgresql',
      packageManager: 'pnpm',
    }

    const indexerContent = await new TransformerBuilder(config, projectWriter).render()

    expect(indexerContent).toMatchInlineSnapshot(`
      "import "dotenv/config";
      import { PipelineStoppedError } from "@subsquid/pipes";
      import { solanaPortalStream, solanaQuery } from "@subsquid/pipes/solana";
      import { z } from "zod";
      import { chunkForInsert, drizzleTarget } from "@subsquid/pipes/targets/drizzle/node-postgres";
      import { drizzle } from "drizzle-orm/node-postgres";
      import { tokenBalancesTable } from "./schemas.js";

      const env = z.object({
        DB_CONNECTION_STR: z.string(),
        PORTAL_API_KEY: z.string().optional(),
      }).parse(process.env)

      interface TokenBalance {
        blockNumber: number
        blockHash: string
        blockTime: number
        transactionIndex: number
        account: string
        tokenAddress: string
        owner: string
        /** The balance in whole tokens, as an exact decimal string. The ClickHouse column keeps 18 decimals. */
        amount: string
      }

      /** Converts an amount in base units to an exact decimal string, for example 1078283579.67893402 */
      export function formatUnits(amount: bigint, decimals: number): string {
        if (decimals === 0) {
          return amount.toString()
        }

        const digits = amount.toString().padStart(decimals + 1, '0')
        const whole = digits.slice(0, -decimals)
        const fraction = digits.slice(-decimals).replace(/0+$/, '')

        return fraction === '' ? whole : \`\${whole}.\${fraction}\`
      }

      const tokenBalances = solanaQuery()
        .addFields({
          block: {
            number: true,
            hash: true,
            timestamp: true,
          },
          tokenBalance: {
            transactionIndex: true,
            account: true,
            preMint: true,
            postMint: true,
            postDecimals: true,
            preOwner: true,
            postOwner: true,
            postAmount: true,
          },
        })
        .addTokenBalanceRequest({
          range: { from: '372,195,730' },
          request: {
            // You can filter in that way. it is much faster, but the query has a limit of 5000 addresses
            // postMint: ['tokenMintAddress']
          },
        })
        .build()
        .pipe((data) =>
          data.flatMap((block) =>
            block.tokenBalances.map((balance): TokenBalance => {
              // A new account has only post fields. A closed account has only pre fields, and its balance is 0.
              const closed = balance.postMint == null
              const tokenAddress = closed ? balance.preMint : balance.postMint
              const owner = closed ? balance.preOwner : balance.postOwner
              const amount = balance.postAmount ?? 0n
              const decimals = balance.postDecimals ?? 0

              return {
                blockNumber: block.header.number,
                blockHash: block.header.hash,
                blockTime: block.header.timestamp,
                transactionIndex: balance.transactionIndex,
                account: balance.account.toString(),
                tokenAddress: tokenAddress?.toString() ?? '',
                owner: owner?.toString() ?? '',
                amount: formatUnits(amount, decimals),
              }
            }),
          ),
        )

      export async function main() {
        await solanaPortalStream({
          id: 'a1b2c3d4',
          portal: { url: 'https://portal.sqd.dev/datasets/solana-mainnet', apiKey: env.PORTAL_API_KEY },
          outputs: {
            tokenBalances,
          },
        })
        .pipeTo(drizzleTarget({
          // Let the process exit when idle pool connections are the only work left.
          db: drizzle({ connection: { connectionString: env.DB_CONNECTION_STR, allowExitOnIdle: true } }),
          tables: [
            tokenBalancesTable,
          ],
          onData: async ({ tx, data }) => {
            for (const values of chunkForInsert(data.tokenBalances)) {
              await tx.insert(tokenBalancesTable).values(values)
            }
          },
        }))
      }

      void main().catch((error) => {
        // A stop on SIGINT or SIGTERM is not a failure. Exit now, because an open database pool can keep the process alive.
        if (error instanceof PipelineStoppedError) {
          process.exit(0)
        }

        throw error
      })
      "
    `)
  })

  // TODO: implement this test once we have more than one Solana template
  it('should build index.ts combining multiple pipe templates', () => {})
})
