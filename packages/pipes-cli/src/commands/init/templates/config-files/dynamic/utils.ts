import { NetworkType, Target } from '~/types/init.js'

export const snakeCaseUtilsTemplate = `export type SnakeCase<S extends string> =
  S extends \`\${infer H}\${infer T}\`
    ? \`\${H extends Lowercase<H> ? H : \`_\${Lowercase<H>}\`}\${SnakeCase<T>}\`
    : S

export type SnakeTopKeys<T> =
  T extends object
    ? { [K in keyof T as K extends string ? SnakeCase<K> : K]: T[K] }
    : T

export const toSnakeCaseKeys = <T extends object>(obj: T): SnakeTopKeys<T> => {
  const toSnake = (k: string) => k.replace(/[A-Z]/g, (m) => \`_\${m.toLowerCase()}\`)
  return Object.fromEntries(Object.entries(obj).map(([k, v]) => [toSnake(k), v])) as SnakeTopKeys<T>
}

export const toSnakeCaseKeysArray = <T extends object>(
  obj: T[],
): SnakeTopKeys<T>[] => {
  return obj.map((o) => toSnakeCaseKeys(o))
}

export function serializeJsonWithBigInt(obj: unknown): string {
  return JSON.stringify(obj, (_key, value) =>
    typeof value === 'bigint' ? value.toString() : value,
  )
}
`

export const evmEventEnricherUtilsTemplate = `
import type { DecodedEvent } from '@subsquid/pipes/evm'

/** The columns that each table of a custom contract stores next to the event parameters */
export interface EventMetadata {
  blockNumber: number
  txHash: string
  logIndex: number
  timestamp: number // unix seconds
}

export function eventMetadata(event: Pick<DecodedEvent, 'block' | 'rawEvent' | 'timestamp'>): EventMetadata {
  return {
    blockNumber: event.block.number,
    txHash: event.rawEvent.transactionHash,
    logIndex: event.rawEvent.logIndex,
    timestamp: event.timestamp.getTime() / 1000,
  }
}
`

export const svmEventEnricherUtilsTemplate = `
import type { DecodedInstruction } from '@subsquid/pipes/solana'

/** The columns that each table of a custom program stores next to the instruction arguments and accounts */
export interface InstructionMetadata {
  blockNumber: number
  transactionIndex: number
  /** The first signature of the transaction, which identifies it */
  signature: string
  instructionAddress: string
  programId: string
  timestamp: number // unix seconds
}

export function instructionMetadata(
  instruction: Pick<DecodedInstruction<unknown>, 'block' | 'transaction' | 'rawInstruction' | 'timestamp'>,
): InstructionMetadata {
  return {
    blockNumber: instruction.block.number,
    transactionIndex: instruction.transaction.transactionIndex,
    signature: instruction.transaction.signatures[0] ?? '',
    instructionAddress: instruction.rawInstruction.instructionAddress.join('.'),
    programId: instruction.rawInstruction.programId,
    timestamp: instruction.timestamp.getTime() / 1000,
  }
}
`

export function renderUtilsTemplate({ networkType, target }: { networkType: NetworkType; target: Target }) {
  const baseTemplate = (() => {
    switch (networkType) {
      case 'evm':
        return evmEventEnricherUtilsTemplate
      case 'svm':
        return svmEventEnricherUtilsTemplate
    }
  })()

  return target === 'clickhouse' ? snakeCaseUtilsTemplate + '\n' + baseTemplate : baseTemplate
}
