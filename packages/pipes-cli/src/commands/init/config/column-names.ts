import type { RawAbiEvent } from '~/services/sqd-abi.js'
import type { Config, NetworkType, Target } from '~/types/init.js'

import { clickhouseColumn } from '../builders/target-builder/shared.js'

/**
 * The name that connects a field to its column. ClickHouse rows go through `toSnakeCaseKeys`,
 * so two names with the same column are the same field. Postgres rows keep the decoded names.
 */
export function columnKey(target: Target): (name: string) => string {
  return target === 'clickhouse' ? clickhouseColumn : (name) => name
}

/** The metadata fields that the transformer of a custom template writes into each row, next to the decoded fields. */
const metadataFields: Record<NetworkType, string[]> = {
  evm: ['blockNumber', 'txHash', 'logIndex', 'timestamp', 'contractAddress'],
  svm: ['blockNumber', 'transactionIndex', 'signature', 'instructionAddress', 'programId', 'timestamp'],
}

/** The `sign` column of a ClickHouse `CollapsingMergeTree`. A decoded field with this column would replace the sign. */
export const CLICKHOUSE_SIGN = 'sign'

const member = { evm: 'event', svm: 'instruction' } satisfies Record<NetworkType, string>

export class ColumnConflictError extends Error {
  constructor(problems: string[]) {
    super(`The config has fields that the table cannot store:
${problems.map((p) => `  - ${p}`).join('\n')}`)
  }
}

/** Groups the names that give the same column. */
export function sameColumn(
  inputs: RawAbiEvent['inputs'],
  key: (name: string) => string,
): { names: string; column: string }[] {
  const namesByColumn = new Map<string, string[]>()
  for (const { name } of inputs) {
    const column = key(name)
    namesByColumn.set(column, [...(namesByColumn.get(column) ?? []), name])
  }

  return [...namesByColumn]
    .filter(([, names]) => names.length > 1)
    .map(([column, names]) => ({ names: names.map((n) => `"${n}"`).join(', '), column }))
}

/** The decoded fields of an event or instruction that its table stores. */
export function storedInputs<I extends { name: string }>(inputs: I[], networkType: NetworkType, target: Target): I[] {
  const metadataField = metadataFieldOf(networkType, target)

  return inputs.filter((input) => metadataField(input.name) === undefined)
}

/**
 * Finds the fields of custom contracts that the table cannot store. The row keeps the metadata value of a field such as
 * `timestamp`, so the table drops the event field of that name, with a warning. The config keeps it, because decoder
 * grouping and the ABI and IDL checks read the full event.
 */
export function columnProblems(
  contracts: { contractName: string; contractEvents?: RawAbiEvent[] }[],
  config: Config<NetworkType>,
): string[] {
  const metadataField = metadataFieldOf(config.networkType, config.target)
  const problems: string[] = []

  for (const contract of contracts) {
    for (const event of contract.contractEvents ?? []) {
      const where = `${contract.contractName}.${event.name}`
      warnMetadataFields(event, metadataField, where)
      problems.push(...conflicts(storedInputs(event.inputs, config.networkType, config.target), config, where))
    }
  }

  return problems
}

function metadataFieldOf(networkType: NetworkType, target: Target): (name: string) => string | undefined {
  const key = columnKey(target)
  const metadata = new Map(metadataFields[networkType].map((field) => [key(field), field]))

  return (name) => metadata.get(key(name))
}

function warnMetadataFields(
  event: RawAbiEvent,
  metadataField: (name: string) => string | undefined,
  where: string,
): void {
  for (const input of event.inputs) {
    const field = metadataField(input.name)
    if (field !== undefined) {
      console.warn(
        `${where}: the field "${input.name}" has the column of the metadata field "${field}", so the table does not store it.`,
      )
    }
  }
}

function conflicts(stored: RawAbiEvent['inputs'], config: Config<NetworkType>, where: string): string[] {
  const key = columnKey(config.target)
  const problems = sameColumn(stored, key).map(
    ({ names, column }) => `${where}: the fields ${names} give the column "${column}". Keep one of them.`,
  )

  const sign = stored.find((input) => config.target === 'clickhouse' && key(input.name) === CLICKHOUSE_SIGN)
  if (sign) {
    problems.push(
      `${where}: the field "${sign.name}" gives the column "sign", which ClickHouse uses to collapse rows. The CLI cannot store this ${member[config.networkType]}.`,
    )
  }

  return problems
}
