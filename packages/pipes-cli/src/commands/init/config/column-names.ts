import type { RawAbiEvent } from '~/services/sqd-abi.js'
import type { Config, NetworkType, Target } from '~/types/init.js'

import { clickhouseColumn } from '../builders/target-builder/shared.js'
import type { ContractParams } from '../templates/contract-params.js'

/**
 * The name that connects a field to its column. ClickHouse rows go through `toSnakeCaseKeys`,
 * so two names with the same column are the same field. Postgres rows keep the decoded names.
 */
export function columnKey(target: Target): (name: string) => string {
  return target === 'clickhouse' ? clickhouseColumn : (name) => name
}

/** The fields that `enrichEvents` writes into each row after the decoded fields. */
const metadataFields: Record<NetworkType, string[]> = {
  evm: ['blockNumber', 'txHash', 'logIndex', 'timestamp', 'contractAddress'],
  svm: ['blockNumber', 'transactionIndex', 'instructionAddress', 'programId', 'timestamp'],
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

/**
 * Makes each field of a custom template give its own column. The row keeps the metadata value of
 * a field such as `timestamp`, so the event field of that name is removed with a warning. Runs for every init path.
 */
export function prepareColumns(config: Config<NetworkType>): void {
  const key = columnKey(config.target)
  const metadata = new Map(metadataFields[config.networkType].map((field) => [key(field), field]))
  const metadataField = (name: string) => metadata.get(key(name))
  const problems: string[] = []

  for (const { params } of config.templates) {
    const contracts = (params as { contracts?: ContractParams[] } | undefined)?.contracts
    if (!Array.isArray(contracts)) {
      continue
    }

    for (const contract of contracts) {
      for (const event of contract.contractEvents ?? []) {
        const where = `${contract.contractName}.${event.name}`
        event.inputs = withoutMetadata(event, metadataField, where)
        problems.push(...conflicts(event, config, where))
      }
    }
  }

  if (problems.length > 0) {
    throw new ColumnConflictError(problems)
  }
}

function withoutMetadata(
  event: RawAbiEvent,
  metadataField: (name: string) => string | undefined,
  where: string,
): RawAbiEvent['inputs'] {
  return event.inputs.filter((input) => {
    const field = metadataField(input.name)
    if (field === undefined) {
      return true
    }

    console.warn(
      `${where}: the field "${input.name}" has the column of the metadata field "${field}", so the table does not store it.`,
    )

    return false
  })
}

function conflicts(event: RawAbiEvent, config: Config<NetworkType>, where: string): string[] {
  const key = columnKey(config.target)
  const problems = sameColumn(event.inputs, key).map(
    ({ names, column }) => `${where}: the fields ${names} give the column "${column}". Keep one of them.`,
  )

  const sign = event.inputs.find((input) => config.target === 'clickhouse' && key(input.name) === CLICKHOUSE_SIGN)
  if (sign) {
    problems.push(
      `${where}: the field "${sign.name}" gives the column "sign", which ClickHouse uses to collapse rows. The CLI cannot store this ${member[config.networkType]}.`,
    )
  }

  return problems
}
