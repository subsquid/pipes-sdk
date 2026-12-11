import {
  ContractCodeNotVerifiedError,
  type ContractMetadata,
  ProgramIdlNotFoundError,
  type RawAbiEvent,
  type SqdAbiService,
} from '~/services/sqd-abi.js'
import type { Config, NetworkType, Target } from '~/types/init.js'

import { type ContractParams, referenceAddress } from '../templates/contract-params.js'
import { CLICKHOUSE_SIGN, columnKey, sameColumn } from './column-names.js'

export type ContractDataSource = Pick<SqdAbiService, 'getContractData'>

const wording = {
  evm: { source: 'contract ABI', interface: 'ABI', member: 'event', argument: 'parameter' },
  svm: { source: 'program IDL', interface: 'IDL', member: 'instruction', argument: 'argument' },
} satisfies Record<NetworkType, Record<string, string>>

type Wording = (typeof wording)[NetworkType]

/** The words of the messages, the name that connects a config field to a decoded field, and the target. */
type Rules = { w: Wording; key: (name: string) => string; target: Target }

export class ContractMismatchError extends Error {
  constructor(networkType: NetworkType, problems: string[]) {
    const w = wording[networkType]

    super(
      `The config does not match the ${w.source}:
${problems.map((p) => `  - ${p}`).join('\n')}
Use the ${w.member} and ${w.argument} names of the ${w.interface}.`,
    )
  }
}

/**
 * Compares the events (EVM) or instructions (Solana) of a config with the ABI or IDL of the contract.
 * The table columns and types come from the config, and the rows come from the decoder, so a config
 * that does not agree with the ABI or IDL gives a column that stays empty.
 * The transformer reads each decoded field by its config name, so a name must be the ABI or IDL name.
 */
export async function checkContractInputs(config: Config<NetworkType>, source: ContractDataSource): Promise<void> {
  const rules = { w: wording[config.networkType], key: columnKey(config.target), target: config.target }
  const problems: string[] = []

  for (const { params } of config.templates) {
    const contracts = (params as { contracts?: ContractParams[] } | undefined)?.contracts
    if (!Array.isArray(contracts)) {
      continue
    }

    for (const contract of contracts) {
      const known = await contractData(config, contract, source)
      if (known) {
        problems.push(...compare(contract, known, rules))
      }
    }
  }

  if (problems.length > 0) {
    throw new ContractMismatchError(config.networkType, problems)
  }
}

// An unchecked config can give a field name that the decoder does not have, and so an empty column.
// A contract with no ABI or IDL on chain is not checked: typegen then takes a local file, and its names are the truth.
async function contractData(
  config: Config<NetworkType>,
  contract: ContractParams,
  source: ContractDataSource,
): Promise<ContractMetadata | undefined> {
  try {
    const [known] = await source.getContractData(config.networkType, config.defaultNetwork, [
      referenceAddress(contract),
    ])

    return known
  } catch (error) {
    const cause = error instanceof Error ? error.message : String(error)
    const noInterface = error instanceof ProgramIdlNotFoundError || error instanceof ContractCodeNotVerifiedError

    if (noInterface) {
      console.warn(`${cause} The config of ${contract.contractName} was not checked against it.`)

      return undefined
    }

    throw new Error(
      `Could not read the ${wording[config.networkType].interface} of ${contract.contractName} to check the config: ${cause}\nRun the same command again.`,
    )
  }
}

function compare(contract: ContractParams, known: ContractMetadata, rules: Rules): string[] {
  const { w } = rules
  const problems: string[] = []

  for (const member of contract.contractEvents) {
    const where = `${contract.contractName}.${member.name}`
    const candidates = known.contractEvents.filter((e) => e.name === member.name)

    if (candidates.length === 0) {
      const available = [...new Set(known.contractEvents.map((e) => e.name))].sort().join(', ')
      problems.push(`${contract.contractName}: no ${w.member} "${member.name}". The ${w.interface} has: ${available}`)
      continue
    }

    // evm-typegen exports an overloaded event only by its full signature, and the generated decoder uses the name.
    if (candidates.length > 1) {
      problems.push(
        `${where}: the ${w.interface} has ${candidates.length} ${w.member}s with this name. The CLI cannot decode an overloaded ${w.member}.`,
      )
      continue
    }

    const inputProblems = compareInputs(member, candidates[0]!, rules)
    problems.push(...inputProblems.map((problem) => `${where}: ${problem}`))
  }

  return problems
}

function compareInputs(member: RawAbiEvent, known: RawAbiEvent, { w, key, target }: Rules): string[] {
  // The decoder writes every field of the event into the row, so these checks also apply to the fields
  // that the config does not select. columnProblems checks the selected fields.
  const knownCollisions = sameColumn(known.inputs, key)
  if (knownCollisions.length > 0) {
    return knownCollisions.map(
      ({ names, column }) =>
        `the ${w.interface} ${w.argument}s ${names} give the same column "${column}". The CLI cannot store this ${w.member}.`,
    )
  }

  const sign = known.inputs.find((input) => target === 'clickhouse' && key(input.name) === CLICKHOUSE_SIGN)
  if (sign) {
    return [
      `the ${w.interface} ${w.argument} "${sign.name}" gives the column "sign", which ClickHouse uses to collapse rows. The CLI cannot store this ${w.member}.`,
    ]
  }

  const knownByName = new Map(known.inputs.map((input) => [input.name, input]))
  const unknown: string[] = []
  const problems: string[] = []

  for (const input of member.inputs) {
    const match = knownByName.get(input.name)
    if (!match) {
      unknown.push(`"${input.name}"`)
      continue
    }

    // The column type comes from the config type, so a smaller type cannot store the decoded value.
    if (canonicalType(match.type) !== canonicalType(input.type)) {
      problems.push(`${w.argument} "${input.name}" has type ${input.type}, but the ${w.interface} gives ${match.type}`)
    }
  }

  if (unknown.length > 0) {
    const available = known.inputs.map((i) => i.name).join(', ')
    problems.unshift(`no ${w.argument} ${unknown.join(', ')}. The ${w.interface} has: ${available}`)
  }

  return problems
}

// Solidity reads `uint` and `int` as `uint256` and `int256`, also in an array type such as `uint[]`.
function canonicalType(type: string): string {
  return type.replace(/\b(u?int)\b/g, '$1256')
}
