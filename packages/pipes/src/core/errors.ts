import { arrayify } from '~/internal/array.js'

import { formatNumber, joinLines } from './formatters.js'

const DOCS_BASE = 'https://docs.sqd.dev/en/sdk/pipes-sdk/errors'

export enum SdkErrorName {
  PipeConfiguration = 'PipeConfiguration',
  ForkHandling = 'ForkHandling',
  TargetConfiguration = 'TargetConfiguration',
  PortalContract = 'PortalContract',
  PipeShutdown = 'PipeShutdown',
}

export class PipeError extends Error {
  readonly code: string

  constructor(code: string, name: SdkErrorName, message: string | string[], options?: ErrorOptions) {
    super(joinLines([...arrayify(message), '', `See: ${DOCS_BASE}/${code}`]), options)
    this.code = code
    this.name = name
  }
}

// ─── Source errors (E0xxx) ────────────────────────────────────────────────────

/**
 * E0001: Thrown when a pipe has an empty or blank id, or a directly driven target has no cursor key.
 * Targets need a stable, unique ID to persist cursor state across restarts.
 */
export class DefaultPipeIdError extends PipeError {
  constructor() {
    super('E0001', SdkErrorName.PipeConfiguration, [
      'Pipe requires a non-empty id: targets persist progress under it.',
      'Set a stable, unique id in your pipe source options, or an explicit cursor id on a directly driven target:',
      '',
      '  evmPortalStream({ portal: "...", id: "my-pipe", outputs })',
    ])
  }
}

/**
 * E0002: Thrown when a block range is misconfigured (inverted range, invalid date usage, unresolvable timestamp, etc.).
 */
export class BlockRangeConfigurationError extends PipeError {
  constructor(message: string | string[]) {
    super('E0002', SdkErrorName.PipeConfiguration, message)
  }
}

/**
 * E0003: Thrown when an instruction decoder is built with an unusable instruction set: an
 * instruction that is not one of its `program`'s (a discriminator does not name its program, so
 * another program's instruction would decode this one's data), a `program` with no address,
 * an instruction with no discriminator (it would match every instruction of the program) or
 * with more than one (a malformed ABI entry — an instruction has exactly one), discriminators
 * of mixed widths across the decoder (a decoder covers one ABI, which is single-width), or two
 * instructions sharing a discriminator (Anchor discriminators are program-independent, so a
 * shared one decodes the same raw instruction under both keys).
 */
export class InstructionDecoderConfigurationError extends PipeError {
  constructor(message: string | string[]) {
    super('E0003', SdkErrorName.PipeConfiguration, message)
  }
}

/**
 * E0004: Thrown when an event decoder declares two entries that can match the same log: the same
 * topic0 and topic count, and no indexed parameter that both filter on disjoint values. A log goes to
 * one entry only, so the other would silently miss it.
 */
export class EventDecoderConfigurationError extends PipeError {
  constructor(message: string | string[]) {
    super('E0004', SdkErrorName.PipeConfiguration, message)
  }
}

/**
 * E0005: Thrown when the `shutdown` option of `pipeTo` is not a function, an options object or `false`,
 * or its `timeout` is not a positive duration such as `'30s'`, `'1m'` or `'2m 30s'`. The pipe does not start.
 */
export class ShutdownConfigurationError extends PipeError {
  constructor(message: string | string[]) {
    super('E0005', SdkErrorName.PipeConfiguration, message)
  }
}

/**
 * E0006: Thrown when a factory decoder resumes from a saved cursor, but the factory store does not hold the
 * factory events up to that cursor. The store was lost or replaced, and the pipe would drop the events of the
 * child contracts created in the missing blocks.
 */
export class FactoryStoreBehindError extends PipeError {
  constructor({
    storeState,
    neededBlocks,
    pipeId,
    location,
  }: {
    storeState: string
    neededBlocks: string
    pipeId: string
    location?: string
  }) {
    const store = location === undefined ? 'the factory store' : `the factory store ${location}`

    super('E0006', SdkErrorName.PipeConfiguration, [
      `The factory store ${storeState}, but the pipe needs ${neededBlocks} to resume.`,
      'The pipe would drop the events of the child contracts created in the missing blocks.',
      '',
      'Restore the factory store from a backup, or index again from the start of the range:',
      `  1. Stop all processes of the pipe "${pipeId}".`,
      "  2. Set each range of the pipe that starts at 'latest' to a fixed first block, such as the factory deployment block. From 'latest', a new run starts at the new head.",
      '  3. Delete the rows that the pipe wrote to the target. A cursor reset alone writes these rows again as duplicates.',
      `  4. Delete the saved cursor: by default, the row with the id "${pipeId}" in the sync table. If you set the cursor id or table (ClickHouse: \`settings\`, Postgres: \`settings.state\`), use these values.`,
      `  5. Delete ${store}, if no other pipe uses it.`,
      '  6. Start the pipe.',
    ])
  }
}

// ─── Fork handling errors (E1xxx) ─────────────────────────────────────────────

/**
 * E1001: Thrown when a fork is detected but the target does not implement fork handling.
 */
export class TargetForkNotSupportedError extends PipeError {
  constructor() {
    super('E1001', SdkErrorName.ForkHandling, [
      'A blockchain fork was detected, but the target does not support fork handling.',
      'Implement the resolveFork() method on your target to handle chain reorganizations.',
    ])
  }
}

/**
 * E1002: Thrown when the portal reports a fork without the canonical blocks the pipe needs to find the
 * common ancestor. The pipe stops rather than guess where to roll back to.
 */
export class MissingForkAncestorError extends PipeError {
  constructor({ block, portalMessage }: { block?: number; portalMessage?: string } = {}) {
    const at = block === undefined ? '' : ` at block ${formatNumber(block)}`

    super('E1002', SdkErrorName.ForkHandling, [
      `The portal reported a fork${at}, but sent no canonical blocks to find the common ancestor.`,
      ...(portalMessage ? [`The portal said: "${portalMessage}"`] : []),
      'The pipe stopped without rolling anything back.',
      '',
      'Report it against the portal. A restart resumes from the persisted cursor.',
    ])
  }
}

/**
 * E1003: Thrown when a fork is detected but the target resolveFork() returned null.
 */
export class ForkCursorMissingError extends PipeError {
  constructor() {
    super('E1003', SdkErrorName.ForkHandling, [
      'A blockchain fork was detected, but the target resolveFork() did not return a new cursor.',
      'A built-in target returns none when none of its retained blocks is canonical, or when the fork reaches below the finalized block, which is never rolled back.',
      'A custom resolveFork() must return the cursor to resume from after rolling back.',
    ])
  }
}

/**
 * E1005: Thrown when a fork is reported on `/finalized-stream`. Every block that stream delivers is
 * final, so a 409 there means the portal contradicted its own finality. The pipe stops without
 * rolling anything back — a finalized-only target has no rollback path by design.
 */
export class ForkOnFinalizedStreamError extends PipeError {
  constructor() {
    super('E1005', SdkErrorName.ForkHandling, [
      'A fork was reported on the finalized stream, where every delivered block is already final.',
      'The target commits only finalized data, so nothing was rolled back and the pipe stopped.',
      '',
      'Report this against the portal. To restart, rewind (or clear) the persisted cursor to a block',
      'the portal still considers canonical.',
    ])
  }
}

/**
 * E1006: Thrown when the portal delivers a block outside the window its request allows: at or below
 * a block it already delivered (a duplicate or an out-of-order block), below the requested
 * `fromBlock`, or above `toBlock`. The pipe stops before the block reaches any transformer or target
 * rather than write it twice or out of order (FM-16).
 */
export class PortalBlockOrderError extends PipeError {
  constructor({ block, previous, range }: { block: number; previous?: number; range: { from: number; to?: number } }) {
    super('E1006', SdkErrorName.PortalContract, [
      portalBlockOrderReason({ block, previous, range }),
      'Blocks must arrive in ascending order and inside the requested range. The pipe stopped',
      'before this block reached any transformer or target.',
      '',
      'Report it against the portal. A restart resumes from the persisted cursor.',
    ])
  }
}

function portalBlockOrderReason({
  block,
  previous,
  range,
}: {
  block: number
  previous?: number
  range: { from: number; to?: number }
}) {
  if (previous !== undefined && block <= previous) {
    return `The portal delivered block ${formatNumber(block)} after block ${formatNumber(previous)}: a duplicate or out-of-order block.`
  }

  if (block < range.from) {
    return `The portal delivered block ${formatNumber(block)}, below the requested start ${formatNumber(range.from)}.`
  }

  return `The portal delivered block ${formatNumber(block)}, above the requested end ${formatNumber(range.to ?? Infinity)}.`
}

/** Why a stream response line is not a block: see {@link MalformedPortalResponseError}. */
export type MalformedLine = 'invalid-json' | 'no-block-number' | 'cut-twice'

const LINE_EXCERPT_LENGTH = 120

/**
 * E1007: Thrown when a stream response holds a line the client cannot read as a block: a line that
 * is not valid JSON, a block without a number, or a response that ends inside a block twice in a row.
 * A response cut inside a block once is requested again from that block.
 */
export class MalformedPortalResponseError extends PipeError {
  constructor({ problem, fromBlock, line }: { problem: MalformedLine; fromBlock: number; line?: string }) {
    super('E1007', SdkErrorName.PortalContract, [
      malformedLineReason(problem, fromBlock),
      ...(line === undefined ? [] : [`Line: ${lineExcerpt(line)}`]),
      'The pipe stopped before the line reached any transformer or target.',
      '',
      'Report it against the portal. A restart resumes from the persisted cursor.',
    ])
  }
}

function malformedLineReason(problem: MalformedLine, fromBlock: number) {
  const due = `the next block, at or above block ${formatNumber(fromBlock)}`

  switch (problem) {
    case 'invalid-json':
      return `The portal sent a line that is not valid JSON in place of ${due}.`
    case 'no-block-number':
      return `The portal sent a line without a block number in place of ${due}.`
    case 'cut-twice':
      return `The portal ended its response inside ${due}, twice in a row.`
  }
}

function lineExcerpt(line: string) {
  if (line.length <= LINE_EXCERPT_LENGTH) {
    return line
  }

  return `${line.slice(0, LINE_EXCERPT_LENGTH)}… (${formatNumber(line.length)} characters)`
}

/**
 * E1008: Thrown when a block from the portal does not match the schema of the fields the query selects.
 * The message names the block and each field that does not match.
 */
export class BlockValidationError extends PipeError {
  constructor({
    block,
    failures,
    rule,
  }: {
    block?: number
    failures: string[]
    rule?: BlockRule
  }) {
    const name = block === undefined ? 'A block without a number' : `Block ${formatNumber(block)}`
    const subject = `${name} does not match the schema of the selected fields`

    const listing =
      failures.length === 1 ? [`${subject}: ${failures[0]}.`] : [`${subject}:`, ...failures.map((f) => `  - ${f}`)]
    const head = [...listing, 'The pipe stopped before the block reached any output or target.', '']

    const fix = rule === undefined ? REPORT_LINES : ruleLines(rule)

    super('E1008', SdkErrorName.PortalContract, [...head, ...fix])
  }
}

// Without a rule the search stops at the first failure, so the block has one failing field.
const REPORT_LINES = [
  'Report it with the block number and the field.',
  'Either the portal sent a wrong value, or the SDK schema rejects a value the chain really has.',
]

/** `partial` is true when the search for failures stopped before the end of the block. */
type BlockRule = { text: string; merge: boolean; fields: number; partial?: boolean }

function ruleLines(rule: BlockRule): string[] {
  const several = rule.fields > 1
  const condition = several ? 'If the chain really has these values' : 'If the chain really has this value'
  const relax = several ? 'relax the fields in the stream options:' : 'relax the field in the stream options:'
  const keep = several ? 'Keep the flags that the fields already have:' : 'Keep the flags that the field already has:'
  const action = rule.merge ? `merge this rule into the \`schema\` option. ${keep}` : relax

  const report = several
    ? 'Otherwise, report it with the block number and the fields.'
    : 'Otherwise, report it with the block number and the field.'
  const unchecked = rule.partial
    ? ['The SDK did not check the fields after the last field in the list. This block can stop the pipe again.']
    : []

  return [`${condition}, ${action}`, '', `  ${rule.text}`, '', report, ...unchecked]
}

// ─── Shutdown (E3xxx) ─────────────────────────────────────────────────────────

/**
 * E3001: `pipeTo` rejects with this after a SIGTERM or SIGINT stopped the pipe and its shutdown
 * succeeded. It is not a failure, but code after `await pipeTo(...)` must not read it as a finished range.
 */
export class PipelineStoppedError extends PipeError {
  readonly signal: NodeJS.Signals

  constructor(signal: NodeJS.Signals) {
    super('E3001', SdkErrorName.PipeShutdown, [
      `The pipe stopped on ${signal}, so its range may not be complete.`,
      'Every committed batch is saved, and a restart resumes after the last one.',
    ])
    this.signal = signal
  }
}

/** The shutdown step that was still running when the timeout expired. */
export type ShutdownStep = 'drain' | 'onShutdown'

/**
 * E3002: `pipeTo` rejects with this when the shutdown of a pipe outlasts its `timeout`. The work still
 * running cannot be cancelled and may go on after the rejection. `cause` holds a drain failure that came first.
 */
export class PipelineShutdownTimeoutError extends PipeError {
  readonly signal: NodeJS.Signals
  readonly timeout: string
  readonly step: ShutdownStep

  constructor({
    signal,
    timeout,
    step,
    cause,
  }: { signal: NodeJS.Signals; timeout: string; step: ShutdownStep; cause?: unknown }) {
    const running = step === 'drain' ? 'the target was still draining' : 'the onShutdown callback was still running'

    super(
      'E3002',
      SdkErrorName.PipeShutdown,
      [
        `The pipe did not shut down within ${timeout} of ${signal}: ${running}.`,
        'That work may still be running. The persisted cursor never passes unconfirmed data, so a restart is safe.',
      ],
      cause === undefined ? undefined : { cause },
    )
    this.signal = signal
    this.timeout = timeout
    this.step = step
  }
}
