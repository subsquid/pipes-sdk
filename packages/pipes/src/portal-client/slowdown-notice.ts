import { formatNumber } from '~/core/formatters.js'
import { type Logger } from '~/core/logger.js'

const REMIND_AFTER_MS = 60 * 60 * 1000

interface Slowdown {
  usedBytes: number
  limitBytes: number
  bytesPerSec: number
  resetsAt: number
}

interface Usage {
  /** When the portal's control plane computed the usage. */
  asOf: number
  slowdown?: Slowdown
}

/**
 * Tells the user that the portal slows their streams because the organization used up its data
 * allowance. Every response carries the usage, so one instance serves all the streams of a client.
 */
export class SlowdownNotice {
  readonly #logger?: Logger
  #over = false
  #newestAsOf = Number.NEGATIVE_INFINITY
  #warnedAt?: number

  constructor(logger?: Logger) {
    this.#logger = logger
  }

  observe(headers: Headers): void {
    const usage = readUsage(headers)
    if (!usage) return

    const { slowdown, asOf } = usage
    const newer = asOf > this.#newestAsOf
    if (newer) this.#newestAsOf = asOf

    const over = slowdown != null
    if (over !== this.#over) {
      // The replicas of a portal learn about a change at different times, so an answer with older
      // usage must not undo it.
      if (!newer) return

      if (!over && this.#warnedAt !== undefined) {
        this.#logger?.info('the portal serves historical data at full speed again')
      }

      this.#over = over
      this.#warnedAt = undefined
    }

    // The portal does not slow real-time data, also when the organization is over its allowance.
    if (!slowdown || headers.get('x-sqd-data-source') !== 'network') return

    if (this.#warnedAt === undefined || Date.now() - this.#warnedAt >= REMIND_AFTER_MS) {
      this.#warnedAt = Date.now()
      this.#logger?.warn(describe(slowdown))
    }
  }
}

function describe({ usedBytes, limitBytes, bytesPerSec, resetsAt }: Slowdown): string {
  const used = `${formatNumber(usedBytes / 1e9)} GB of ${formatNumber(limitBytes / 1e9)} GB`
  const speed = `${formatNumber(bytesPerSec / 1e6)} MB/s`
  const until = new Date(resetsAt).toISOString().slice(0, 16).replace('T', ' ')

  return (
    `data allowance used up (${used}): the portal slows each historical stream to ${speed} until ${until} UTC. ` +
    'See your options at https://portal.sqd.dev/app'
  )
}

/** `undefined` when the portal reports no usage, or reports it in a form this version cannot read. */
function readUsage(headers: Headers): Usage | undefined {
  const state = headers.get('x-sqd-usage-state')
  const asOf = readTime(headers, 'x-sqd-usage-as-of')
  if (state == null || Number.isNaN(asOf)) return undefined

  // Over the allowance with no floor: the plan slows nothing.
  if (state !== 'over' || !headers.has('x-sqd-usage-floor-bytes-per-sec')) return { asOf }

  const slowdown = {
    usedBytes: readNumber(headers, 'x-sqd-usage-used-bytes'),
    limitBytes: readNumber(headers, 'x-sqd-usage-limit-bytes'),
    bytesPerSec: readNumber(headers, 'x-sqd-usage-floor-bytes-per-sec'),
    resetsAt: readTime(headers, 'x-sqd-usage-reset'),
  }

  return Object.values(slowdown).some(Number.isNaN) ? undefined : { asOf, slowdown }
}

function readNumber(headers: Headers, name: string): number {
  return Number.parseInt(headers.get(name) ?? '', 10)
}

function readTime(headers: Headers, name: string): number {
  return Date.parse(headers.get(name) ?? '')
}
