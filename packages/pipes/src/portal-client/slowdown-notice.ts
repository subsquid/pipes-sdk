import { type Logger, formatWarning } from '~/core/logger.js'

const REMIND_AFTER_MS = 10 * 60 * 1000

const USAGE_STATES = new Set(['within', 'over', 'unmetered'])

const USAGE_URL = 'https://portal.sqd.dev/app'

// A plan change can end the slowdown while the usage stays over the allowance.
const RECOVERY = 'Portal slowdown ended: all blocks at full speed'

function slowedBlocks(slowsRealTime: boolean): string {
  return slowsRealTime ? 'historical and real-time blocks' : 'historical blocks'
}

/** Says when the reduced speed ends, with the reset time when the portal sends it. */
function slowdownEnd(headers: Headers): string {
  const reset = Date.parse(headers.get('x-sqd-usage-reset') ?? '')
  if (Number.isNaN(reset)) {
    return 'until the allowance resets or the plan changes'
  }

  const resetAt = new Date(reset).toISOString().slice(0, 16).replace('T', ' ')

  return `until the allowance resets on ${resetAt} UTC or the plan changes`
}

function warning(slowsRealTime: boolean, end: string): string {
  const realTimeSpeed = slowsRealTime ? 'reduced speed' : 'full speed'

  return formatWarning({
    title: `Portal data allowance used: ${slowedBlocks(slowsRealTime)} at reduced speed`,
    content: [
      'Your organization used its data allowance for this period.',
      '',
      '  Historical blocks:  reduced speed',
      `  Real-time blocks:   ${realTimeSpeed}`,
      '',
      `The reduced speed lasts ${end}.`,
      '',
      `See usage and plans: ${USAGE_URL}`,
    ],
  })
}

function reminder(slowsRealTime: boolean, end: string): string {
  const realTimeAtFullSpeed = slowsRealTime ? '' : ', real-time blocks at full speed'

  return (
    `Portal data allowance used: ${slowedBlocks(slowsRealTime)} at reduced speed${realTimeAtFullSpeed}. ` +
    `The reduced speed lasts ${end}. See usage and plans: ${USAGE_URL}`
  )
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
    const state = headers.get('x-sqd-usage-state')
    const asOf = Date.parse(headers.get('x-sqd-usage-as-of') ?? '')
    // A state that this SDK does not know says nothing about the speed, so it must not end a slowdown.
    if (state == null || !USAGE_STATES.has(state) || Number.isNaN(asOf)) return

    const newer = asOf > this.#newestAsOf
    if (newer) this.#newestAsOf = asOf

    // Over the allowance with no floor: the plan slows nothing.
    const over = state === 'over' && headers.has('x-sqd-usage-floor-bytes-per-sec')
    if (over !== this.#over) {
      // The replicas of a portal learn about a change at different times, so an answer with older
      // usage must not undo it.
      if (!newer) return

      if (!over && this.#warnedAt !== undefined) {
        this.#logger?.info(RECOVERY)
      }

      this.#over = over
      this.#warnedAt = undefined
    }

    const pacedSources = parsePacedSources(headers)
    const source = headers.get('x-sqd-data-source')
    const paced = source != null && pacedSources.includes(source)

    if (!over || !paced) return

    if (this.#warnedAt === undefined || Date.now() - this.#warnedAt >= REMIND_AFTER_MS) {
      const slowsRealTime = pacedSources.includes('real_time')
      const end = slowdownEnd(headers)
      const line = this.#warnedAt === undefined ? warning(slowsRealTime, end) : reminder(slowsRealTime, end)

      this.#logger?.warn(line)
      this.#warnedAt = Date.now()
    }
  }
}

/** A portal that does not name the paced sources slows only the network, not real-time data. */
function parsePacedSources(headers: Headers): string[] {
  const pacedSources = headers.get('x-sqd-usage-paced-sources') ?? 'network'

  return pacedSources.split(',').map((paced) => paced.trim())
}
