import { type Logger, formatWarning } from '~/core/logger.js'

const REMIND_AFTER_MS = 10 * 60 * 1000

const USAGE_STATES = new Set(['within', 'over', 'unmetered'])

const WARNING = formatWarning({
  title: 'Data allowance used up',
  content: ['The portal slows down your streams.', 'See your usage and options at https://portal.sqd.dev/app'],
})

const REMINDER =
  'data allowance used up: the portal slows down your streams. ' +
  'See your usage and options at https://portal.sqd.dev/app'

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
        this.#logger?.info('the portal serves your streams at full speed again')
      }

      this.#over = over
      this.#warnedAt = undefined
    }

    if (!over || !isPaced(headers)) return

    if (this.#warnedAt === undefined || Date.now() - this.#warnedAt >= REMIND_AFTER_MS) {
      this.#logger?.warn(this.#warnedAt === undefined ? WARNING : REMINDER)
      this.#warnedAt = Date.now()
    }
  }
}

/** A portal that does not name the paced sources slows only the network, not real-time data. */
function isPaced(headers: Headers): boolean {
  const source = headers.get('x-sqd-data-source')
  if (source == null) {
    return false
  }

  const pacedSources = headers.get('x-sqd-usage-paced-sources') ?? 'network'

  return pacedSources.split(',').some((paced) => paced.trim() === source)
}
