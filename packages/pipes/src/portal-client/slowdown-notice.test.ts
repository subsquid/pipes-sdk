import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import { defaultLogger } from '~/core/logger.js'

import { SlowdownNotice } from './slowdown-notice.js'

const MINUTE = 60_000
const START = Date.parse('2026-12-16T12:00:00Z')

const WARNING =
  'data allowance used up (412.35 GB of 400 GB): the portal slows each historical stream to 0.5 MB/s ' +
  'until 2027-01-08 00:00 UTC. See your options at https://portal.sqd.dev/app'
const RECOVERY = 'the portal serves historical data at full speed again'

type HeaderValues = Record<string, string | undefined>

function headers(values: HeaderValues): Headers {
  const present = Object.entries(values).filter((entry): entry is [string, string] => entry[1] !== undefined)

  return new Headers(present)
}

/** The answer of a portal that slows the stream, with usage computed `minute` minutes after the start. */
function over(minute: number, override: HeaderValues = {}): Headers {
  return headers({
    'x-sqd-data-source': 'network',
    'x-sqd-usage-state': 'over',
    'x-sqd-usage-limit-bytes': '400000000000',
    'x-sqd-usage-used-bytes': '412345678901',
    'x-sqd-usage-reset': '2027-01-08T00:00:00Z',
    'x-sqd-usage-floor-bytes-per-sec': '500000',
    'x-sqd-usage-as-of': new Date(START + minute * MINUTE).toISOString(),
    ...override,
  })
}

const within = (minute: number, override: HeaderValues = {}) =>
  over(minute, { 'x-sqd-usage-state': 'within', ...override })

/** A notice, and every line it logged, in order. */
function watch() {
  const logger = defaultLogger({ level: 'silent' })
  const lines: unknown[] = []
  vi.spyOn(logger, 'warn').mockImplementation((line: unknown) => void lines.push(['warn', line]))
  vi.spyOn(logger, 'info').mockImplementation((line: unknown) => void lines.push(['info', line]))

  return { notice: new SlowdownNotice(logger), lines }
}

describe('SlowdownNotice', () => {
  beforeEach(() => {
    vi.useFakeTimers({ now: START })
  })

  afterEach(() => {
    vi.useRealTimers()
  })

  it('warns once, then again each hour while the portal slows the streams', () => {
    const { notice, lines } = watch()

    for (let minute = 0; minute < 60; minute++) {
      vi.setSystemTime(START + minute * MINUTE)
      notice.observe(over(minute))
    }
    expect(lines).toEqual([['warn', WARNING]])

    vi.setSystemTime(START + 60 * MINUTE)
    notice.observe(over(60))
    expect(lines).toEqual([
      ['warn', WARNING],
      ['warn', WARNING],
    ])
  })

  it('reports the return to full speed once, and warns at the next slowdown', () => {
    const { notice, lines } = watch()

    notice.observe(over(0))
    notice.observe(within(1))
    notice.observe(within(2))
    notice.observe(over(3))

    expect(lines).toEqual([
      ['warn', WARNING],
      ['info', RECOVERY],
      ['warn', WARNING],
    ])
  })

  it('ignores a replica that still answers with the usage from before a change', () => {
    const { notice, lines } = watch()

    notice.observe(within(0))
    notice.observe(over(2))
    notice.observe(within(1))
    notice.observe(over(2))
    expect(lines).toEqual([['warn', WARNING]])

    notice.observe(within(9))
    notice.observe(over(8))
    notice.observe(over(9))
    expect(lines).toEqual([
      ['warn', WARNING],
      ['info', RECOVERY],
    ])
  })

  it('compares with the newest usage seen, also when that usage changed nothing', () => {
    const slowed = watch()
    for (const answer of [over(0), over(10), within(5), over(10)]) slowed.notice.observe(answer)
    expect(slowed.lines).toEqual([['warn', WARNING]])

    const atFullSpeed = watch()
    for (const answer of [within(10), over(5), within(10)]) atFullSpeed.notice.observe(answer)
    expect(atFullSpeed.lines).toEqual([])
  })

  it.each([
    ['a real-time response', over(0, { 'x-sqd-data-source': 'real_time' })],
    ['a portal that does not enforce usage', headers({ 'x-sqd-data-source': 'network' })],
    ['an organization within its allowance', within(0)],
    ['an organization without an allowance', within(0, { 'x-sqd-usage-state': 'unmetered' })],
    ['a plan that slows nothing', over(0, { 'x-sqd-usage-floor-bytes-per-sec': undefined })],
    ['usage that the portal has not computed yet', over(0, { 'x-sqd-usage-as-of': undefined })],
    ['a reset date that is not a date', over(0, { 'x-sqd-usage-reset': 'soon' })],
    ['a limit that is not a number', over(0, { 'x-sqd-usage-limit-bytes': 'many' })],
  ])('logs nothing for %s', (_, response) => {
    const { notice, lines } = watch()

    notice.observe(response)

    expect(lines).toEqual([])
  })

  describe('with real-time responses, which the portal does not slow', () => {
    const overInRealTime = (minute: number) => over(minute, { 'x-sqd-data-source': 'real_time' })

    it('takes their usage into account, so an older answer does not undo it', () => {
      const { notice, lines } = watch()

      for (const answer of [over(0), overInRealTime(10), within(5), over(10)]) notice.observe(answer)

      expect(lines).toEqual([['warn', WARNING]])
    })

    it('warns at the first slowed response, also when its usage is not newer', () => {
      const { notice, lines } = watch()

      notice.observe(overInRealTime(0))
      expect(lines).toEqual([])

      notice.observe(over(0))
      expect(lines).toEqual([['warn', WARNING]])
    })

    it('does not report full speed when no stream was slowed', () => {
      const { notice, lines } = watch()

      notice.observe(overInRealTime(0))
      notice.observe(within(1))

      expect(lines).toEqual([])
    })
  })
})
