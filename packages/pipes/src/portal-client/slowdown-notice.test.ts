import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import { defaultLogger } from '~/core/logger.js'

import { SlowdownNotice } from './slowdown-notice.js'

const MINUTE = 60_000
const START = Date.parse('2026-12-16T12:00:00Z')

// The banner has the warning sign; the reminder is one plain line.
const WARNING = ['warn', expect.stringContaining('⚠️')]
const REMINDER = ['warn', expect.not.stringContaining('⚠️')]
const RECOVERY = ['info', expect.any(String)]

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

  it('warns once, then reminds every 10 minutes while the portal slows the streams', () => {
    const { notice, lines } = watch()

    for (let minute = 0; minute < 10; minute++) {
      vi.setSystemTime(START + minute * MINUTE)
      notice.observe(over(minute))
    }
    expect(lines).toEqual([WARNING])

    vi.setSystemTime(START + 10 * MINUTE)
    notice.observe(over(10))
    vi.setSystemTime(START + 20 * MINUTE)
    notice.observe(over(20))
    expect(lines).toEqual([WARNING, REMINDER, REMINDER])
  })

  it('reports the return to full speed once, and warns at the next slowdown', () => {
    const { notice, lines } = watch()

    notice.observe(over(0))
    notice.observe(within(1))
    notice.observe(within(2))
    notice.observe(over(3))

    expect(lines).toEqual([WARNING, RECOVERY, WARNING])
  })

  it('reports full speed when a plan change ends the slowdown over the allowance', () => {
    const { notice, lines } = watch()

    notice.observe(over(0))
    notice.observe(over(1, { 'x-sqd-usage-floor-bytes-per-sec': undefined }))

    expect(lines).toEqual([WARNING, RECOVERY])
  })

  it('ignores a replica that still answers with the usage from before a change', () => {
    const { notice, lines } = watch()

    notice.observe(within(0))
    notice.observe(over(2))
    notice.observe(within(1))
    notice.observe(over(2))
    expect(lines).toEqual([WARNING])

    notice.observe(within(9))
    notice.observe(over(8))
    notice.observe(over(9))
    expect(lines).toEqual([WARNING, RECOVERY])
  })

  it('compares with the newest usage seen, also when that usage changed nothing', () => {
    const slowed = watch()
    for (const answer of [over(0), over(10), within(5), over(10)]) slowed.notice.observe(answer)
    expect(slowed.lines).toEqual([WARNING])

    const atFullSpeed = watch()
    for (const answer of [within(10), over(5), within(10)]) atFullSpeed.notice.observe(answer)
    expect(atFullSpeed.lines).toEqual([])
  })

  it('ignores a usage state that it does not know', () => {
    const { notice, lines } = watch()

    notice.observe(over(0))
    notice.observe(over(1, { 'x-sqd-usage-state': 'paused' }))
    notice.observe(over(1))

    expect(lines).toEqual([WARNING])
  })

  it.each([
    ['a real-time response', over(0, { 'x-sqd-data-source': 'real_time' })],
    [
      'a real-time response that the portal does not pace',
      over(0, { 'x-sqd-data-source': 'real_time', 'x-sqd-usage-paced-sources': 'network' }),
    ],
    ['a network response that the portal does not pace', over(0, { 'x-sqd-usage-paced-sources': 'real_time' })],
    ['a response that names no source', over(0, { 'x-sqd-data-source': undefined })],
    ['a portal that does not enforce usage', headers({ 'x-sqd-data-source': 'network' })],
    ['an organization within its allowance', within(0)],
    ['an organization without an allowance', within(0, { 'x-sqd-usage-state': 'unmetered' })],
    ['a plan that slows nothing', over(0, { 'x-sqd-usage-floor-bytes-per-sec': undefined })],
    ['usage that the portal has not computed yet', over(0, { 'x-sqd-usage-as-of': undefined })],
    ['a usage time that is not a date', over(0, { 'x-sqd-usage-as-of': 'soon' })],
  ])('logs nothing for %s', (_, response) => {
    const { notice, lines } = watch()

    notice.observe(response)

    expect(lines).toEqual([])
  })

  it('warns for a real-time response when the portal paces real-time data', () => {
    const { notice, lines } = watch()

    notice.observe(over(0, { 'x-sqd-data-source': 'real_time', 'x-sqd-usage-paced-sources': 'network, real_time' }))

    expect(lines).toEqual([WARNING])
  })

  it.each([
    {
      portalPaces: 'only the network',
      pacedSources: undefined,
      realTimeSpeed: 'full speed',
      reminderSays: 'historical blocks at reduced speed, real-time blocks at full speed',
    },
    {
      portalPaces: 'the network and real-time data',
      pacedSources: 'network, real_time',
      realTimeSpeed: 'reduced speed',
      reminderSays: 'historical and real-time blocks at reduced speed.',
    },
  ])(
    'gives the real-time speed when the portal paces $portalPaces',
    ({ pacedSources, realTimeSpeed, reminderSays }) => {
      const { notice, lines } = watch()

      notice.observe(over(0, { 'x-sqd-usage-paced-sources': pacedSources }))
      vi.setSystemTime(START + 10 * MINUTE)
      notice.observe(over(10, { 'x-sqd-usage-paced-sources': pacedSources }))

      const [[, banner], [, reminder]] = lines as [string, string][]
      expect(banner).toMatch(new RegExp(`Real-time blocks: +${realTimeSpeed}`))
      expect(reminder).toContain(reminderSays)
    },
  )

  it.each([
    { reset: '2027-01-08T00:00:00Z', end: 'until the allowance resets on 2027-01-08 00:00 UTC or the plan changes' },
    {
      reset: '2027-01-08T03:30:00+02:00',
      end: 'until the allowance resets on 2027-01-08 01:30 UTC or the plan changes',
    },
    { reset: undefined, end: 'until the allowance resets or the plan changes' },
    { reset: 'soon', end: 'until the allowance resets or the plan changes' },
  ])('says when the reduced speed ends for the reset time $reset', ({ reset, end }) => {
    const { notice, lines } = watch()

    notice.observe(over(0, { 'x-sqd-usage-reset': reset }))
    vi.setSystemTime(START + 10 * MINUTE)
    notice.observe(over(10, { 'x-sqd-usage-reset': reset }))

    const [[, banner], [, reminder]] = lines as [string, string][]
    expect(banner).toContain(`The reduced speed lasts ${end}.`)
    expect(reminder).toContain(`The reduced speed lasts ${end}.`)
  })

  describe('with real-time responses, which the portal does not slow', () => {
    const overInRealTime = (minute: number) => over(minute, { 'x-sqd-data-source': 'real_time' })

    it('takes their usage into account, so an older answer does not undo it', () => {
      const { notice, lines } = watch()

      for (const answer of [over(0), overInRealTime(10), within(5), over(10)]) notice.observe(answer)

      expect(lines).toEqual([WARNING])
    })

    it('warns at the first slowed response, also when its usage is not newer', () => {
      const { notice, lines } = watch()

      notice.observe(overInRealTime(0))
      expect(lines).toEqual([])

      notice.observe(over(0))
      expect(lines).toEqual([WARNING])
    })

    it('does not report full speed when no stream was slowed', () => {
      const { notice, lines } = watch()

      notice.observe(overInRealTime(0))
      notice.observe(within(1))

      expect(lines).toEqual([])
    })
  })
})
