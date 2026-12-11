import { describe, expect, it, vi } from 'vitest'

import { defaultLogger } from '~/core/logger.js'

import { connectionErrorCode, errorText, waitForServer } from './connection.js'

function refused(address: string) {
  return Object.assign(new Error(`connect ECONNREFUSED ${address}`), { code: 'ECONNREFUSED' })
}

/** As Node throws it when every address of `localhost` refuses. */
function refusedByAllAddresses(port: number) {
  const error = new AggregateError([refused(`::1:${port}`), refused(`127.0.0.1:${port}`)], '')

  return Object.assign(error, { code: 'ECONNREFUSED' })
}

describe('connectionErrorCode', () => {
  it('finds the code in the errors of an AggregateError with no code of its own', () => {
    const error = new AggregateError([new Error('first'), Object.assign(new Error('second'), { code: 'EHOSTUNREACH' })])

    expect(connectionErrorCode(error)).toBe('EHOSTUNREACH')
  })

  it('finds the code in the cause chain', () => {
    const error = new Error('request failed', { cause: new Error('socket', { cause: refused('127.0.0.1:1') }) })

    expect(connectionErrorCode(error)).toBe('ECONNREFUSED')
  })

  it('gives no code for an error that the server answered', () => {
    const error = Object.assign(new Error('Unknown data type family: NoSuchType'), { code: '50' })

    expect(connectionErrorCode(error)).toBeUndefined()
  })
})

describe('errorText', () => {
  it('gives the messages of the errors of an AggregateError with an empty message', () => {
    expect(errorText(refusedByAllAddresses(8123))).toBe(
      'connect ECONNREFUSED ::1:8123; connect ECONNREFUSED 127.0.0.1:8123',
    )
  })

  it('gives the code of an error with an empty message', () => {
    expect(errorText(Object.assign(new Error(''), { code: 'EPIPE' }))).toBe('EPIPE')
  })
})

describe('waitForServer', () => {
  const delaysMs = [1, 1, 1]
  const unreachable = (error: unknown) => new Error('unreachable', { cause: error })

  it('tries again after a refused connection, and warns for each refusal', async () => {
    const logger = defaultLogger({ level: 'silent' })
    const warn = vi.spyOn(logger, 'warn')
    const probe = vi
      .fn()
      .mockRejectedValueOnce(refusedByAllAddresses(1))
      .mockRejectedValueOnce(refused('127.0.0.1:1'))
      .mockResolvedValue(undefined)

    await waitForServer({ name: 'DB', probe, isTransient: () => true, unreachable, logger, delaysMs })

    expect(probe).toHaveBeenCalledTimes(3)
    expect(warn).toHaveBeenCalledTimes(2)
    expect(warn).toHaveBeenNthCalledWith(1, expect.stringContaining('ECONNREFUSED 127.0.0.1:1'))
  })

  it('throws an error that is not transient at once', async () => {
    const denied = new Error('Authentication failed')
    const probe = vi.fn().mockRejectedValue(denied)

    const waiting = waitForServer({
      name: 'DB',
      probe,
      isTransient: (error) => error !== denied,
      unreachable,
      logger: defaultLogger({ level: 'silent' }),
      delaysMs,
    })

    await expect(waiting).rejects.toBe(denied)
    expect(probe).toHaveBeenCalledTimes(1)
  })

  it('gives the last refusal to `unreachable` when the pauses are spent', async () => {
    const last = refused('127.0.0.1:2')
    const probe = vi
      .fn()
      .mockRejectedValueOnce(refused('127.0.0.1:1'))
      .mockRejectedValueOnce(refused('127.0.0.1:1'))
      .mockRejectedValueOnce(refused('127.0.0.1:1'))
      .mockRejectedValueOnce(last)

    const waiting = waitForServer({
      name: 'DB',
      probe,
      isTransient: () => true,
      unreachable,
      logger: defaultLogger({ level: 'silent' }),
      delaysMs,
    })

    await expect(waiting).rejects.toMatchObject({ message: 'unreachable', cause: last })
    expect(probe).toHaveBeenCalledTimes(delaysMs.length + 1)
  })

  it('stops the wait when the signal aborts', async () => {
    const stop = new AbortController()
    const logger = defaultLogger({ level: 'silent' })
    vi.spyOn(logger, 'warn').mockImplementation(() => stop.abort())
    const probe = vi.fn().mockRejectedValue(refused('127.0.0.1:1'))

    const waiting = waitForServer({
      name: 'DB',
      probe,
      isTransient: () => true,
      unreachable,
      logger,
      signal: stop.signal,
      delaysMs: [60_000],
    })

    await expect(waiting).resolves.toBeUndefined()
    expect(probe).toHaveBeenCalledTimes(1)
  })
})
