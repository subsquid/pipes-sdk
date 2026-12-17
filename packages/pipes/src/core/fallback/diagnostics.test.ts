import { HttpResponse, HttpTimeoutError, HttpError as RpcHttpError } from '@subsquid/http-client'
import { RetryError, RpcConnectionError, RpcError } from '@subsquid/rpc-client'
import { describe, expect, it } from 'vitest'

import { HttpError } from '~/http-client/index.js'

import { capabilityFailure, classifyError, isRefusal, isTransientError, redactText, redactUrl } from './diagnostics.js'

function rpcHttpError(status: number, body: unknown = ''): RpcHttpError {
  const headers = new Headers() as unknown as ConstructorParameters<typeof HttpResponse>[3]

  return new RpcHttpError(new HttpResponse(1, 'http://rpc.invalid', status, headers, body, false))
}

function portalHttpError(status: number): HttpError {
  return new HttpError({ status, url: 'http://portal.invalid', body: '' } as never)
}

describe('isTransientError', () => {
  it.each([429, 502, 503, 520, 521, 522, 523, 529])('retries HTTP %i', (status) => {
    expect(isTransientError(rpcHttpError(status))).toBe(true)
    expect(isTransientError(portalHttpError(status))).toBe(true)
  })

  it.each([400, 401, 403, 404, 408, 504, 524])('does not retry HTTP %i', (status) => {
    expect(isTransientError(rpcHttpError(status))).toBe(false)
  })

  it('retries a 500 from a proxy, not a JSON-RPC error a node sends with a 500', () => {
    const rpcError = { jsonrpc: '2.0', id: 1, error: { code: -32000, message: 'execution reverted' } }

    expect(isTransientError(rpcHttpError(500, '<html>Bad gateway</html>'))).toBe(true)
    expect(isTransientError(rpcHttpError(500, rpcError))).toBe(false)
    expect(isTransientError(rpcHttpError(500, JSON.stringify([rpcError])))).toBe(false)
  })

  it('retries a 500 whose JSON-RPC errors are all rate limits', () => {
    const limited = { jsonrpc: '2.0', id: 1, error: { code: -32005, message: 'limited' } }
    const alsoLimited = { jsonrpc: '2.0', id: 2, error: { code: -32000, message: 'Too many requests' } }

    expect(isTransientError(rpcHttpError(500, limited))).toBe(true)
    expect(isTransientError(rpcHttpError(500, JSON.stringify([limited, alsoLimited])))).toBe(true)
  })

  it('does not retry a 500 with a JSON-RPC refusal or timeout beside a rate limit', () => {
    const limited = { jsonrpc: '2.0', id: 1, error: { code: -32005, message: 'limited' } }
    const refused = { jsonrpc: '2.0', id: 2, error: { code: -32601, message: 'the method does not exist' } }
    const timedOut = { jsonrpc: '2.0', id: 3, error: { code: -32005, message: 'execution timeout' } }

    expect(isTransientError(rpcHttpError(500, JSON.stringify([limited, refused])))).toBe(false)
    expect(isTransientError(rpcHttpError(500, [limited, timedOut]))).toBe(false)
  })

  it('retries a dropped connection', () => {
    expect(isTransientError(new RpcConnectionError('socket hang up'))).toBe(true)
    expect(isTransientError(new TypeError('fetch failed'))).toBe(true)
    expect(isTransientError(Object.assign(new Error('read ECONNRESET'), { code: 'ECONNRESET' }))).toBe(true)
    expect(isTransientError(new TypeError('Failed to fetch'))).toBe(true)
  })

  it('retries a connection reset whose cause carries another code', () => {
    const reset = Object.assign(new Error('socket hang up', { cause: { code: 'EPIPE' } }), { code: 'ECONNRESET' })

    expect(isTransientError(reset)).toBe(true)
  })

  it.each(['ECONNRESET', 'UND_ERR_SOCKET'])('retries a dropped connection with %s on its cause', (code) => {
    expect(isTransientError(new Error('stream failed', { cause: Object.assign(new Error(code), { code }) }))).toBe(true)
  })

  it('retries a response that the RPC transport received cut short', () => {
    const prematureClose = Object.assign(new Error('Premature close'), {
      name: 'FetchError',
      type: 'system',
      code: 'ERR_STREAM_PREMATURE_CLOSE',
    })

    expect(isTransientError(prematureClose)).toBe(true)
  })

  it.each([-32005, -32429, 429])('retries a JSON-RPC rate limit with code %i', (code) => {
    expect(isTransientError(new RpcError({ code, message: 'limited' }))).toBe(true)
  })

  it('retries a JSON-RPC rate limit known by its message', () => {
    expect(isTransientError(new RpcError({ code: -32000, message: 'Too many requests' }))).toBe(true)
    expect(isTransientError(new RpcError({ code: -32000, message: 'exceeded the compute capacity' }))).toBe(true)
  })

  it('does not retry a JSON-RPC refusal or timeout', () => {
    expect(isTransientError(new RpcError({ code: -32601, message: 'the method trace_block does not exist' }))).toBe(
      false,
    )
    expect(isTransientError(new RpcError({ code: -32005, message: 'request timed out' }))).toBe(false)
    expect(isTransientError(new RpcError({ code: -32005, message: 'execution timeout' }))).toBe(false)
  })

  it('does not retry a JSON-RPC rate limit whose nested cause is a timeout', () => {
    const data = { cause: { code: 'ErrEndpointRequestTimeout', message: 'upstream did not answer' } }

    expect(isTransientError(new RpcError({ code: -32005, message: 'limited', data }))).toBe(false)
  })

  it('finds a timeout cause behind a long field', () => {
    const data = { padding: 'a'.repeat(1100), cause: { code: 'ErrEndpointRequestTimeout' } }

    expect(isTransientError(new RpcError({ code: -32005, message: 'limited', data }))).toBe(false)
  })

  it('reads no timeout into a field name', () => {
    const data = { timeoutMs: 1000 }

    expect(isTransientError(new RpcError({ code: -32005, message: 'limited', data }))).toBe(true)
  })

  it('retries a RetryError', () => {
    expect(isTransientError(new RetryError('try again'))).toBe(true)
  })

  it('retries a RetryError known by its name only, as a minified build leaves it', () => {
    class Minified extends Error {
      override name = 'RetryError'
    }

    expect(isTransientError(new Minified('try again'))).toBe(true)
  })

  it.each(['ECONNREFUSED', 'EPIPE'])('retries a connection that failed with %s', (code) => {
    expect(isTransientError(Object.assign(new Error(`connect ${code}`), { code }))).toBe(true)
  })

  it.each(['ECONNREFUSED', 'EPIPE'])('retries a connection that failed with %s on its cause', (code) => {
    expect(isTransientError(new Error('read failed', { cause: { code } }))).toBe(true)
  })

  it('retries a node-fetch request that failed below HTTP', () => {
    const failed = Object.assign(new Error('request to http://rpc.invalid failed, reason: socket hang up'), {
      name: 'FetchError',
      type: 'system',
    })

    expect(isTransientError(failed)).toBe(true)
  })

  it('does not retry a timeout', () => {
    expect(isTransientError(new HttpTimeoutError(30_000))).toBe(false)
    expect(isTransientError(new RpcConnectionError('request timed out'))).toBe(false)
    expect(isTransientError(new Error('probe timed out after 30000ms'))).toBe(false)
  })

  it('does not retry a connection that timed out', () => {
    const timedOut = Object.assign(new Error('request to http://rpc.invalid failed, reason: connect ETIMEDOUT'), {
      name: 'FetchError',
      type: 'system',
      code: 'ETIMEDOUT',
    })

    expect(isTransientError(timedOut)).toBe(false)
  })

  it('does not retry a fetch that failed on a socket timeout', () => {
    const timedOut = new TypeError('fetch failed', { cause: { code: 'ETIMEDOUT' } })

    expect(isTransientError(timedOut)).toBe(false)
  })

  it('does not retry any other error', () => {
    expect(isTransientError(new Error('the method trace_block does not exist'))).toBe(false)
    expect(isTransientError(undefined)).toBe(false)
  })
})

describe('redactUrl', () => {
  it('strips the fragment, which can also carry a token', () => {
    expect(redactUrl('https://rpc.example.com/v1#token=secret')).toBe('https://rpc.example.com/v1')
  })

  it('redacts credentials in a ws:// endpoint too', () => {
    expect(redactUrl('wss://user:pass@rpc.example.com/ws?apikey=secret123456')).toBe('wss://rpc.example.com/ws')
  })

  it('strips userinfo and query string', () => {
    expect(redactUrl('https://user:pass@portal.example.com/v1?apikey=secret123456')).toBe(
      'https://portal.example.com/v1',
    )
  })

  it('masks SQD key tokens and long opaque path segments', () => {
    expect(redactUrl('https://rpc.example.com/sqd_abc123DEF456')).toBe('https://rpc.example.com/sqd_***')
    expect(redactUrl('https://portal.example.com/datasets/0123456789abcdef0123456789abcdef')).toBe(
      'https://portal.example.com/datasets/***',
    )
  })

  it('returns undefined for an unparseable value rather than leak it', () => {
    expect(redactUrl('not a url')).toBeUndefined()
    expect(redactUrl(undefined)).toBeUndefined()
  })
})

describe('redactText', () => {
  it('redacts an embedded https URL, fragment and all', () => {
    expect(redactText('request to https://user:pass@rpc.example.com/v1?apikey=secret#t=x failed')).toBe(
      'request to https://rpc.example.com/v1 failed',
    )
  })

  it('redacts an embedded ws:// / wss:// endpoint (JSON-RPC providers quote these)', () => {
    expect(redactText('socket wss://k3y@node.example.com/rpc dropped')).toBe(
      'socket wss://node.example.com/rpc dropped',
    )
  })
})

describe('classifyError', () => {
  it('classifies a Portal HttpError by status + redacted url, keeping credentials out of detail', () => {
    const err = Object.assign(new Error('Got 400 from https://portal.example/q?key=secret123456789'), {
      name: 'HttpError',
      response: { status: 400, url: 'https://portal.example/q?key=secret123456789', body: 'not a hypothetical' },
    })
    const info = classifyError('capability', err)
    expect(info).toMatchObject({ check: 'capability', reason: 'http', code: 400 })
    expect(info.endpoint).toBe('https://portal.example/q')
    expect(info.detail).toContain('http 400')
    expect(info.detail).not.toContain('key=secret')
  })

  it('classifies a JSON-RPC error (HTTP 200 with error body) with its code, and includes the request', () => {
    const err = Object.assign(new Error('the method debug_traceBlockByNumber does not exist'), {
      name: 'RpcError',
      code: -32601,
      rpcUrl: 'https://rpc.example/sqd_keyTOKEN1234567',
      rpcMethod: 'debug_traceBlockByNumber',
      rpcParams: ['0x1', { tracer: 'callTracer' }],
    })
    const info = classifyError('stream', err)
    expect(info).toMatchObject({ check: 'stream', reason: 'rpc', code: -32601 })
    expect(info.endpoint).toBe('https://rpc.example/sqd_***')
    expect(info.detail).toContain('debug_traceBlockByNumber')
    expect(info.detail).toContain('callTracer')
  })

  it.each([
    { status: 408, reason: 'timeout' },
    { status: 504, reason: 'timeout' },
    { status: 524, reason: 'timeout' },
    { status: 502, reason: 'http' },
  ])('classifies an HttpError of status $status as $reason, with the status as the code', ({ status, reason }) => {
    const err = Object.assign(new Error(`Got ${status}`), { name: 'HttpError', response: { status } })
    expect(classifyError('stream', err)).toMatchObject({ reason, code: status })
  })

  it('classifies transport timeouts and connection errors', () => {
    expect(classifyError('liveness', Object.assign(new Error('x'), { name: 'HttpTimeoutError' })).reason).toBe(
      'timeout',
    )
    expect(classifyError('liveness', Object.assign(new Error('x'), { name: 'RpcConnectionError' })).reason).toBe(
      'connection',
    )
  })

  it.each([
    ['a socket timeout', Object.assign(new Error('connect ETIMEDOUT 10.0.0.1:443'), { code: 'ETIMEDOUT' })],
    ['a node execution timeout', new RpcError({ code: -32000, message: 'execution timeout' })],
    ['a fetch that failed on a socket timeout', new TypeError('fetch failed', { cause: { code: 'ETIMEDOUT' } })],
    ['a thrown string that says it timed out', 'request timed out'],
  ])('classifies %s as a timeout', (_, error) => {
    expect(classifyError('stream', error).reason).toBe('timeout')
  })

  it('falls back to unknown for an unrecognised error, keeping the message in detail', () => {
    const info = classifyError('stream', new Error('something odd'))
    expect(info.reason).toBe('unknown')
    expect(info.code).toBeUndefined()
    expect(info.detail).toContain('something odd')
  })
})

describe('isRefusal', () => {
  it.each([
    { reason: 'http', code: 401, refusal: true },
    { reason: 'http', code: 403, refusal: true },
    { reason: 'http', code: 429, refusal: true },
    { reason: 'http', code: 400, refusal: false },
    { reason: 'http', code: 503, refusal: false },
    { reason: 'rpc', code: -32005, refusal: true },
    { reason: 'rpc', code: -32601, refusal: true },
    { reason: 'rpc', code: -32000, refusal: false },
    { reason: 'timeout', code: 504, refusal: false },
    { reason: 'http', code: undefined, refusal: false },
  ] as const)('is $refusal for $reason $code', ({ reason, code, refusal }) => {
    expect(isRefusal({ check: 'stream', reason, code, detail: '' })).toBe(refusal)
  })
})

describe('capabilityFailure', () => {
  it('defaults to check=capability, reason=unknown (a not-capable probe is not `stale`)', () => {
    const info = capabilityFailure('probe reported not-capable')
    expect(info.check).toBe('capability')
    expect(info.reason).toBe('unknown')
    expect(info.reason).not.toBe('stale')
    expect(info.detail).toContain('probe reported not-capable')
  })

  it('carries an explicit accurate reason, e.g. timeout', () => {
    expect(capabilityFailure('probe timed out after 20ms', 'timeout').reason).toBe('timeout')
  })
})
