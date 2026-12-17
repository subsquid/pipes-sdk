/**
 * Turns whatever a source throws into a cause for logs and metrics, by the fields the SDK errors
 * carry (`rpcUrl`/`rpcMethod` from `addErrorContext`, `HttpError.response`, the error `name`).
 * `check`, `reason` and `code` are bounded and safe as metric labels; `detail` is for logs only.
 */

import { hasErrorCode, isHttpConnectionError, isSocketError } from '~/http-client/client.js'

import { PaceShortfall } from './pace.js'

/** Which health check tripped — the leading "<…> failed" in the message. */
export type FailedCheck = 'stream' | 'liveness' | 'capability'

/** Coarse, bounded failure category. Kept small so it is safe as a metric label. */
export type FailureReason =
  | 'http'
  | 'rpc'
  | 'timeout'
  | 'connection'
  | 'stale'
  | 'lag'
  | PaceShortfall
  | 'fork'
  | 'unknown'

export interface SourceErrorInfo {
  /** Which check failed. */
  check: FailedCheck
  /** Bounded error category — metric label. */
  reason: FailureReason
  /** HTTP status or JSON-RPC error code, when known — metric label. */
  code?: number
  /** Endpoint URL with credentials redacted — logs only, never a metric label. */
  endpoint?: string
  /** Full human-readable cause, incl. the request when available — logs only. */
  detail: string
}

/**
 * Strip credentials from a URL before it reaches a log line: drop userinfo, query string (where
 * `?apikey=…` lives) and the fragment (`#…`, which can carry a token too), and mask key-like path
 * segments (SQD `sqd_…` tokens and long opaque ids). Returns `undefined` for an unparseable value
 * rather than risk leaking it verbatim.
 */
export function redactUrl(u?: string): string | undefined {
  if (!u) {
    return undefined
  }
  try {
    const url = new URL(u)
    url.username = ''
    url.password = ''
    url.search = ''
    url.hash = ''
    url.pathname = url.pathname.replace(/sqd_[A-Za-z0-9]+/g, 'sqd_***').replace(/[A-Za-z0-9_-]{24,}/g, '***')
    return url.toString()
  } catch {
    return undefined
  }
}

/**
 * Redact every URL embedded in free text — error messages routinely quote the failing URL. Matches
 * both HTTP(S) and WebSocket (`ws://` / `wss://`) endpoints, since JSON-RPC providers quote either.
 */
export function redactText(s: string): string {
  return s.replace(/(?:https?|wss?):\/\/[^\s)'"]+/g, (m) => redactUrl(m) ?? '***')
}

function pickEndpoint(e: any): string | undefined {
  return redactUrl(e?.rpcUrl ?? e?.response?.url ?? e?.url)
}

function requestText(e: any): string | undefined {
  // RpcError is stamped with the offending call by `addErrorContext` (rpc-client).
  if (e?.rpcMethod) {
    const params = e.rpcParams === undefined ? '' : ` ${safeJson(e.rpcParams)}`
    return `${e.rpcMethod}${params}`
  }
  // HttpError carries only the server's *response* body, which still localizes the failure.
  const body = e?.response?.body
  if (body != null) {
    return `response body: ${typeof body === 'string' ? body : safeJson(body)}`
  }
  return undefined
}

function safeJson(v: unknown): string {
  try {
    const s = JSON.stringify(v)
    return s.length > 1000 ? `${s.slice(0, 1000)}…` : s
  } catch {
    return String(v)
  }
}

/**
 * Classify an arbitrary thrown value into a {@link SourceErrorInfo}. `check` is supplied by the call
 * site (the error itself doesn't know which probe ran it).
 */
export function classifyError(check: FailedCheck, err: unknown): SourceErrorInfo {
  const e = err as any
  const endpoint = pickEndpoint(e)
  const request = requestText(e)
  const message = typeof e?.message === 'string' ? e.message : String(e)

  let reason: FailureReason = 'unknown'
  let code: number | undefined

  if (e?.name === 'HttpError' && typeof e?.response?.status === 'number') {
    const status: number = e.response.status
    code = status
    reason = GATEWAY_TIMEOUT_STATUSES.has(status) ? 'timeout' : 'http'
  } else if (isTimeoutError(e) || /timed out/i.test(message)) {
    reason = 'timeout'
  } else if (e?.name === 'RpcConnectionError') {
    reason = 'connection'
  } else if ((e?.name === 'RpcError' || e?.name === 'RpcProtocolError') && typeof e?.code === 'number') {
    // A JSON-RPC error inside an HTTP 200 body surfaces here (e.g. trace/`debug_` disabled).
    reason = 'rpc'
    code = e.code
  } else if (e?.isSqdForkException) {
    reason = 'fork'
  }

  const head = `${check} check failed: ${reason}${code != null ? ` ${code}` : ''}`
  const detail = [head, endpoint && `from ${endpoint}`, message && `(${message})`, request && `request: ${request}`]
    .filter(Boolean)
    .join(', ')

  // Final safety net: the message (and, rarely, the request) can quote the failing URL verbatim,
  // so scrub credentials from the whole detail before it reaches a log line.
  return { check, reason, code, endpoint, detail: redactText(detail) }
}

/** A client, socket or node timeout. An `HttpError` is judged by its status instead. */
function isTimeoutError(e: any): boolean {
  if (e?.name === 'HttpTimeoutError' || hasErrorCode(e, TIMEOUT_CODES)) {
    return true
  }

  return e?.name === 'RpcError' && /execution timeout/i.test(messageOf(e))
}

const REFUSAL_HTTP_STATUSES = new Set([401, 403, 429])
/** JSON-RPC codes of a request the node refuses: over a limit, or a method it does not serve. */
const REFUSAL_RPC_CODES = new Set([-32005, -32601])

/**
 * A data request the source refuses to serve: it is not authorised, it is rate-limited, or it does
 * not serve the method. A source that keeps refusing needs its key, plan or node fixed.
 */
export function isRefusal(cause: SourceErrorInfo): boolean {
  if (cause.code == null) {
    return false
  }

  const httpRefusal = cause.reason === 'http' && REFUSAL_HTTP_STATUSES.has(cause.code)
  const rpcRefusal = cause.reason === 'rpc' && REFUSAL_RPC_CODES.has(cause.code)

  return httpRefusal || rpcRefusal
}

/** Statuses of a request or gateway timeout. */
const GATEWAY_TIMEOUT_STATUSES = new Set([408, 504, 524])

/** Statuses of a rate limit or of an overloaded or failing gateway. A gateway timeout is not one. */
const TRANSIENT_HTTP_STATUSES = new Set([429, 502, 503, 520, 521, 522, 523, 529])

/**
 * Whether a failure can go away on retry: a rate limit (HTTP or JSON-RPC), an overloaded or failing
 * gateway, a dropped connection, or a `RetryError`. A timeout is not: each retry costs the full
 * timeout again. Judged by name and shape, as {@link classifyError} is, because the error classes
 * come from other packages.
 */
export function isTransientError(err: unknown): boolean {
  const e = err as any

  if (e?.name === 'HttpError' && typeof e?.response?.status === 'number') {
    const status: number = e.response.status
    if (status !== 500) {
      return TRANSIENT_HTTP_STATUSES.has(status)
    }

    // A node answers some JSON-RPC errors with a 500; any other 500 body comes from a failing proxy.
    const answers = jsonRpcErrors(e.response.body)
    if (answers === undefined) {
      return true
    }

    return answers.length > 0 && answers.every(isRateLimitAnswer)
  }

  if (e?.name === 'RpcError') {
    if (isRateLimitAnswer(e)) {
      return true
    }
  } else if (SAYS_TIMEOUT.test(messageOf(e)) || isTimeoutError(e)) {
    return false
  }

  // node-fetch, under `@subsquid/http-client`: a request that failed below HTTP.
  const failedBelowHttp = e?.name === 'FetchError' && e?.type === 'system'
  const dropped =
    e?.name === 'RpcConnectionError' ||
    failedBelowHttp ||
    hasErrorCode(e, CONNECTION_FAILURE_CODES) ||
    isSocketError(e) ||
    isHttpConnectionError(e)
  // An older `@subsquid/rpc-client` sets no `name` on `RetryError`.
  const retry = e?.name === 'RetryError' || e?.constructor?.name === 'RetryError'

  return dropped || retry
}

const CONNECTION_FAILURE_CODES = new Set(['ECONNREFUSED', 'EPIPE'])
const TIMEOUT_CODES = new Set(['ETIMEDOUT'])

/** How `@subsquid/evm-rpc` knows a timeout: by the text, or by a proxy's cause code. */
const SAYS_TIMEOUT = /timeout|timed out|time out/i
const TIMEOUT_CAUSES = new Set(['ErrEndpointRequestTimeout', 'ErrFailsafeTimeoutExceeded'])

/** Codes and texts that `@subsquid/evm-rpc` retries as a rate limit. */
const RPC_RATE_LIMIT_CODES = new Set([-32005, -32429, 429])
const SAYS_RATE_LIMIT = /rate limit|too many requests|throughput limit|exceeded .*capacity/i

/** A JSON-RPC error that is a rate limit. A timeout is not, even under a rate-limit code. */
function isRateLimitAnswer(error: any): boolean {
  const message = messageOf(error)
  const rateLimit = RPC_RATE_LIMIT_CODES.has(error?.code) || SAYS_RATE_LIMIT.test(message)

  return rateLimit && !isTimeoutReport(message, error?.data)
}

/** A JSON-RPC error can carry the timeout in its nested causes. */
function isTimeoutReport(message: string, data: unknown): boolean {
  if (SAYS_TIMEOUT.test(message)) {
    return true
  }

  return errorCauses(data).some((c) => TIMEOUT_CAUSES.has(c.code as string) || SAYS_TIMEOUT.test(c.message ?? ''))
}

/** The `code` and `message` of each cause in an RPC error's `data`, along `cause` and through arrays. */
function errorCauses(data: unknown, depth = 0): { code?: unknown; message?: string }[] {
  if (data == null || typeof data !== 'object' || depth > 16) {
    return []
  }

  if (Array.isArray(data)) {
    return data.flatMap((item) => errorCauses(item, depth + 1))
  }

  const { code, message, cause } = data as { code?: unknown; message?: unknown; cause?: unknown }
  const self = { code, message: typeof message === 'string' ? message : undefined }

  return [self, ...errorCauses(cause, depth + 1)]
}

function messageOf(e: any): string {
  return typeof e?.message === 'string' ? e.message : ''
}

/** The `error` of each answer in a JSON-RPC body, or `undefined` for a body that is no JSON-RPC answer. */
function jsonRpcErrors(body: unknown): unknown[] | undefined {
  const parsed = typeof body === 'string' ? safeParse(body) : body
  const items = Array.isArray(parsed) ? parsed : [parsed]
  const jsonRpc =
    items.length > 0 && items.every((item) => item != null && typeof item === 'object' && 'jsonrpc' in item)
  if (!jsonRpc) {
    return undefined
  }

  return items.map((item) => item.error).filter((error) => error != null)
}

function safeParse(text: string): unknown {
  try {
    return JSON.parse(text)
  } catch {
    return undefined
  }
}

/** Build a {@link SourceErrorInfo} for an internal freshness trip that has no thrown error. */
export function freshnessFailure(
  check: FailedCheck,
  reason: 'stale' | 'lag' | PaceShortfall,
  detail: string,
): SourceErrorInfo {
  return { check, reason, detail: `${check} check failed: ${detail}` }
}

/** A capability probe said not-capable without a thrown error. */
export function capabilityFailure(detail: string, reason: FailureReason = 'unknown'): SourceErrorInfo {
  return { check: 'capability', reason, detail: `capability check failed: ${detail}` }
}
