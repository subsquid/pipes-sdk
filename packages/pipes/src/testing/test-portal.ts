import { IncomingMessage, Server, ServerResponse, createServer } from 'http'

import {
  type ChainAnswer,
  type ChainBlock,
  type ChainFault,
  type ChainRequest,
  PortalChain,
  type StreamEndpoint,
} from './portal-chain.js'
import { type MockRpcCall, type RpcRequest, answerRpc } from './portal-rpc.js'
import {
  LOOPBACK,
  WireHead,
  getServerAddress,
  headHeaders,
  listen,
  readBody,
  writeBlocks,
  writeMetadata,
} from './portal-wire.js'

type ValidateRequest = (res: any) => unknown

export type MockResponse =
  | {
      statusCode: 204
      validateRequest?: ValidateRequest
    }
  | {
      statusCode: 200
      data: {
        header: {
          number: number
          hash: string
          timestamp?: number
        }
        logs?: any[]
        instructions?: any[]
        transactions?: any[]
        inputs?: any[]
        outputs?: any[]
        internalTransactions?: any[]
      }[]
      head?: {
        finalized?: { number: number; hash: string }
        latest?: { number: number }
      }
      /** Headers to send in addition to those of `head`. */
      headers?: Record<string, string>
      validateRequest?: ValidateRequest
    }
  | {
      statusCode: 409
      /** The body verbatim: since ADR-011 `error` sits beside `previousBlocks`, or stands alone. */
      data: {
        previousBlocks?: {
          number: number
          hash: string
        }[]
        error?: {
          type: string
          code: string
          message: string
        }
      }
      validateRequest?: ValidateRequest
    }
  | {
      statusCode: 500 | 503 | 529
      validateRequest?: ValidateRequest
    }

export type MockPortal = {
  server: Server
  url: string
  close(): Promise<void>
}

/** A block of the mock chain: a header plus the item lists of its network (`logs`, `instructions`, …). */
export type MockPortalBlock = ChainBlock

/** A stream request the mock portal received, with what it answered and the head it reported. */
export type MockPortalRequest = ChainRequest

/** What the mock portal answered a stream request: blocks, at-head, a fork, a refusal, a fault, a stall, a cut or a raw line. */
export type MockPortalAnswer = ChainAnswer

/** A failure the mock portal serves instead of the next answers: an error status, or a response that stalls. */
export type MockPortalFault = ChainFault

export type MockPortalOptions = {
  /** Blocks with data. Every other block number up to the head exists as an empty block. */
  blocks?: MockPortalBlock[]
  /** The latest head. Defaults to the highest block in `blocks`. */
  latest?: number
  /** The finalized head. `null` makes the dataset report none. Defaults to the latest head. */
  finalized?: number | null
  /** `metadata.kind` of the dataset; it also sets the unit of block timestamps. Defaults to `evm`. */
  kind?: string
  /**
   * The dataset name in the metadata. Defaults to `mock-dataset`. When set, the portal serves at
   * `/datasets/<name>`, as a real portal does, and `url` ends with that path.
   */
  dataset?: string
  /** Other names of the dataset in the metadata. The portal serves at `/datasets/<alias>` too. */
  aliases?: string[]
  /** The most blocks one response covers, like a worker chunk. Defaults to the whole request. */
  blocksPerResponse?: number
  /** How many canonical blocks a 409 carries in `previousBlocks`. Defaults to 10. */
  previousBlocks?: number
  /** Answers 400 to a query whose log requests carry more addresses than this in total. */
  maxAddresses?: number
  /** Called before a stream request is answered, to hold it back. */
  delay?: (request: { endpoint: StreamEndpoint; query: MockPortalRequest['query'] }) => Promise<void> | void
  /** Called before a head request is answered, to hold it back. A throw answers 500. */
  headDelay?: (endpoint: 'head' | 'finalized-head') => Promise<void> | void
  /** Called before a JSON-RPC request (one call or a batch) is answered, to hold it back. */
  rpcDelay?: (calls: readonly MockRpcCall[]) => Promise<void> | void
}

export type { MockRpcCall } from './portal-rpc.js'

export type MockChainPortal = MockPortal & {
  /** Every stream request, in the order the portal received them, with the status it got. */
  requests: MockPortalRequest[]
  /**
   * The JSON-RPC endpoint over the same chain: an EVM node answering `eth_chainId`,
   * `eth_blockNumber`, `eth_getBlockByNumber` and `eth_getLogs`. A fault set with `fail` reaches the
   * next request of either kind.
   */
  rpcUrl: string
  /** Every JSON-RPC call, in the order the portal received them, with what it answered. */
  rpcCalls: MockRpcCall[]
  /** Extends the chain above the head and moves the head to the last new block. */
  append(...blocks: MockPortalBlock[]): void
  /**
   * Replaces every block above `at` with `branch` and new empty blocks. A request anchored on a
   * replaced block then gets a 409. Blocks in `branch` need hashes of their own.
   */
  fork(at: number, branch?: MockPortalBlock[]): void
  setHead(head: { latest?: number; finalized?: number | null }): void
  /**
   * Answers the next stream requests with a failure instead of data. `{ stallAfter: n }` sends the
   * headers and `n` blocks, then holds the response open until the client gives up on it.
   * `{ cutAfter: n }` sends `n` blocks and half of the next, then ends the body. `{ lineAfter: n, line }`
   * sends `n` blocks and then `line`, ended by a newline.
   */
  fail(fault: MockPortalFault): void
}

// The list form comes first and again last, so code written against the list-only signature keeps
// compiling: inference inside an argument (`mockPortal(items.map(...))`) settles on the first
// overload, while `Parameters<typeof mockPortal>` and `ReturnType` read the last one.
/**
 * Starts a local portal.
 *
 * Given options, it answers every request from a chain it holds, the way the real portal does:
 * it filters EVM logs, transactions, traces and state diffs by the query and its relation flags,
 * reports heads, answers 204 at the head and 409 to a parent hash that is not on the chain. A
 * restarted pipe, a fork, or a re-request therefore needs no scripted response.
 *
 * Given a list of responses, it answers stream requests with them in order, and with 500 after the
 * list ends. Use it to send an exact response, such as a malformed one.
 *
 * @example
 * ```ts
 * const portal = await mockPortal({
 *   blocks: [mockBlock({ number: 10, transactions: [{ logs: [event] }] })],
 *   finalized: 5,
 *   latest: 20,
 * })
 *
 * portal.fork(7)
 * portal.append(mockBlock({ number: 21 }))
 * ```
 */
export function mockPortal(mockResponses: MockResponse[], options?: { finalized?: boolean }): Promise<MockPortal>
export function mockPortal(options: MockPortalOptions): Promise<MockChainPortal>
export function mockPortal(mockResponses: MockResponse[], options?: { finalized?: boolean }): Promise<MockPortal>
export function mockPortal(
  input: MockResponse[] | MockPortalOptions,
  options: { finalized?: boolean } = {},
): Promise<MockPortal | MockChainPortal> {
  return Array.isArray(input) ? scriptedPortal(input, options) : chainPortal(input)
}

// A real portal serves a dataset under its name and under each alias.
function stripDatasetPath(url: string, options: MockPortalOptions): string {
  const names = options.dataset === undefined ? [] : [options.dataset, ...(options.aliases ?? [])]
  for (const name of names) {
    const prefix = `/datasets/${name}`
    if (url.startsWith(`${prefix}/`)) {
      return url.slice(prefix.length)
    }
  }

  return url
}

async function chainPortal(options: MockPortalOptions): Promise<MockChainPortal> {
  const chain = new PortalChain(options)
  const rpcCalls: MockRpcCall[] = []

  const handle = async (req: IncomingMessage, res: ServerResponse) => {
    const body = await readBody(req)
    const url = stripDatasetPath(req.url ?? '', options)

    if (url.startsWith('/metadata')) {
      writeMetadata(res, options.kind ?? 'evm', options.dataset, options.aliases)

      return
    }

    if (url === '/head' || url === '/finalized-head') {
      await options.headDelay?.(url === '/head' ? 'head' : 'finalized-head')

      const number = url === '/head' ? chain.latest : chain.finalized
      // The client reads a `null` body as "no head"; a 404 would fail the request instead.
      const head = number === null ? null : { number, hash: chain.hash(number) }

      res.writeHead(200, { 'Content-Type': 'application/json' })
      res.end(JSON.stringify(head))

      return
    }

    const timestamp = url.match(/^\/timestamps\/(\d+)\/block$/)
    if (timestamp) {
      writeTimestampBlock(res, chain.blockAt(Number(timestamp[1])))

      return
    }

    if (url === '/rpc') {
      const parsed = JSON.parse(body) as RpcRequest | RpcRequest[]
      const batch = Array.isArray(parsed)
      const requests = batch ? parsed : [parsed]
      const calls: MockRpcCall[] = requests.map(({ method, params }) => ({ method, params: params ?? [] }))
      rpcCalls.push(...calls)

      await options.rpcDelay?.(calls)
      const fault = chain.takeFault()
      const replies =
        fault !== undefined && 'status' in fault ? [] : requests.map((request) => answerRpc(chain, request))
      const envelopes = requests.map((request, i) => ({ jsonrpc: '2.0', id: request.id ?? null, ...replies[i] }))

      writeRpc(res, batch ? envelopes : envelopes[0], fault)
      for (const [i, call] of calls.entries()) {
        Object.assign(call, fault === undefined ? replies[i] : { fault: faultName(fault) })
      }

      return
    }

    if (url === '/stream' || url === '/finalized-stream') {
      const endpoint: StreamEndpoint = url === '/stream' ? 'stream' : 'finalized-stream'
      const query = JSON.parse(body)

      const request = chain.receive(endpoint, query, req.headers)
      await options.delay?.({ endpoint, query })
      const answer = chain.answer(request)
      writeAnswer(res, answer, request.head as WireHead)

      return
    }

    res.writeHead(404)
    res.end()
  }

  const server = await listen((req, res) => {
    handle(req, res).catch((error) => {
      res.writeHead(500)
      res.end(String(error))
    })
  })

  const address = getServerAddress(server)
  const url = options.dataset === undefined ? address : `${address}/datasets/${options.dataset}`

  return {
    server,
    url,
    rpcUrl: `${url}/rpc`,
    requests: chain.requests,
    rpcCalls,
    append: (...blocks) => chain.append(blocks),
    fork: (at, branch) => chain.fork(at, branch),
    setHead: (head) => chain.setHead(head),
    fail: (fault) => chain.fail(fault),
    close: () =>
      new Promise<void>((resolve, reject) => {
        // A held-back request would otherwise keep the server open.
        server.closeAllConnections()
        server.close((err) => (err ? reject(err) : resolve()))
      }),
  }
}

function faultName(fault: ChainFault): string {
  if ('status' in fault) {
    return `status ${fault.status}`
  }

  return 'stallAfter' in fault ? 'stall' : 'cutAfter' in fault ? 'cut' : 'line'
}

/**
 * A JSON-RPC answer, or the fault that replaces it: an error status, a response held open, half the
 * body, or a line in place of the body. A JSON-RPC body has no blocks to send first, so the
 * counts of a stall, a cut or a line do not apply.
 */
function writeRpc(res: ServerResponse, body: unknown, fault: ChainFault | undefined) {
  if (fault !== undefined && 'status' in fault) {
    res.writeHead(fault.status, fault.retryAfter != null ? { 'Retry-After': fault.retryAfter } : {})
    res.end()

    return
  }

  res.writeHead(200, { 'Content-Type': 'application/json' })
  const text = JSON.stringify(body)

  if (fault === undefined) {
    res.end(text)
  } else if ('stallAfter' in fault) {
    // Held open until the client gives up on it or the portal closes.
    res.flushHeaders()
  } else if ('cutAfter' in fault) {
    res.end(text.slice(0, Math.floor(text.length / 2)))
  } else {
    res.end(fault.line)
  }
}

/** The portal's answer to a time after its head is a 404 with its error envelope. */
function writeTimestampBlock(res: ServerResponse, block: number | undefined) {
  res.writeHead(block === undefined ? 404 : 200, { 'Content-Type': 'application/json' })

  if (block === undefined) {
    res.end(
      JSON.stringify({
        error: { type: 'invalid_request_error', code: 'not_found', message: 'block not in hotblocks' },
      }),
    )

    return
  }

  res.end(JSON.stringify({ block_number: block }))
}

function writeAnswer(res: ServerResponse, answer: ChainAnswer, head: WireHead) {
  switch (answer.kind) {
    case 'blocks':
      writeBlocks(res, answer.blocks, head)
      res.end()
      break

    case 'stalled':
      writeBlocks(res, answer.blocks, head)
      // With no block written, Node holds the headers back, and the client would wait for them instead.
      res.flushHeaders()
      break

    case 'cut': {
      writeBlocks(res, answer.blocks, head)
      const line = answer.cutBlock ? JSON.stringify(answer.cutBlock) : ''
      res.end(line.slice(0, Math.floor(line.length / 2)))
      break
    }

    case 'line':
      writeBlocks(res, answer.blocks, head)
      res.end(answer.line + '\n')
      break

    case 'at-head':
      res.writeHead(204)
      res.end()
      break

    case 'fork':
      res.writeHead(409, { 'Content-Type': 'application/json', ...headHeaders(head) })
      res.end(JSON.stringify({ previousBlocks: answer.previousBlocks }))
      break

    case 'refused':
      res.writeHead(400, headHeaders(head))
      res.end(answer.message)
      break

    case 'fault':
      res.writeHead(answer.status, answer.retryAfter != null ? { 'Retry-After': answer.retryAfter } : {})
      res.end()
      break
  }
}

async function scriptedPortal(
  mockResponses: MockResponse[],
  { finalized = false }: { finalized?: boolean },
): Promise<MockPortal> {
  const promise = new Promise<Server>((resolve, reject) => {
    let requestCount = 0

    const streamUrl = finalized ? '/finalized-stream' : '/stream'

    const server = createServer((req: IncomingMessage, res: ServerResponse) => {
      if (req.url?.startsWith('/metadata')) {
        writeMetadata(res, 'evm')

        return
      } else if (req.url !== streamUrl) {
        res.statusCode = 404
        res.end()
        return
      }

      const mockResp: MockResponse | undefined = mockResponses[requestCount]
      if (!mockResp) {
        let body = ''
        req.on('data', (chunk) => {
          body += chunk
        })
        req.on('end', () => {
          res.statusCode = 500
          res.end()
        })

        return
      }

      let body = ''
      req.on('data', (chunk) => {
        body += chunk
      })
      req.on('end', () => {
        mockResp.validateRequest?.(body ? JSON.parse(body) : undefined)

        switch (mockResp.statusCode) {
          case 200:
            res.setHeaders(new Map(Object.entries(mockResp.headers ?? {})))
            writeBlocks(res, mockResp.data, mockResp.head)
            break

          case 409:
            res.writeHead(mockResp.statusCode, { 'Content-Type': 'application/json' })
            res.write(JSON.stringify(mockResp.data))
            break
          default:
            res.writeHead(mockResp.statusCode)
            break
        }

        requestCount++

        res.end()
      })
    })

    server.listen(0, LOOPBACK, () => {
      resolve(server)
    })

    server.on('error', (e) => {
      reject(e)
    })
  })

  const server = await promise

  const portal: MockPortal = {
    server,
    url: getServerAddress(server),
    close: () =>
      new Promise<void>((resolve, reject) => {
        server.close((err) => {
          if (err) return reject(err)
          resolve()
        })
      }),
  }

  return portal
}

/** @internal */
export async function readAll<T>(stream: AsyncIterable<{ data: T[] }>): Promise<T[]> {
  const res: T[] = []

  for await (const chunk of stream) {
    res.push(...chunk.data)
  }

  return res
}
