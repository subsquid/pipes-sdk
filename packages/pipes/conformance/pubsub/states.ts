import { ChunkedSqlitePubsubState, type PubsubState } from '~/targets/pubsub/index.js'

import { type OutboxReader, readOutboxChunks, readOutboxRows } from './probe.js'

/** A state implementation the class-C suites run on, and what a suite must know to check its file. */
export type PubsubStateVariant = {
  /** The class name: it is in the suite titles, and it names the state to a child process. */
  name: string
  /** The `state` option of the target, for a state file at `path`. */
  option: (path: string) => { path: string } | PubsubState
  /** The table that holds the outbox: a kill point names a statement by its table (`labelOf`). */
  outbox: string
  /** The table that holds the operations a fork can still roll back. */
  manifest: string
  /** The statements, as `labelOf` names them, that store the outbox rows of a batch of `rows` operations. */
  outboxInserts: (rows: number) => string[]
  readOutbox: OutboxReader
}

/**
 * The default state: the target builds it from a path. It writes each outbox row of a small batch
 * by itself, and deletes the confirmed rows of a batch with one range statement.
 */
export const SQLITE_STATE: PubsubStateVariant = {
  name: 'SqlitePubsubState',
  option: (path) => ({ path }),
  outbox: 'outbox',
  manifest: 'manifest',
  outboxInserts: (rows) => Array.from({ length: rows }, () => 'insert outbox'),
  readOutbox: readOutboxRows,
}

const CHUNKED_STATE: PubsubStateVariant = {
  name: 'ChunkedSqlitePubsubState',
  option: (path) => new ChunkedSqlitePubsubState({ path }),
  outbox: 'outbox_chunks',
  manifest: 'event_manifest_chunks',
  outboxInserts: () => ['insert outbox_chunks'],
  readOutbox: readOutboxChunks,
}

export const PUBSUB_STATES = [SQLITE_STATE, CHUNKED_STATE]

export function stateNamed(name: string): PubsubStateVariant {
  const state = PUBSUB_STATES.find((candidate) => candidate.name === name)
  if (state === undefined) {
    throw new Error(`no state implementation is named '${name}'`)
  }

  return state
}
