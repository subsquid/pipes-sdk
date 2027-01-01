/** The time-box of {@link withTimeout}. */
export type TimeBox = {
  /** `null` or `undefined` disables the time-box. */
  ms: number | null | undefined
  /** The rejection when the time-box expires. */
  error: () => unknown
  /** Once it aborts, the time-box still runs but no longer keeps the process alive. */
  detached?: AbortSignal
}

/** Race `promise` against a time-box that rejects with `box.error()`. */
export function withTimeout<T>(promise: Promise<T>, box: TimeBox): Promise<T> {
  const { ms, detached } = box
  if (ms == null) {
    return promise
  }

  promise.catch(() => {}) // an abandoned (timed-out) promise must not surface as unhandled
  const timer = delay(ms)
  const timeout = timer.promise.then(() => Promise.reject(box.error()))
  const unref = () => timer.unref()
  if (detached?.aborted) {
    unref()
  } else {
    detached?.addEventListener('abort', unref, { once: true })
  }

  return Promise.race([promise, timeout]).finally(() => {
    timer.cancel()
    detached?.removeEventListener('abort', unref)
  })
}

/** Close an iterator without waiting: `return()` of a stalled stream can hang on the same fetch. */
export function safeReturn(it: AsyncIterator<unknown>): void {
  try {
    it.return?.()?.then(
      () => {},
      () => {},
    )
  } catch {
    /* ignore */
  }
}

/**
 * A cancellable timer: `promise` resolves after `ms` unless `cancel()` clears it first. After
 * `unref()` the timer does not keep the process alive.
 */
export function delay(ms: number): { promise: Promise<void>; cancel: () => void; unref: () => void } {
  let timer: ReturnType<typeof setTimeout> | undefined
  const promise = new Promise<void>((resolve) => {
    timer = setTimeout(resolve, ms)
  })

  return {
    promise,
    cancel: () => clearTimeout(timer),
    unref: () => {
      if (typeof timer === 'object' && 'unref' in timer) {
        timer.unref()
      }
    },
  }
}

/** Resolves after `ms`, or as soon as `signal` aborts. With `unref`, the timer does not keep the process alive. */
export function abortableSleep(
  ms: number,
  signal: AbortSignal | undefined,
  { unref = false }: { unref?: boolean } = {},
): Promise<void> {
  return new Promise((resolve) => {
    if (signal?.aborted) {
      resolve()
      return
    }

    const done = () => {
      clearTimeout(timer)
      signal?.removeEventListener('abort', done)
      resolve()
    }
    const timer = setTimeout(done, ms)
    if (unref) {
      timer.unref?.()
    }
    signal?.addEventListener('abort', done, { once: true })
  })
}

/**
 * `iterator.next()`, or `undefined` as soon as `signal` aborts. For a source that cannot cancel its
 * own request: the abandoned `next()` settles on its own.
 */
export async function nextUnlessAborted<T>(
  iterator: AsyncIterator<T>,
  signal: AbortSignal | undefined,
): Promise<IteratorResult<T> | undefined> {
  if (signal?.aborted) {
    return undefined
  }

  return unlessAborted(iterator.next(), signal)
}

/** `promise`, or `undefined` as soon as `signal` aborts; the abandoned promise settles on its own. */
export async function unlessAborted<T>(promise: Promise<T>, signal: AbortSignal | undefined): Promise<T | undefined> {
  if (signal?.aborted) {
    promise.catch(() => {})

    return undefined
  }
  if (!signal) {
    return promise
  }

  promise.catch(() => {}) // an abandoned request must not surface as unhandled

  let onAbort = () => {}
  const aborted = new Promise<undefined>((resolve) => {
    onAbort = () => resolve(undefined)
    signal.addEventListener('abort', onAbort, { once: true })
  })

  try {
    return await Promise.race([promise, aborted])
  } finally {
    signal.removeEventListener('abort', onAbort)
  }
}
