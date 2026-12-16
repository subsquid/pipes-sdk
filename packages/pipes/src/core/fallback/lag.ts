export interface LagInput {
  /** The best head that the other eligible sources claim. */
  others: number | undefined
  frontier: number
  maxLag: number
}

export function needsActiveClaim(input: LagInput): input is LagInput & { others: number } {
  return input.others != null && input.others - input.frontier > input.maxLag
}

/**
 * The lag verdict (WP-63). The active source is lagging only when these are all true:
 * - the frontier is more than `maxLag` behind the others' best claim;
 * - the frontier is within `maxLag` of the active source's claim;
 * - the active source's claim is more than `maxLag` behind the others' best claim.
 *
 * So a slow consumer, or a backfill, never fails a source over.
 */
export function isLagging(input: LagInput & { activeClaim: number | undefined }): boolean {
  // The delivery lag only gates the check: a slow consumer must not fire it.
  if (!needsActiveClaim(input)) {
    return false
  }

  const { others, frontier, maxLag, activeClaim } = input

  if (activeClaim == null) {
    return false
  }

  const backlog = activeClaim - frontier
  if (backlog > maxLag) {
    return false
  }

  const sourceLag = others - activeClaim

  return sourceLag > maxLag
}
