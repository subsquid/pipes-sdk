/**
 * The lag verdict (WP-63). The active source is `behind` only when these are all true:
 * - the frontier is more than `maxLag` behind the others' best claim;
 * - the frontier is within `maxLag` of the active source's claim;
 * - the active source's claim is more than `maxLag` behind the others' best claim.
 *
 * So a slow consumer, or a backfill, never fails a source over.
 */
export type LagVerdict = 'ok' | 'no_reference' | 'claim_unknown' | 'behind'

export interface LagInput {
  /** The best head that the other eligible sources claim. */
  others: number | undefined
  frontier: number
  maxLag: number
}

export function needsActiveClaim(input: LagInput): boolean {
  return input.others != null && input.others - input.frontier > input.maxLag
}

export function judgeLag(input: LagInput & { activeClaim: number | undefined }): LagVerdict {
  const { others, frontier, maxLag, activeClaim } = input
  if (others == null) {
    return 'no_reference'
  }

  // The delivery lag only gates the check: a slow consumer must not fire it.
  if (others - frontier <= maxLag) {
    return 'ok'
  }

  if (activeClaim == null) {
    return 'claim_unknown'
  }

  const backlog = activeClaim - frontier
  if (backlog > maxLag) {
    return 'ok'
  }

  const sourceLag = others - activeClaim

  return sourceLag > maxLag ? 'behind' : 'ok'
}
