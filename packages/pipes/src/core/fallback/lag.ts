/**
 * The lag verdict, pure: the client gets the heights, this says what they mean (WP-63).
 *
 * Two heights are kept apart. A source *claims* a height: its head endpoint, unverified. The pipe
 * was *served* a height: the last block delivered, from any source (the frontier). The active
 * source is `lagging` only when all three are true, each against the other sources' best claim:
 * - the frontier is more than `maxLag` behind it (delivery lag). Within that, the active source
 *   cannot be behind by more, so its claim is not needed;
 * - the frontier is within `maxLag` of the active source's own claim: the pipe has read what the
 *   source claims. A source that has more to give keeps the pipe, so a backfill reads it and a
 *   slow consumer works through it;
 * - the active source's claim trails it by more than `maxLag`. A pipe that is behind only because
 *   its consumer is slow (the source claims the tip) never fails over.
 *
 * Nothing is latched per stream: a backfill never fires before the pipe reaches the source's head.
 */

/**
 * - `ok`: the source is not behind, or it still has blocks for the pipe;
 * - `no_reference`: no other source's claim is known;
 * - `claim_unknown`: the pipe is behind, but the active source's claim is not known;
 * - `behind`: the active source's claim trails the others' by more than `maxLag`, and the pipe has
 *   read what it claims.
 */
export type LagVerdict = 'ok' | 'no_reference' | 'claim_unknown' | 'behind'

export interface LagInput {
  /** The best claim of the other eligible sources, if one is known. */
  others: number | undefined
  /** The last block delivered to the pipe. */
  frontier: number
  maxLag: number
}

/** Whether {@link judgeLag} needs the active source's claim for this input. */
export function needsActiveClaim(input: LagInput): boolean {
  return input.others != null && input.others - input.frontier > input.maxLag
}

/** The verdict, with the active source's claim (`undefined` when unknown or not requested). */
export function judgeLag(input: LagInput & { activeClaim: number | undefined }): LagVerdict {
  const { others, frontier, maxLag, activeClaim } = input
  if (others == null) {
    return 'no_reference'
  }

  // A claim against the frontier, on purpose: the delivery lag gates the check, it never fires it.
  if (others - frontier <= maxLag) {
    return 'ok'
  }

  if (activeClaim == null) {
    return 'claim_unknown'
  }

  // The source still has blocks that the pipe has not read.
  const backlog = activeClaim - frontier
  if (backlog > maxLag) {
    return 'ok'
  }

  // A claim against a claim: the decision itself. Within it, the consumer is what is slower.
  const sourceLag = others - activeClaim

  return sourceLag > maxLag ? 'behind' : 'ok'
}
