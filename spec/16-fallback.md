# 16 — Multi-source fallback (DEF-60…, WP-60…, INV-60…, LIV-60…, FM-60…, OB-60…)

A pipe may read from an ordered list of block sources instead of one. This module
specifies how the list is driven: which source is read, when the read moves to another
source, and what must remain true of the delivered stream while it moves. It extends the
single-source ingestion contract (04) — every property there continues to hold of the
stream a source list produces — and adds nothing to the sink contract: a sink cannot tell
a multi-source pipe from a single-source one (INV-60). This module serves REQ-24.

Bands reserved for this module: `DEF-60…69`, `WP-60…79`, `INV-60…69`, `LIV-60…64`,
`FM-60…69`, `OB-60…69`.

## Model

**DEF-60 — Source.** A block-stream provider satisfying the ingestion read contract
(WP-10…WP-16): given a start position and an optional parent-hash anchor it yields
batches in ascending block order, and signals a fork rather than serving a divergent
chain. A source carries a **commitment** (DEF-61) and a **name** used only for reporting.

**DEF-61 — Commitment.** Whether a source serves only finalized blocks (`finalized`) or
serves to the chain tip and may fork (`hot`). A source's commitment is a property of the
source; a consumer of the pipe may *raise* the effective commitment of a read but never
lower it (INV-63).

**DEF-62 — Source list.** A non-empty sequence of sources in descending preference.
Position 0 is the **primary**; the rest are **standbys**. All sources in a list MUST
answer the same query, so that their outputs are interchangeable at any block boundary.

**DEF-63 — Active source.** The single source the pipe is currently reading. At most one
source is read at a time; a list is not a fan-out.

**DEF-64 — Health.** A per-source value in {`healthy`, `unhealthy`, `unknown`}. `unknown`
is the initial and post-cooldown value and means *not yet disproven*: it is eligible to
be read, because reading is the fastest test of a source. `healthy` additionally requires
confirmed capability (DEF-65).

**DEF-65 — Capability.** Evidence that a source can serve *this pipe's query* at the
indexing frontier, not merely that it is reachable. Delivering a batch is evidence; so is
a successful probe of a one-block slice of the same query. Liveness alone is not. The
probe slice is at the blocks the pipe reads next, `P-FB-PROBE-LOOKAHEAD` past the last
delivered block, and at least `P-FB-PROBE-TIP-MARGIN` below the head the probed source last
answered, never below block 0. Without that margin a slice can wait at the tip for a block that is
not there yet, and one probe turns into a sustained head-poll loop on the probed source. A source
is probed only after it answered a head.

**DEF-66 — Detection.** The sensing half of the machinery: the probes, polls and clocks
that produce a source's health and the freshness **verdicts** (DEF-67). Detection owns
every threshold.

**DEF-67 — Verdict.** A conclusion detection attaches to an event, so that the deciding half
never re-derives it: `lagging` (the head the active source claims trails the best head the
other sources claim by more than the configured allowance, and the pipe has read the active
source to within that allowance of its own head, WP-63), `stale` (the active source has spent
longer than the configured window answering without delivering a block), `too slow` (a
starvation window found that the active source supplies blocks too slowly for the pipe to keep
up, WP-71), `behind` (a source's reach has fallen under the pipe such that reading it would only
stall; judged by the last head the source answered, so a failed poll does not hide an older
answer that was too low). A head a source *claims* is unverified; the blocks it *served* are verified by the data.
A verdict compares claims with claims, or served blocks with time, and the text of each rule says
where it compares a claim with the last delivered block.

**DEF-68 — Strategy.** The deciding half: a total function from an event and a snapshot
of detection's output to one of `use(i)`, `failover`, `hold`, `abort`. It chooses; it
never senses (ADR-25).

**DEF-69 — Unproductive wait.** Time the active source has spent answering without
delivering a block, accumulated across consecutive empty batches and reset by the first
batch that carries one. It excludes time the *consumer* spends between batches: a slow
sink MUST NOT make a healthy source look stalled.

## Driving the list (WP-60…)

**WP-60 — Selection.** When no source is being read — at start, or after the active
source was abandoned — the pipe reads the most-preferred source that is not `unhealthy`
and not `behind` (DEF-67); a `behind` source is read only when it is the sole one left
(ADR-25 §4). With none, it waits `P-FB-ALLDOWN-POLL-MS` and selects again; once the configured all-down
timeout (unbounded by default) has elapsed, it fails the read. Among the sources that are not
`behind` — or among the `behind` ones, when no other is eligible — a source that failed while read
since the last delivered batch is selected again only when every other one has also failed since
then. Only a batch that carries blocks, read as valid, ends the round; an empty batch is not
progress (DEF-69): a failure slower than `P-FB-COOLDOWN-MS`, such as a request timeout, lets the
first failed source return to `unknown` before the next one fails, and the most-preferred rule
alone would alternate between the two and never reach a third. A switch-up (WP-63) also counts
every source more preferred than its target as tried in the round: if the target fails at once,
the pipe goes back to a less-preferred source, normally the one it left. A source in its
stay-away (WP-72) is selected only when every other candidate is also in one. Under `eager`,
while the source read last is eligible and has not failed in the round, a more-preferred source
that has not served its probation (WP-63) is also selected only when no other candidate is left:
a read started after a fork stays on the source it read, and does not go back to a source that
has just left its cooldown.

**WP-61 — Reading and resuming.** The pipe reads the active source from the position
after the last block delivered to the sink, anchored to that block's hash. This is the
same resume the ingestion contract already specifies (WP-12), applied unchanged when the
position was reached through a different source.

**WP-62 — Switch points.** A switch MUST occur only between batches: after a batch has
been delivered and before the next is requested. Mid-batch switching is not permitted,
because a partially consumed batch has no resume position (INV-61).

**WP-63 — Boundary decision.** After each delivered batch the pipe refreshes the other
sources' heads (subject to `P-FB-HEAD-TTL-MS`), updates the freshness gauges, and consults
the strategy with a `batch` event carrying the `lagging`, `stale` and `too slow` verdicts.
`lagging` needs the active source's own head only when the last delivered block is more than
`P-FB-MAX-LAG-BLOCKS` below the others' best head; at the tip the boundary MUST NOT request it.
That request is time-boxed by `P-FB-ACTIVE-HEAD-TIMEOUT-MS`, not by the standby limit: the active
source's head request waits behind its own data requests, and an unknown head decides nothing. On
a finalized read, `lagging` fails the source over only when it held at every boundary for
`P-FB-FINALIZED-LAG-GRACE-MS`, because finality moves in steps and one source can report a step
before the others. A boundary that does not know the active head keeps that timer, and any other
boundary without `lagging` stops it.
A slow consumer MUST NOT make a source `lagging`: the verdict compares the active source's head
with the others' heads, and a source whose head is more than `P-FB-MAX-LAG-BLOCKS` beyond the
last delivered block still has blocks for the pipe. When the source's last answered head, however
old, leaves such a backlog, the boundary MUST NOT wait for a new one, so a backfill never waits on
the active source's head. Before a failover on a cached active head, the boundary requests it
again, at least as fresh as the reference: an answer to an earlier request, late or not, does not
count. A failed request for the active source's head is not a
liveness failure, and an unknown active head decides nothing. The refresh
runs only when something can consume it — lag detection enabled, the `stale` verdict
raised, or a more-preferred source available to reclaim;
otherwise the boundary MUST NOT poll standbys (at tip pace the batch cadence outruns
`P-FB-HEAD-TTL-MS`, so an unconditional refresh degenerates to one poll per batch per
standby). `use(i)`
switches to a different source without penalising the active one; `failover` abandons
the active source, recording a cause; `hold` continues. Under `eager`, `use(i)` switches up only to
a source that has served its probation: at each boundary, each more-preferred `healthy` source
outside its stay-away records whether it is `behind`; its probation starts at the first boundary
that finds it not `behind`, and starts over when a boundary finds it `behind`, when it goes
`unhealthy`, and when it becomes active. It is served after `P-FB-SWITCH-UP-PROBATION-MS`
without a new start.

**WP-64 — Stall decision.** While a request to the active source is outstanding, the pipe
consults the strategy every `P-FB-TICK-MS` with a `stall` event carrying the elapsed
unproductive wait (DEF-69) and the `stale` verdict. `failover` abandons the source;
anything else keeps waiting. A fresher source is one whose head is past the last delivered
block; before the first block of a read that starts after block 0, past the block before its
start. A resumed read that waits for the next block of a stalled chain holds. A source that keeps *answering* without progressing — a
finalized-only source parked at its finality frontier answers "nothing yet" indefinitely
— MUST be recognised by this path or the boundary path; a definition of staleness that
resets on an empty answer does not satisfy this (ADR-25).

**WP-65 — Probing.** A standby's capability is re-tested no more often than
`P-FB-PROBE-INTERVAL-MS`, never concurrently with itself, and time-boxed by
`P-FB-PROBE-TIMEOUT-MS`, its retries and their pauses included. A probe is fire-and-forget: it MUST NOT block a batch boundary. A
probe verdict that arrives after the read it was issued for has ended MUST be discarded
(INV-66). A probe slice that fails transiently — a rate limit, an overloaded or failing gateway,
a dropped connection — says nothing about capability: it is read again after each pause of
`P-FB-PROBE-RETRY-MS`, and if it still fails, the failure counts as a liveness failure and the
next probe waits `P-FB-COOLDOWN-MS`, and never less than `P-FB-PROBE-INTERVAL-MS`, also in a stream restarted after a fork. A timeout is not transient here, and a refusal to serve the
query is a capability failure. A custom probe that throws a transient error is a liveness
failure in the same way. The slice is at the height DEF-65 gives. When its read ends or its time-box expires, a probe sends no new request and stops its request in flight.
A JSON-RPC transport cannot stop a request it has sent: that request ends within its own request
timeout and retry budget (`P-FB-RPC-REQUEST-TIMEOUT-MS`, `P-FB-RPC-RETRY-SCHEDULE-MS`).

**WP-66 — Head polling.** Each source's head is polled at *its own* commitment unless the
read has a forced commitment, in which case that one applies to every source. Polls are
cached for `P-FB-HEAD-TTL-MS` and time-boxed by `P-FB-HEAD-TIMEOUT-MS` (the active source's head
by `P-FB-ACTIVE-HEAD-TIMEOUT-MS`, WP-63); a timed-out standby poll counts as a liveness failure
and contributes no head. An answer that arrives after its poll timed out
replaces that poll's failure, unless a newer sample replaced it first, proves no liveness, and is
cached from when it arrived. While that answer is within `P-FB-HEAD-TTL-MS`, a boundary that needs a standby head requested in it sends that standby no new request, because it would only time out again, and that standby cannot settle a pace window (WP-71). The active source's head is requested again even so (WP-63). A timed-out poll does not cancel its request, so a source has at most
one head request in flight: a poll that finds one sends none and records nothing, neither a
sample nor a liveness failure. The aggregate lookup is the exception: it asks every source, busy or
not, because a source that missed the finalized lookup can still answer the hot one, and a lookup
with no head starts the pipe at block 0. What a request finds out still counts after its read
ends: its answer, and a standby's liveness result. It does not count after a read at another
commitment starts. A read that has ended sends no new request. A head and the pipe position it is
compared against MUST be sampled at the same instant. Only the head *number* is consumed,
so a source offering a number-only poll (`eth_blockNumber` on an RPC source) MUST be
polled through it rather than through a full block-reference lookup.

**WP-67 — Health transitions.** A stream error, a capability failure, or
`P-FB-LIVENESS-FAIL` consecutive liveness failures make a source `unhealthy` for
`P-FB-COOLDOWN-MS`, after which it returns to `unknown`. `P-FB-LIVENESS-RECOVER` consecutive
liveness passes *and* confirmed capability make it `healthy`. Going unhealthy discards a
source's capability confirmation, so a source that stays reachable while failing the real
query cannot flap back on liveness alone.

**WP-68 — Read-through cache exclusivity.** A source list is not compatible with the
read-through block cache, which keys and fetches through a single portal identity. The
combination MUST be rejected when the pipe is constructed rather than silently ignoring
the cache or caching one source's answers under another's identity.

**WP-69 — Symbolic range resolution.** Resolving a symbolic range bound (`latest`, or a
timestamp) over a source list uses the highest head any source reports, and each poll is
time-boxed (`P-FB-HEAD-TIMEOUT-MS`). The result MUST distinguish *"no source could be
asked"* from *"there is no head"*: the former fails the read, because a resolver that
reads an unanswered lookup as "no head" resolves `latest` to the genesis block and
silently backfills the entire chain. While no source answers, the lookup asks every source
again each `P-FB-ALLDOWN-POLL-MS` and logs one warning; it fails with the all-sources-down
error after `P-FB-ALLDOWN-TIMEOUT-MS`. A timestamp bound requires at least one source able
to resolve it.

**WP-70 — Transport retry budget.** A source in a list retries a retryable transport
failure a bounded number of times (`P-FB-SOURCE-RETRIES`, configurable for the list)
before the failure is reported to the machinery, rather than the unbounded retry a lone
source performs (ADR-10). Both
extremes are wrong here: retrying forever waits on a struggling source instead of using
the standby that exists for it, and not retrying at all spends a switch on every transient
status. Settings supplied for a specific source override this, and a pre-built transport
client is used as given. A JSON-RPC source in a list also bounds each request
(`P-FB-RPC-REQUEST-TIMEOUT-MS`) and never retries a timeout, because each retry costs the full
timeout again; it retries other transport failures after the pauses of
`P-FB-RPC-RETRY-SCHEDULE-MS`, the first long enough to outlast a rate limiter. Without a
request timeout a stuck request never reaches the machinery, and each poll the machinery stops
waiting for keeps a slot of the client's request capacity. A JSON-RPC source needs optional
peer packages: when one is missing, building the source list fails with an error that names
them. Found at the first read instead, the missing package would look like a source fault and
fail the source over again and again.

**WP-71 — Pace check.** A head claim is unverified, so `lagging` alone keeps a source that
claims the tip but does not deliver it. While the last delivered block stays more than
`P-FB-MAX-LAG-BLOCKS` below the best head of the other sources, the pipe adds up two times: the
wait on the active source for batches, the boundary's wait for its head included, and the time
the consumer holds the batches. Each time the wait is more than `P-FB-PACE-WINDOW-MS`, the window
is judged. The source and the consumer run one after the other, so the source must supply enough
blocks for the pipe as a whole to outpace the chain. A consumer slower than
`P-FB-CONSUMER-HEADROOM` times the chain's rate is not compensated for: the source then needs that
multiple, and the consumer is reported as the bottleneck. A slow consumer alone MUST NOT fail a
source over. A source found too slow carries the verdict `too slow`, except when it delivered
blocks, an earlier window on the same read passed, and the windows found too slow in a row add up
to no more than `P-FB-SLOWDOWN-GRACE-MS`. The chain's growth comes from heads requested in the
boundary that opens or judges a window, not from cached ones, and from one source: the one with
the best head when the window opened. The window's time runs between the requests of those two
heads; two heads requested at the same time judge no window. A late answer to a timed-out request is no such head (WP-66). If that source has no such head when the window is judged,
or that head is more than `P-FB-MAX-LAG-BLOCKS` below the best one, a new window opens and the
window is neither passed nor failed; when no such head shows the pipe more than `P-FB-MAX-LAG-BLOCKS` behind, the window stays open instead. While no cached head can settle an open window, from the source that opened it or one that shows the pipe behind, and the pipe has not reached the head that opened it, a boundary requests no head for the window. Before a window opens, the same applies while no cached head shows the pipe behind. A head that answered late, within `P-FB-HEAD-TTL-MS`, does not count (WP-66). A window closes only when such heads confirm that the pipe is back within
`P-FB-MAX-LAG-BLOCKS`; a boundary with no such head keeps the window. Without a head from the source that opened the window, they confirm it only when the pipe is also within `P-FB-MAX-LAG-BLOCKS` of the best head at the window's opening. A switch closes the window.
The cause names the shortfall: `no_delivery`, `slower_than_chain` or `too_slow_for_pipeline`.

**WP-72 — Stay-away.** A source left for `too slow` still claims the tip, and a claim is all
that switch-up can check. Switch-up therefore passes over it for `P-FB-RECLAIM-BACKOFF-MS`, and
selection passes over it while another source is eligible (WP-60). The delay doubles each time the
source fails in the same way again, up to `P-FB-MAX-RECLAIM-BACKOFF-MS`, and starts again from the
base when the source, taken back, served for longer than it was kept away without a window found
too slow. The spell belongs to the source, not to a read, because a pipe opens a new read after
each fork. When the active source is `too slow`, a source that is `behind` cannot take over, and
an exhausted one can only when every other eligible one is also exhausted: the failover then ends
the round (WP-60). If every other eligible source that can take over is in its stay-away, the strategy
MUST NOT alternate between them: it goes back to the one that supplied blocks fastest at its
failure, if that rate beats the active source's, and its stay-away ends; otherwise it holds.

## Deliberately unspecified

These are free for an implementation to choose; conformance tests MUST NOT pin them.

- Which source's dataset metadata (name, aliases, start block) the list reports, and
  whether that value changes across a switch. Only the *block* stream is specified to be
  indistinguishable (INV-60).
- The order in which standby heads are polled, and whether polls run concurrently.
- The wording of any diagnostic message; only the bounded fields of a cause (OB-61) and
  the fact of a single transition log (OB-66) are contractual.

## Safety (INV-60…)

**INV-60 — Sink indistinguishability.** [response]
The sequence of blocks a sink receives from a source list is a sequence it could have
received from a single source: ascending, gapless, without duplicates across a switch,
and with fork signals delivered unchanged.
*Why:* the whole construction is only admissible if it cannot be observed downstream.
*Check:* CT-1 oracle comparison of a multi-source run against a single-source run over
the same synthetic chain.

**INV-61 — Switch continuity.** [transition]
A switch preserves the resume position exactly: the next source is asked for the block
after the last one delivered, anchored to its hash. No block is delivered twice and none
is skipped.
*Why:* a gap is silent data loss; an overlap corrupts append-only sinks.
*Check:* CT-1 forced-switch scenarios asserting the requested start of every source read.

**INV-62 — Fork propagation.** [transition]
A fork signalled by any source propagates to the pipe's fork path unchanged. It is never
converted into a source failure, never triggers a switch, and never selects a different
source as a way of avoiding it.
*Why:* a fork is a statement about the chain, not about the source; switching would
resume from an invalid position (ADR-1).
*Check:* CT-3 fork injected on the active source and on a source reached after a switch.

**INV-63 — Commitment is raise-only.** [state]
A source list reports itself finalized only if *every* member is finalized-only. A
consumer's declared commitment may raise a read's finality but MUST NOT lower a source's
own: a source declared finalized-only never serves reorg-able blocks because the list as
a whole is hot.
*Why:* the reported value gates whether a sink keeps its rollback machinery, and whether
a finalized-only sink forces the finalized route (ADR-25).
*Check:* CT-1 assert the reported commitment over each combination; CT-1 assert a
finalized-only source is never read at a lower commitment.

**INV-64 — Finality floor across sources.** [state]
The monotonic finalized floor is a property of the pipe, not of a source. A switch MUST
NOT lower it, and a source reporting a shallower or absent finalized head after a switch
MUST NOT un-finalize what was already committed.
*Why:* sources may disagree on finality depth; the shallowest must not win retroactively
(ADR-3).
*Check:* CT-1 oracle over a switch between sources with different finality depths.

**INV-65 — One read at a time.** [state]
A source list drives one read at a time. A second concurrent read MUST be refused rather
than interleaved, because the freshness state and the reported gauges describe the read
in flight. A read ends at once when its consumer ends it, also while it waits for a source that
does not answer, so the next read can start; from then on it changes no source's health, stay-away
or probation.
*Why:* two reads silently reinterpret each other's commitment and freshness.
*Check:* CT-1 second concurrent read rejected.

**INV-66 — Verdicts describe the read that asked.** [response]
A capability verdict is applied only to the read that requested it. A verdict arriving
after that read ended MUST NOT change any source's health.
*Why:* probes outlive their read; a verdict about a previous query — possibly at a
different commitment — would rule a source in or out for a query it was never asked
about.
*Check:* CT-1 probe resolved after the read completes; health unchanged.

**INV-67 — Evidence must be eligible.** [state]
A source that is `unhealthy` contributes no freshness evidence: its last known head MUST
NOT be treated as a fresher alternative, because it is not a source the pipe may switch
to.
*Why:* otherwise the pipe abandons a working source in favour of one selection will
refuse, and walks into an all-down gap.
*Check:* CT-4 standby poisoned by capability failure while holding a head above the
cursor; active source is retained.

**INV-68 — Withdrawn.** It guarded the custom strategy function, which was removed
(ADR-25 §1).

**INV-69 — Reported cause matches the trigger.** [response]
The cause recorded when a source is abandoned names what actually tripped: a freshness
verdict, or a classified transport or protocol failure. A cause MUST NOT be
attributed to a verdict that did not fire.
*Why:* the cause is both an operator-facing signal and an input to later decisions
(WP-63, ADR-25); a mislabel corrupts both.
*Check:* CT-4 assert the recorded cause for each abandonment path.

## Liveness (LIV-60…)

**LIV-60 — Handoff.** If the active source stops delivering while another eligible source
can serve the pipe's position, the pipe eventually reads that source.
*Precondition:* at least one other source is eligible and its head exceeds the pipe
position. *Bound:* `P-FB-MAX-STALENESS-MS` + one `P-FB-TICK-MS`. *Witness:* the active source
changes and delivery resumes.

**LIV-61 — Reclaim.** A preferred source that recovers and can serve the pipe's position
is eventually read again, without operator action.
*Precondition:* `preferPrimary` is eager; the source is `healthy`, not `behind`, not in
its stay-away (WP-72), and has not failed while read since the last batch that carried
blocks (WP-60).
*Bound:* one batch boundary after those have held for `P-FB-SWITCH-UP-PROBATION-MS` (WP-63). *Witness:* the active source index
decreases.

**LIV-62 — No permanent demotion.** A source abandoned for not progressing regains
eligibility for reclaim once it can serve the pipe's position. The rule that gates its
return MUST be satisfiable: being *level* with the pipe is sufficient, since a source can
never be ahead of a pipe that is following the chain tip through another source.
*Precondition:* the source's head reaches the pipe position. *Bound:* one head poll plus
one boundary. *Witness:* the source is read again.

**LIV-63 — Fresh start.** A source that begins to be read starts with a fresh stall
clock. Inherited unproductive wait MUST NOT make a newly promoted source stale before it
has had the chance to deliver anything.
*Precondition:* a source is selected. *Bound:* immediate. *Witness:* the reported
staleness is zero at the first boundary of that read.

**LIV-64 — All-down progress.** While no source is eligible the pipe keeps re-selecting
at `P-FB-ALLDOWN-POLL-MS` intervals; it either resumes when one recovers, or fails with an
all-sources-down error once `P-FB-ALLDOWN-TIMEOUT-MS` has elapsed. It does not block
silently forever unless configured to wait indefinitely. The time counts from the first
selection with no eligible source until a source delivers a batch: a source that comes back
from cooldown and fails again does not reset it.
*Precondition:* every source `unhealthy`. *Bound:* `P-FB-ALLDOWN-TIMEOUT-MS` when finite.
*Witness:* delivery resumes, or the read fails with the all-down error.

## Failure model (FM-60…)

| ID | Fault | Required response |
|---|---|---|
| FM-60 | Active source errors mid-stream (transport, protocol, decode) | Classify, mark unhealthy with cause, re-select, resume at the same position (WP-60, INV-61) |
| FM-61 | Active source stops delivering (hangs, or answers without progress), or delivers slower than the pipe needs while it claims the tip | Stall path; hand off if a fresher eligible source exists, otherwise hold and report a chain stall (WP-64, LIV-60). Pace check, then stay-away (WP-71, WP-72) |
| FM-62 | Active source's head falls behind the other sources' heads | `lagging` verdict once the pipe has read what the source claims; stock strategy fails over (WP-63). A pipe behind only because of a slow consumer keeps the source |
| FM-63 | Standby reachable but cannot serve the query | Capability failure keeps it out of `healthy`, so it is never switched *up* to; it remains selectable as a last resort (DEF-64, WP-67) |
| FM-64 | Standby head poll hangs | Time-boxed; counts as a liveness failure; MUST NOT delay the active source's next batch (WP-66) |
| FM-65 | Every source unhealthy | All-down handling (LIV-64) |
| FM-66 | A source signals a fork | Propagate unchanged (INV-62) |
| FM-67 | Strategy throws, aborts, or returns an invalid index | End the read with that error (INV-68) |
| FM-68 | Sources disagree on commitment | Permitted; the list reports itself hot (INV-63) |
| FM-69 | Consumer forces a commitment the source would not choose | Raising is honoured for every source; lowering is ignored (INV-63) |

## Observability (OB-60…)

**OB-60 — Active source.** Which source is being read, per source and per pipe.

**OB-61 — Per-source health.** Each source's health, and for an unhealthy source the
cause as bounded labels: which check failed, a coarse reason, and a status or protocol
code where one exists. The unbounded detail — endpoint, request, message — is a log
field, never a metric label.

**OB-62 — Switch count.** Cumulative switches, per pipe.

**OB-63 — Lag.** Delivery lag: blocks the last delivered block is behind the best head the
other sources claim. A slow consumer is part of it. It MUST
be *absent* — not zero — whenever it cannot be computed: before the pipe has a position to
measure from, when no reference is available, and while no source is being read. Zero
means "level with the chain", which is a different claim from "unknown".

**OB-64 — Staleness.** The active source's current unproductive wait (DEF-69).

**OB-65 — Chain stall.** Set while the active source is stale and no eligible source is
ahead of the pipe — the state where switching cannot help.

**OB-67 — Source lag and heights.** The source lag: the best head another eligible source
claims, minus the higher of the active source's claimed head and the last block it delivered on
the read, either one alone when only one is known. It is read from cached heads and MUST be absent
when either side is unknown. Per source,
the highest block it delivered on the read and the head it claimed at its last poll; a source
with an unknown height has no series.

**OB-68 — Pace.** The last judged window of WP-71 while the pipe is behind, also after a switch:
the source judged, the verdict (the source keeps up, the consumer is the bottleneck, a slowdown is
allowed, no better source, failed over), the shortfall, and the rates it used (the source while
waited on, the chain, the consumer, what the source needed). It is absent while the pipe keeps within `P-FB-MAX-LAG-BLOCKS`. Each
judgement is logged with the same rates.

**OB-69 — Refusals.** Per source, the data requests it refused in a row: HTTP 401, 403 or 429,
or JSON-RPC -32005 or -32601, from a read or a capability probe. A head request is not counted,
another failure neither counts nor ends the run, and a delivered batch sets it to zero. When it
reaches `P-FB-REFUSAL-WARN-AFTER`, the source is logged once, at warning level: such a source
needs its key, plan or node fixed, and a switch cannot fix it.

**OB-66 — Switch log.** Every transition to `unhealthy` is logged once, at warning level,
with the source name and the bounded cause fields, through the pipe's own logger so that
a pipe configured silent stays silent. Credentials MUST be redacted from every field.

Every metric above carries the pipe identity, so several pipes sharing one metrics
surface remain individually observable.

## Related decisions

- [ADR-25 — multi-source fallback](decisions/ADR-25-multi-source-fallback.md)
