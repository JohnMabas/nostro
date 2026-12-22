/**
 * The matching engine: `(movement, candidates, options) → Decision`.
 *
 * Pure and deterministic. No I/O, no clock, no randomness, so the same inputs
 * always give the same decision, every decision can be replayed from a
 * fixture, and the reasons behind it are recorded as evidence.
 *
 * 1. Fees and clawbacks are never matched: they are posted by kind.
 * 2. Every strategy scores every candidate. Within a signal family only the
 *    strongest signal counts; across families scores combine as
 *    `1 − Π(1 − sᵢ)`, so independent evidence corroborates.
 * 3. A match needs the best score ≥ `threshold` (0.70) and a lead of at least
 *    `margin` (0.15) over the runner-up. Anything less goes to a person as
 *    AMBIGUOUS_MATCH, with every candidate's signals as evidence.
 * 4. A confident match can still be refused: wrong asset (including a
 *    lookalike issuer), paid after the expectation expired, or nothing left
 *    owing on it (a duplicate).
 * 5. Otherwise allocate `min(amount, remaining)`; any residual is an
 *    overpayment, which needs a person.
 */
import type { ExceptionCode, Json, Movement } from '../model/index.js'
import type { Money } from '../money/index.js'
import { isSameCodeDifferentIssuer } from '../money/index.js'
import { normalizeReference } from './reference.js'
import { DEFAULT_STRATEGIES } from './strategies/index.js'
import type { Candidate, MatchStrategy, Signal, SignalFamily } from './types.js'

export interface DecideOptions {
  readonly strategies?: readonly MatchStrategy[]
  /** Minimum combined score to match. Default 0.70. */
  readonly threshold?: number
  /** Minimum lead over the runner-up. Default 0.15. */
  readonly margin?: number
}

export interface AllocationDecision {
  readonly expectationId: string
  readonly amount: Money
}

export type Decision =
  | {
      readonly outcome: 'allocate'
      /** Allocations to apply, in order. */
      readonly allocations: readonly AllocationDecision[]
      /** Back-compat: first allocation's expectation. */
      readonly expectationId: string
      /** Back-compat: first allocation's amount. */
      readonly amount: Money
      /** What the movement paid beyond what was owed; `null` if nothing. */
      readonly residual: Money | null
      readonly identifier: boolean
      readonly strategy: string
      readonly score: number
      readonly evidence: Json
      readonly memoSource?: 'origin' | 'claim' | null
    }
  | {
      readonly outcome: 'exception'
      readonly code: ExceptionCode
      readonly expectationId: string | null
      readonly amount: Money | null
      readonly detail: string
      readonly evidence: Json
      readonly memoSource?: 'origin' | 'claim' | null
    }
  | { readonly outcome: 'ignore'; readonly reason: string }

interface Scored {
  readonly candidate: Candidate
  readonly signals: readonly Signal[]
  readonly score: number
}

/** Strongest signal per family, combined across families. */
export function combine(signals: readonly Signal[]): number {
  const best = new Map<SignalFamily, number>()
  for (const s of signals) best.set(s.family, Math.max(best.get(s.family) ?? 0, s.score))
  return 1 - [...best.values()].reduce((miss, s) => miss * (1 - s), 1)
}

const round = (n: number) => Math.round(n * 10_000) / 10_000

function describe(s: Scored): Json {
  return {
    expectationId: s.candidate.expectation.id,
    reference: s.candidate.expectation.reference,
    score: round(s.score),
    remaining: s.candidate.remaining.toString(),
    asset: s.candidate.remaining.asset,
    signals: s.signals.map((x) => ({ strategy: x.strategy, score: x.score, reason: x.reason })),
  }
}

/** Order by score, then oldest expectation first, then id: fully deterministic. */
function rank(a: Scored, b: Scored): number {
  if (b.score !== a.score) return b.score - a.score
  const at = a.candidate.expectation.createdAt.getTime() - b.candidate.expectation.createdAt.getTime()
  if (at !== 0) return at
  return a.candidate.expectation.id < b.candidate.expectation.id ? -1 : 1
}

function unmatchedCode(movement: Movement, candidates: readonly Candidate[], considered = candidates.length): ExceptionCode {
  if (movement.direction === 'debit') return 'UNEXPECTED_DEBIT'
  if (movement.enrichment === 'missing') return 'ENRICHMENT_MISSING'
  if (movement.memo === null && movement.muxedId === null) {
    return considered > 0 ? 'MEMO_MISSING' : 'UNEXPECTED_CREDIT'
  }
  // A memo is present but cannot be used for matching:
  // - return memos are for refunds (#15 in roadmap)
  // - a text memo that normalises to empty (e.g. just "#" or "INV") has no
  //   usable content; there is nothing to match against
  // A hash memo is matched by `memo_hash`, so one that matches nothing is
  // simply unmatched.
  if (movement.memo?.type === 'return') return 'MEMO_MALFORMED'
  if (movement.memo?.type === 'text' && normalizeReference(movement.memo.value) === '') return 'MEMO_MALFORMED'
  return 'UNMATCHED_NO_CANDIDATE'
}

const EXACT_IDENTIFIER_STRATEGIES = new Set([
  'muxed_id',
  'memo_id',
  'memo_hash',
  'memo_text',
  'memo_cross_type',
])
const WEAK_MEMO_STRATEGIES = new Set([
  'memo_contained',
  'memo_near_miss',
  'memo_truncated',
])

export function decide(
  movement: Movement,
  candidates: readonly Candidate[],
  options: DecideOptions = {},
  considered?: number,
): Decision {
  // When a claimed claimable balance carries an origin memo from a different
  // creator (#179), try the origin memo first, then the claim's memo. If the
  // creator claimed its own balance back, ignore the origin memo.
  const origin = movement.origin ?? null
  if (origin !== null) {
    const canUseOriginMemo = origin.memo !== null && origin.creator !== movement.account
    if (canUseOriginMemo) {
      const strategies = options.strategies ?? DEFAULT_STRATEGIES
      const viaOrigin = decideSingleMemo({ ...movement, memo: origin.memo }, candidates, options)
      if (viaOrigin.outcome === 'allocate') {
        return { ...viaOrigin, memoSource: 'origin' }
      }
      if (viaOrigin.outcome === 'ignore') return viaOrigin
      const originHasIdentifierMatch = candidates.some((c) =>
        strategies.some((s) => s.family === 'identifier' && (s.evaluate({ ...movement, memo: origin.memo }, c, candidates) ?? null) !== null),
      )
      if (originHasIdentifierMatch || movement.memo === null) {
        return { ...viaOrigin, memoSource: 'origin' }
      }
      const viaClaim = decideSingleMemo(movement, candidates, options, considered)
      return viaClaim.outcome === 'ignore' ? viaClaim : { ...viaClaim, memoSource: 'claim' }
    }
    const viaClaim = decideSingleMemo(movement, candidates, options, considered)
    return viaClaim.outcome === 'ignore'
      ? viaClaim
      : { ...viaClaim, memoSource: movement.memo === null ? null : 'claim' }
  }
  return decideSingleMemo(movement, candidates, options, considered)
}

function decideSingleMemo(
  movement: Movement,
  candidates: readonly Candidate[],
  options: DecideOptions = {},
  considered?: number,
): Decision {
  const strategies = options.strategies ?? DEFAULT_STRATEGIES
  const threshold = options.threshold ?? 0.7
  const margin = options.margin ?? 0.15
  const totalConsidered = considered ?? candidates.length

  if (movement.kind === 'fee') {
    return { outcome: 'ignore', reason: 'network fee: posted to expense, never matched' }
  }
  if (movement.kind === 'clawback') {
    return { outcome: 'ignore', reason: 'clawback: posted to its own account, never matched' }
  }

  const rawSignals = candidates.map((candidate) => ({
    candidate,
    signals: strategies.flatMap((s) => s.evaluate(movement, candidate, candidates) ?? []),
  }))
  const anyExactIdentifier = rawSignals.some((entry) =>
    entry.signals.some((s) => EXACT_IDENTIFIER_STRATEGIES.has(s.strategy)),
  )

  const scored = rawSignals
    .map(({ candidate, signals }): Scored => {
      const hasExact = signals.some((s) => EXACT_IDENTIFIER_STRATEGIES.has(s.strategy))
      const effectiveSignals =
        anyExactIdentifier && !hasExact
          ? signals.filter((s) => !WEAK_MEMO_STRATEGIES.has(s.strategy))
          : signals
      return { candidate, signals: effectiveSignals, score: combine(effectiveSignals) }
    })
    .filter((s) => s.score > 0)
    .sort(rank)
  const evidence: Json = { candidates: scored.slice(0, 10).map(describe) }

  const [first, second] = scored
  let top = first
  if (top === undefined) {
    const code = unmatchedCode(movement, candidates, totalConsidered)
    return {
      outcome: 'exception',
      code,
      expectationId: null,
      amount: movement.amount,
      detail: `No expectation matches this ${movement.direction} of ${movement.amount.toString()}.`,
      evidence: { candidates: [], considered: totalConsidered },
    }
  }

  let lead = second === undefined ? top.score : top.score - second.score
  const scheduleId = top.candidate.expectation.scheduleId
  if (scheduleId && second && lead < margin && top.score >= threshold) {
    const best = top.score
    const tied = scored.filter(row => best - row.score < margin)
    if (tied.every(({ candidate: { expectation: e } }) => e.scheduleId === scheduleId && e.schedulePeriod)) {
      const unpaid = tied.filter(row => !row.candidate.remaining.isZero())
      unpaid.sort((a, b) => a.candidate.expectation.schedulePeriod!.localeCompare(b.candidate.expectation.schedulePeriod!))
      if (!unpaid.length) {
        return { outcome: 'exception', code: 'DUPLICATE_PAYMENT', expectationId: top.candidate.expectation.id,
          amount: movement.amount, detail: 'All matching subscription periods are settled.', evidence }
      }
      top = unpaid[0]!
      lead = margin
    }
  }
  const strongest = [...top.signals].sort((a, b) => b.score - a.score)[0]
  if (top.score < threshold) {
    // A truncated memo is a strong hint, not an identifier. Name the likely
    // expectation when it stands alone, but leave a genuine tie ambiguous.
    if (strongest?.strategy === 'memo_truncated' && lead >= margin) {
      return {
        outcome: 'exception',
        code: 'MEMO_TRUNCATED',
        expectationId: top.candidate.expectation.id,
        amount: movement.amount,
        detail: `Memo looks cut at 28 bytes; it prefixes reference ${top.candidate.expectation.reference}.`,
        evidence,
      }
    }
  }
  if (top.score < threshold || lead < margin) {
    const why =
      top.score < threshold
        ? `the best candidate scored ${round(top.score)}, below the ${threshold} threshold`
        : `${top.candidate.expectation.reference} and ${second!.candidate.expectation.reference} ` +
          `scored within ${margin} of each other`
    return {
      outcome: 'exception',
      code: 'AMBIGUOUS_MATCH',
      expectationId: null,
      amount: movement.amount,
      detail: `Not confident enough to match: ${why}.`,
      evidence,
    }
  }

  const { expectation, remaining } = top.candidate
  const refuse = (code: ExceptionCode, detail: string): Decision => ({
    outcome: 'exception',
    code,
    expectationId: expectation.id,
    amount: movement.amount,
    detail,
    evidence,
  })

  if (expectation.status === 'cancelled') {
    return refuse(
      'UNMATCHED_NO_CANDIDATE',
      `Expectation ${expectation.reference} (${expectation.id}) was cancelled${expectation.cancelReason ? `: ${expectation.cancelReason}` : '.'}`,
    )
  }
  if (expectation.amount.asset !== movement.amount.asset || expectation.amount.decimals !== movement.amount.decimals) {
    const lookalike = isSameCodeDifferentIssuer(movement.amount.asset, expectation.amount.asset)
    const counterDetail =
      movement.counterAmount === null
        ? ''
        : ` (${movement.direction === 'credit' ? 'customer sent' : 'recipient received'} ${movement.counterAmount.toString()} ${movement.counterAmount.asset})`
    return refuse(
      'WRONG_ASSET',
      `Paid in ${movement.amount.asset}${counterDetail}, but ${expectation.reference} is owed in ${expectation.amount.asset}.` +
        (lookalike ? ' Same code, different issuer: a lookalike asset, not the one owed.' : ''),
    )
  }
  if (expectation.expiresAt !== null && movement.occurredAt.getTime() > expectation.expiresAt.getTime()) {
    return refuse(
      'LATE_BEYOND_WINDOW',
      `Paid ${movement.occurredAt.toISOString()}, after ${expectation.reference} expired ` +
        `${expectation.expiresAt.toISOString()}.`,
    )
  }
  if (remaining.isZero()) {
    return refuse('DUPLICATE_PAYMENT', `${expectation.reference} is already settled; this looks like a second payment.`)
  }

  const amount = movement.amount.compare(remaining) > 0 ? remaining : movement.amount
  const residual = movement.amount.subtract(amount)
  return {
    outcome: 'allocate',
    allocations: [{ expectationId: expectation.id, amount }],
    expectationId: expectation.id,
    amount,
    residual: residual.isZero() ? null : residual,
    identifier: top.signals.some(signal => signal.family === 'identifier'),
    strategy: strongest!.strategy,
    score: round(top.score),
    evidence,
  }
}
