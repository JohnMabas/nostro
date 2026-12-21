/**
 * Second-source confirmation of a movement (#182).
 *
 * A payment at or above a configured limit settles only after a second,
 * independent Horizon reports the same movement. The library takes a
 * `MovementConfirmer`; the Horizon one re-reads the movement's operation from
 * the other server and runs it through the same `normalizeEffects`, then
 * compares account, direction, asset, amount, memo, sender, hash and ledger.
 *
 * Nothing here signs anything, holds a database transaction open across a
 * request, or trusts one server's word for a payment large enough to matter.
 */
import type { Json, Movement } from '../model/index.js'
import { contractAsset, parseAsset } from '../money/index.js'
import { isValidContractAddress } from '../strkey.js'
import type { Store } from '../store/index.js'
import { claimableOrigin } from '../sources/horizon/claimables.js'
import type { HorizonClient } from '../sources/horizon/client.js'
import { HorizonError } from '../sources/horizon/client.js'
import { normalizeEffects } from '../sources/horizon/normalize.js'
import type { HorizonEffect, HorizonOperation } from '../sources/horizon/records.js'

export type ConfirmationStatus = 'confirmed' | 'different' | 'absent' | 'unavailable'

export interface ConfirmationResult {
  readonly status: ConfirmationStatus
  /** The confirming Horizon's host name, recorded with the result. */
  readonly horizon: string
  readonly checkedAt: Date
  /** Why the movement was not confirmed, when it was not. */
  readonly evidence: Json | null
}

export interface MovementConfirmer {
  /** The host name of the Horizon this confirmer reads. */
  readonly horizon: string
  confirm(movement: Movement): Promise<ConfirmationResult>
}

/** One `--confirm-above <asset>=<amount>` rule. */
export interface ConfirmAboveRule {
  readonly asset: string
  readonly amount: string
}

/**
 * Parse repeatable `<asset>=<amount>` limits. `native` (or `xlm`) names the
 * native asset; anything else is a canonical asset id (`CODE:ISSUER`,
 * `contract:C...`, or bare `C...`). An asset without a limit never needs confirmation.
 */
export function parseConfirmAbove(specs: readonly string[]): readonly ConfirmAboveRule[] {
  return specs.map((spec) => {
    const at = spec.lastIndexOf('=')
    if (at <= 0) {
      throw new Error(`--confirm-above must be <asset>=<amount>, not ${JSON.stringify(spec)}.`)
    }
    const rawAsset = spec.slice(0, at).trim()
    const amount = spec.slice(at + 1).trim()
    if (rawAsset === '' || amount === '' || !/^\d+(\.\d+)?$/.test(amount)) {
      throw new Error(`--confirm-above must be <asset>=<amount>, not ${JSON.stringify(spec)}.`)
    }
    let asset: string
    if (rawAsset.toLowerCase() === 'xlm' || rawAsset === 'native') {
      asset = 'native'
    } else if (isValidContractAddress(rawAsset)) {
      asset = contractAsset(rawAsset)
    } else {
      asset = parseAsset(rawAsset)
    }
    return { asset, amount }
  })
}

/** Whether a movement meets one of the confirmation rules. */
export function needsConfirmation(movement: Movement, rules: readonly ConfirmAboveRule[]): boolean {
  if (movement.direction !== 'credit') return false
  const asset = movement.amount.asset
  const rule = rules.find((r) => r.asset === asset)
  if (rule === undefined) return false
  // Compare the decimal magnitudes without going through a float: pad both to
  // the movement's decimals, which the registry fixed at ingest.
  const scaled = (value: string, decimals: number): bigint => {
    const [whole = '0', fraction = ''] = value.split('.')
    const padded = fraction.padEnd(decimals, '0')
    return BigInt(whole + padded)
  }
  const ruleFrac = rule.amount.split('.')[1] ?? ''
  if (ruleFrac.length > movement.amount.decimals) {
    const extra = ruleFrac.length - movement.amount.decimals
    const threshold = scaled(rule.amount, ruleFrac.length)
    const movScaled = movement.amount.raw * (10n ** BigInt(extra))
    return movScaled >= threshold
  }
  const threshold = scaled(rule.amount, movement.amount.decimals)
  return movement.amount.raw >= threshold
}

function factsOf(movement: Pick<Movement, 'account' | 'direction' | 'kind' | 'amount' | 'counterparty' | 'memo' | 'ledger' | 'txHash' | 'operationId' | 'occurredAt'>): Json {
  return {
    account: movement.account,
    direction: movement.direction,
    kind: movement.kind,
    asset: movement.amount.asset,
    amount: movement.amount.toString(),
    counterparty: movement.counterparty,
    memo: movement.memo === null ? null : { type: movement.memo.type, value: String(movement.memo.value) },
    ledger: movement.ledger,
    txHash: movement.txHash,
    operationId: movement.operationId,
    occurredAt: movement.occurredAt.toISOString(),
  }
}

/**
 * Confirm movements against a second Horizon.
 *
 * - `confirmed`: the second Horizon returns the exact same movement facts.
 * - `different`: the second Horizon has the operation/effect, with different facts.
 * - `absent`: the second Horizon returns 404 or omits the effect.
 * - `unavailable`: transport failures, timeouts, 5xx, 429, or missing operationId.
 */
export class HorizonMovementConfirmer implements MovementConfirmer {
  readonly horizon: string
  private readonly client: HorizonClient
  private readonly network: string

  constructor(options: { readonly client: HorizonClient; readonly network: string }) {
    this.client = options.client
    this.network = options.network
    this.horizon = new URL(this.client.url('/')).host
  }

  async confirm(movement: Movement): Promise<ConfirmationResult> {
    const checkedAt = new Date()
    const base = { horizon: this.horizon, checkedAt }
    const operationId = movement.operationId
    if (operationId === null) {
      return { status: 'unavailable', ...base, evidence: { reason: 'the movement names no operation to re-read' } }
    }
    try {
      const [effects, operations] = await Promise.all([
        this.readEffects(operationId),
        this.readOperation(operationId),
      ])
      const normalised = normalizeEffects(
        effects,
        new Map(operations.map((op) => [op.id, op])),
        {
          tenantId: movement.tenantId,
          network: this.network,
          source: `confirm:${this.horizon}`,
          account: movement.account,
        },
      )
      const twin = normalised.find((m) => m.externalId === movement.externalId) ?? null
      if (twin === null) {
        return { status: 'absent', ...base, evidence: { reason: `the second Horizon lists no movement ${movement.externalId}` } }
      }
      let twinCounterparty = twin.counterparty ?? null
      const balanceId = twin.origin?.balanceId ?? null
      if (balanceId !== null && twinCounterparty === null) {
        try {
          const origin = await claimableOrigin(this.client, balanceId)
          twinCounterparty = origin?.creator ?? null
        } catch {
          // Best-effort enrichment if claim origin was pruned.
        }
      }
      const same =
        twin.account === movement.account &&
        twin.direction === movement.direction &&
        twin.kind === movement.kind &&
        twin.amount.asset === movement.amount.asset &&
        twin.amount.decimals === movement.amount.decimals &&
        twin.amount.raw === movement.amount.raw &&
        twinCounterparty === movement.counterparty &&
        (twin.memo?.type ?? null) === (movement.memo?.type ?? null) &&
        String(twin.memo?.value ?? '') === String(movement.memo?.value ?? '') &&
        (twin.txHash ?? null) === movement.txHash &&
        twin.ledger === movement.ledger
      if (same) return { status: 'confirmed', ...base, evidence: null }
      return {
        status: 'different',
        ...base,
        evidence: {
          recorded: factsOf(movement),
          secondHorizon: factsOf({
            ...movement,
            ...twin,
            counterparty: twinCounterparty,
            amount: twin.amount,
            memo: twin.memo ?? null,
          }),
        },
      }
    } catch (err) {
      if (err instanceof HorizonError && err.status === 404) {
        return { status: 'absent', ...base, evidence: { reason: `the second Horizon has no operation ${operationId}` } }
      }
      const reason = err instanceof Error ? err.message : String(err)
      return { status: 'unavailable', ...base, evidence: { reason } }
    }
  }

  private async readEffects(operationId: string): Promise<readonly HorizonEffect[]> {
    const page = await this.client.page<HorizonEffect>(`/operations/${operationId}/effects`, { limit: 200 })
    return page.records
  }

  private async readOperation(operationId: string): Promise<readonly HorizonOperation[]> {
    const op = await this.client.get<HorizonOperation>(`/operations/${operationId}`, { join: 'transactions' })
    return [op]
  }
}

/** The network passphrase a Horizon server reports at `GET /`. */
export async function horizonPassphrase(client: HorizonClient): Promise<string> {
  const root = await client.get<{ network_passphrase?: string; networkPassphrase?: string }>('/')
  const passphrase = root.network_passphrase ?? root.networkPassphrase
  if (typeof passphrase !== 'string' || passphrase === '') {
    throw new Error(`${new URL(client.url('/')).host} does not report a network passphrase.`)
  }
  return passphrase
}

/** How long a movement may stay unconfirmed before it becomes an exception. */
export const CONFIRMATION_DEADLINE_MS = 15 * 60 * 1000

/** Inputs to one confirmation sweep (#182). */
export interface ConfirmPendingOptions {
  readonly store: Store
  readonly confirmer: MovementConfirmer
  readonly tenantId: string
  /** Confirm only movements on this network, when supplied. */
  readonly network?: string
  readonly rules: readonly ConfirmAboveRule[]
  /** Page size when scanning pending movements. Default 100. */
  readonly limit?: number
  readonly now?: () => Date
}

/** What one confirmation sweep did. */
export interface ConfirmPendingReport {
  readonly attempted: number
  readonly confirmed: number
  readonly different: number
  readonly absent: number
  readonly unavailable: number
  /** Movements that opened a SOURCE_GAP_DETECTED exception. */
  readonly exceptions: number
}

/**
 * Confirm every pending credit that meets one of the rules.
 * Nothing is signed and no transaction is held open across a Horizon read;
 * the row per movement records the outcome.
 *
 * - `different` opens `SOURCE_GAP_DETECTED` at once, with both versions as evidence.
 * - `absent` or `unavailable` is retried each round; after 15 minutes it opens
 *   `SOURCE_GAP_DETECTED` with that reason.
 * - Unconfirmed movements remain `pending` (never settled, posted, or sent as
 *   `movement.decided`) until confirmed or applied/ignored by a person.
 */
export async function confirmPendingMovements(options: ConfirmPendingOptions): Promise<ConfirmPendingReport> {
  const { store, confirmer, tenantId, rules } = options
  const now = options.now ?? (() => new Date())
  const pageSize = options.limit ?? 100
  const report = { attempted: 0, confirmed: 0, different: 0, absent: 0, unavailable: 0, exceptions: 0 }

  for (let afterSeq: number | undefined; ; ) {
    const page = await store.listMovements({
      tenantId,
      disposition: 'pending',
      limit: pageSize,
      ...(afterSeq === undefined ? {} : { afterSeq }),
    })
    if (page.length === 0) break

    for (const movement of page) {
      if (movement.network !== (options.network ?? movement.network)) continue
      if (!needsConfirmation(movement, rules)) continue
      const existing = await store.getMovementConfirmation(tenantId, movement.id)
      if (existing !== null && (existing.status === 'confirmed' || existing.status === 'different')) continue

      const result = await confirmer.confirm(movement)
      report.attempted += 1
      report[result.status] += 1

      const overdue =
        (result.status === 'absent' || result.status === 'unavailable') &&
        existing !== null &&
        now().getTime() - existing.firstAttemptAt.getTime() >= CONFIRMATION_DEADLINE_MS
      const shouldOpenException = result.status === 'different' || overdue

      const opened = await store.transaction(async (tx) => {
        await tx.recordMovementConfirmation({
          tenantId,
          movementId: movement.id,
          status: result.status,
          horizon: result.horizon,
          checkedAt: result.checkedAt,
          evidence: result.evidence,
        })
        if (!shouldOpenException) return false
        const alreadyOpen = (
          await tx.listExceptions({ tenantId, movementId: movement.id, code: 'SOURCE_GAP_DETECTED', status: 'open' })
        ).length > 0
        if (alreadyOpen) return false
        const detail =
          result.status === 'different'
            ? `movement ${movement.externalId} disagrees with confirming Horizon ${result.horizon}.`
            : `movement ${movement.externalId} stayed ${result.status} on ${result.horizon} for ` +
              `${Math.round(CONFIRMATION_DEADLINE_MS / 60000)} minutes.`
        await tx.openException({
          tenantId,
          code: 'SOURCE_GAP_DETECTED',
          movementId: movement.id,
          account: movement.account,
          amount: movement.amount,
          detail,
          evidence: result.evidence ?? { reason: result.status },
        })
        return true
      })
      if (opened) report.exceptions += 1
    }

    if (page.length < pageSize) break
    afterSeq = page[page.length - 1]!.seq
  }
  return report
}

/** Refuse a confirming Horizon that shares a host, or disagrees on the passphrase. */
export async function assertIndependentHorizons(
  primary: HorizonClient,
  confirm: HorizonClient,
): Promise<void> {
  const primaryHost = new URL(primary.url('/')).host
  const confirmHost = new URL(confirm.url('/')).host
  if (primaryHost === confirmHost) {
    throw new Error(`--confirm-horizon must be a different Horizon, not ${confirmHost} itself.`)
  }
  const [a, b] = await Promise.all([horizonPassphrase(primary), horizonPassphrase(confirm)])
  if (a !== b) {
    throw new Error(
      `the confirming Horizon (${confirmHost}) is on network passphrase ${JSON.stringify(b)}, ` +
        `not the primary's ${JSON.stringify(a)}.`,
    )
  }
}
