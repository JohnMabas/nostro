/**
 * Horizon as a `MovementSource`: one for effects, one for fees.
 *
 * Fees are not effects (ADR 0006), so they come from a second feed with its
 * own cursor. Run both sources for every watched account, or the balance
 * invariant will be short by every fee the account paid.
 */
import type { MovementSource, NetworkIdentity, PullRequest, PullResult, SourceGap, PulledSourceRecord } from '../../ingest/index.js'
import type { NewMovement } from '../../model/index.js'
import type { HorizonClient, Page } from './client.js'
import { HorizonError } from './client.js'
import type { NormalizeContext } from './normalize.js'
import { normalizeEffects, normalizeFee, unknownHorizonTypes } from './normalize.js'
import { claimableOrigin } from './claimables.js'
import type { HorizonEffect, HorizonOperation, HorizonTransaction } from './records.js'
import { ledgerOfToid, operationIdOf } from './records.js'

export interface HorizonSourceOptions {
  readonly client: HorizonClient
  /** Label stored on movements and cursors, e.g. `public` or `testnet`. */
  readonly network: string
  /**
   * Where an account with no cursor begins: all history Horizon still
   * retains, or only what happens from now on. Default `earliest`.
   */
  readonly start?: 'earliest' | 'latest'
}

export interface HorizonEffectsSourceOptions extends HorizonSourceOptions {
  /**
   * Operations to fetch one by one per pull, for effects the account's own
   * operations feed does not list (a maker whose offer was crossed is not a
   * participant in the taker's operation). When the budget runs out the
   * batch ends early and the next pull carries on. Default 50, minimum 1.
   */
  readonly lookupBudget?: number
  /** Most effect pages to read to finish one oversized operation. Default 50. */
  readonly maxPagesPerOperation?: number
  /**
   * How long an operation Horizon answers 404 for may be "not there yet"
   * rather than gone, measured from its effect's `created_at` (#168). A
   * younger one ends the batch before it and the next round reads it again;
   * an older one is recorded with `enrichment: 'missing'`. `0` records it
   * as missing at once. Default 5 minutes.
   */
  readonly enrichmentGraceMs?: number
  /** The clock for the grace period. Default `() => new Date()`. */
  readonly now?: () => Date
}

/** A cursor that reads from the start; used when an account has no history yet. */
const FROM_START = '0'

const VALUE_EFFECTS = new Set([
  'account_credited',
  'account_debited',
  'account_created',
  'claimable_balance_claimed',
  'trade',
  'liquidity_pool_trade',
  'liquidity_pool_deposited',
  'liquidity_pool_withdrew',
  'liquidity_pool_revoked',
])

const isNotFound = (err: unknown): boolean => err instanceof HorizonError && err.status === 404

/**
 * A ledger jump this large is worth confirming with GET /. Horizon keeps a
 * window from `history_elder_ledger`; a cursor just before it can produce a
 * first record only a few thousand ledgers on, so this guard stays small
 * enough to catch that case (the pubnet USDC check saw a 3,126-ledger jump).
 * Without any guard, a pull across an ordinary ledger boundary would make a
 * network call just to confirm nothing was lost.
 */
const LEDGER_JUMP = 1_000

/** The ledger a stored cursor is at, or null for the start sentinel. */
function cursorLedger(cursor: string | null): number | null {
  if (cursor === null || cursor === FROM_START) return null
  const toid = operationIdOf({ paging_token: cursor })
  return /^\d+$/.test(toid) ? ledgerOfToid(toid) : null
}

/**
 * Detect a retention gap. Uses `completeThrough` when available: a cursor
 * below `completeThrough` is not a gap even if stale. Falls back to the
 * old cursor-versus-elder check for streams from before this feature.
 */
async function retentionGap(
  client: HorizonClient,
  cursor: string | null,
  firstLedger: number,
  firstType: string | null,
  earliest: boolean,
  completeThrough?: number,
): Promise<SourceGap | null> {
  const from = cursorLedger(cursor)
  // If we have a watermark, a cursor below it is not a gap.
  if (completeThrough !== undefined && from !== null && from < completeThrough) {
    return null
  }
  const stale = from !== null && firstLedger - from > LEDGER_JUMP
  const firstSync = earliest && cursor === null && firstType !== 'account_created'
  if (!stale && !firstSync) return null

  const elder = (await client.root()).history_elder_ledger
  if (!Number.isFinite(elder) || elder <= 0) return null
  if (stale && from !== null && from < elder) {
    return { reason: 'stale_cursor', cursorLedger: from, firstLedger, elderLedger: elder }
  }
  if (firstSync && firstLedger > elder) {
    return { reason: 'first_sync', firstLedger, elderLedger: elder }
  }
  return null
}

/** A page, or an empty one if Horizon has never heard of the account. */
async function pageOrEmpty<T extends { paging_token: string }>(
  client: HorizonClient,
  path: string,
  query: Record<string, string | number | boolean | undefined>,
): Promise<Page<T>> {
  try {
    return await client.page<T>(path, query)
  } catch (err) {
    if (isNotFound(err)) return { records: [], lastCursor: null, latestLedger: null }
    throw err
  }
}

/** Return the inclusive end of the feed as observed now, or zero for a new account. */
async function latestCursor(
  client: HorizonClient,
  path: string,
  query: Record<string, string | number | boolean | undefined> = {},
): Promise<string> {
  const newest = await pageOrEmpty(client, path, { ...query, order: 'desc', limit: 1 })
  return newest.lastCursor ?? FROM_START
}

export interface HorizonPullRequest extends PullRequest {
  /** Include the normaliser inputs in this pull for inspection or replay. */
  readonly includeSourceRecords?: boolean
}

export interface HorizonEffectsPullResult extends PullResult {
  readonly sourceRecords?: {
    readonly effects: readonly HorizonEffect[]
    readonly operations: readonly HorizonOperation[]
  }
}

export interface HorizonFeesPullResult extends PullResult {
  readonly sourceRecords?: { readonly transactions: readonly HorizonTransaction[] }
}

function withoutLinks(value: unknown): import('../../model/index.js').Json {
  if (Array.isArray(value)) return value.map(withoutLinks)
  if (value !== null && typeof value === 'object') {
    const out: Record<string, import('../../model/index.js').Json> = {}
    for (const [key, child] of Object.entries(value)) if (key !== '_links') out[key] = withoutLinks(child)
    return out
  }
  return value as import('../../model/index.js').Json
}

export class HorizonEffectsSource implements MovementSource {
  readonly name = 'horizon'
  readonly network: string
  private readonly client: HorizonClient
  private readonly start: 'earliest' | 'latest'
  private readonly lookupBudget: number
  private readonly maxPagesPerOperation: number
  private readonly enrichmentGraceMs: number
  private readonly now: () => Date

  constructor(options: HorizonEffectsSourceOptions) {
    this.client = options.client
    this.network = options.network
    this.start = options.start ?? 'earliest'
    this.lookupBudget = Math.max(1, options.lookupBudget ?? 50)
    this.maxPagesPerOperation = options.maxPagesPerOperation ?? 50
    this.enrichmentGraceMs = Math.max(0, options.enrichmentGraceMs ?? 5 * 60 * 1000)
    this.now = options.now ?? (() => new Date())
  }

  /** Capture the effects position to pass as the exclusive cursor on a later live pull. */
  latestCursor(account: string): Promise<string> {
    return latestCursor(this.client, `/accounts/${account}/effects`)
  }

  async historyWindow(): Promise<{ elderLedger: number; latestLedger: number }> {
    const root = await this.client.root()
    return { elderLedger: root.history_elder_ledger, latestLedger: root.history_latest_ledger }
  }

  async networkIdentity(): Promise<NetworkIdentity | null> {
    const root = await this.client.root()
    return typeof root.network_passphrase === 'string' ? { passphrase: root.network_passphrase } : null
  }

  async pull({ tenantId, account, cursor, limit, includeSourceRecords }: HorizonPullRequest): Promise<HorizonEffectsPullResult> {
    const path = `/accounts/${account}/effects`
    const from = cursor ?? (this.start === 'latest' ? await this.latestCursor(account) : FROM_START)
    const page = await pageOrEmpty<HorizonEffect>(this.client, path, { order: 'asc', limit, cursor: from })
    if (page.records.length === 0) {
      return {
        movements: [], cursor: from, caughtUp: true,
        ...(includeSourceRecords ? { sourceRecords: { effects: [], operations: [] } } : {}),
      }
    }

    const first = page.records[0]!
    const gap = await retentionGap(
      this.client,
      cursor,
      ledgerOfToid(operationIdOf(first)),
      first.type,
      this.start === 'earliest',
    )

    let caughtUp = page.records.length < limit
    let records = caughtUp ? [...page.records] : await this.wholeOperations(path, page.records, limit)

    const { operations, stopAt, waiting, remainingBudget } = await this.enrich(account, records)
    if (stopAt !== null) {
      records = records.filter((r) => BigInt(operationIdOf(r)) < stopAt)
      if (includeSourceRecords) {
        // Enrichment can prefetch listed operations beyond the first missing lookup.
        for (const id of operations.keys()) if (BigInt(id) >= stopAt) operations.delete(id)
      }
      caughtUp = false
    }

    // A full page whose records are all kept proves every record of the account
    // up to the ledger before its last record has been read (#166). This costs
    // no extra request; a short page gives no watermark.
    const completeThrough = page.records.length === limit && stopAt === null && records.length > 0
      ? ledgerOfToid(operationIdOf(records[records.length - 1]!)) - 1
      : undefined
    if (records.length === 0) {
      // The first operation is still on its way: hold the stream where it was.
      return {
        movements: [], cursor: from, caughtUp: false,
        ...(includeSourceRecords ? { movementSourceRecords: [], sourceRecords: { effects: [], operations: [] } } : {}),
        ...(gap === null ? {} : { gap }),
        ...(waiting === null ? {} : { waiting }),
      }
    }

    const ctx: NormalizeContext = { tenantId, network: this.network, source: this.name, account }
    const enriched = await withClaimOrigins(this.client, normalizeEffects(records, operations, ctx), remainingBudget)
    if (enriched.stopAt !== null) {
      records = records.filter((r) => BigInt(operationIdOf(r)) < enriched.stopAt!)
      if (includeSourceRecords) {
        for (const id of operations.keys()) if (BigInt(id) >= enriched.stopAt!) operations.delete(id)
      }
      caughtUp = false
    }
    const movements = enriched.movements
    const unknown = unknownHorizonTypes(records, operations, ctx)
    const sourceRecords: PulledSourceRecord[] = includeSourceRecords ? [
      ...records.map((record) => ({ kind: 'effect' as const, id: record.id, json: withoutLinks(record),
        movementExternalIds: movements.filter((m) => m.externalId === record.id || m.externalId.startsWith(`${record.id}:`)).map((m) => m.externalId) })),
      ...[...operations.values()].map((record) => ({ kind: 'operation' as const, id: record.id, json: withoutLinks(record),
        movementExternalIds: movements.filter((m) => m.operationId === record.id).map((m) => m.externalId) })),
    ] : []
    return {
      movements,
      ...(includeSourceRecords ? { movementSourceRecords: sourceRecords } : {}),
      ...(includeSourceRecords ? { sourceRecords: { effects: records, operations: [...operations.values()] } } : {}),
      cursor: records[records.length - 1]!.paging_token,
      caughtUp,
      ...(completeThrough === undefined ? {} : { completeThrough }),
      ...(gap === null ? {} : { gap }),
      ...(waiting === null ? {} : { waiting }),
      ...(unknown.length === 0 ? {} : {
        unknownTypes: unknown.map((u) => ({ reason: u.reason, type: u.type, operationId: u.operationId, record: withoutLinks(u.record) })),
      }),
    }
  }

  /**
   * Cut a full page on an operation boundary, so the normaliser sees every
   * effect the account has in each operation. Drops a trailing partial
   * operation (the next pull re-reads it); if the page is all one operation,
   * reads on until that operation ends.
   */
  private async wholeOperations(
    path: string,
    records: readonly HorizonEffect[],
    limit: number,
  ): Promise<HorizonEffect[]> {
    const lastOp = operationIdOf(records[records.length - 1]!)
    let keep = records.length
    while (keep > 0 && operationIdOf(records[keep - 1]!) === lastOp) keep -= 1
    if (keep > 0) return records.slice(0, keep)

    const all = [...records]
    for (let pages = 0; pages < this.maxPagesPerOperation; pages++) {
      const next = await this.client.page<HorizonEffect>(path, {
        order: 'asc',
        limit,
        cursor: all[all.length - 1]!.paging_token,
      })
      const same = next.records.filter((r) => operationIdOf(r) === lastOp)
      all.push(...same)
      if (same.length < next.records.length || next.records.length < limit) return all
    }
    throw new Error(
      `Operation ${lastOp} has more than ${this.maxPagesPerOperation * limit} effects; ` +
        `raise maxPagesPerOperation to ingest it.`,
    )
  }

  /**
   * Fetch the joined operation for every operation that moved value. Reads
   * the account's operations feed over the range first, then looks up the
   * rest one by one. Returns `stopAt` when the lookup budget ran out first.
   * Also stops, with `waiting`, before a recent operation Horizon cannot find yet.
   */
  private async enrich(
    account: string,
    records: readonly HorizonEffect[],
  ): Promise<{ operations: Map<string, HorizonOperation>; stopAt: bigint | null; waiting: { operationId: string; ledger: number } | null; remainingBudget: number }> {
    const operations = new Map<string, HorizonOperation>()
    const needed = [...new Set(records.filter((r) => VALUE_EFFECTS.has(r.type)).map(operationIdOf))]
      .map(BigInt)
      .sort((a, b) => (a < b ? -1 : a > b ? 1 : 0))
    if (needed.length === 0) return { operations, stopAt: null, waiting: null, remainingBudget: this.lookupBudget }

    const wanted = new Set(needed.map(String))
    const last = needed[needed.length - 1]!
    let cursor = (needed[0]! - 1n).toString()
    for (let pages = 0; pages < 3; pages++) {
      const page = await pageOrEmpty<HorizonOperation>(this.client, `/accounts/${account}/operations`, {
        order: 'asc',
        limit: 200,
        cursor,
        join: 'transactions',
      })
      for (const op of page.records) if (wanted.has(op.id)) operations.set(op.id, op)
      if (page.lastCursor === null || page.records.length < 200 || BigInt(page.lastCursor) >= last) break
      cursor = page.lastCursor
    }

    let budget = this.lookupBudget
    for (const id of needed) {
      if (operations.has(String(id))) continue
      if (budget === 0) return { operations, stopAt: id, waiting: null, remainingBudget: 0 }
      budget -= 1
      try {
        operations.set(String(id), await this.client.get<HorizonOperation>(`/operations/${id}`, { join: 'transactions' }))
      } catch (err) {
        if (!isNotFound(err)) throw err
        // A 404 for a recent operation may mean this Horizon server has not read
        // its ledger yet (#168): end the batch before it and read it again next
        // round. Past the grace period it is gone, and the movement is recorded
        // with enrichment missing.
        const effect = records.find((r) => BigInt(operationIdOf(r)) === id)
        const age = effect === undefined ? Infinity : this.now().getTime() - new Date(effect.created_at).getTime()
        if (age < this.enrichmentGraceMs) {
          return { operations, stopAt: id, waiting: { operationId: String(id), ledger: ledgerOfToid(String(id)) }, remainingBudget: budget }
        }
      }
    }
    return { operations, stopAt: null, waiting: null, remainingBudget: budget }
  }
}

export class HorizonFeesSource implements MovementSource {
  readonly name = 'horizon-fees'
  readonly network: string
  private readonly client: HorizonClient
  private readonly start: 'earliest' | 'latest'

  constructor(options: HorizonSourceOptions) {
    this.client = options.client
    this.network = options.network
    this.start = options.start ?? 'earliest'
  }

  /** Include failed transactions when pinning the fee feed, just as a live pull does. */
  latestCursor(account: string): Promise<string> {
    return latestCursor(this.client, `/accounts/${account}/transactions`, { include_failed: true })
  }

  async historyWindow(): Promise<{ elderLedger: number; latestLedger: number }> {
    const root = await this.client.root()
    return { elderLedger: root.history_elder_ledger, latestLedger: root.history_latest_ledger }
  }

  async networkIdentity(): Promise<NetworkIdentity | null> {
    const root = await this.client.root()
    return typeof root.network_passphrase === 'string' ? { passphrase: root.network_passphrase } : null
  }

  async pull({ tenantId, account, cursor, limit, includeSourceRecords }: HorizonPullRequest): Promise<HorizonFeesPullResult> {
    const path = `/accounts/${account}/transactions`
    // Failed transactions still pay fees.
    const from = cursor ?? (this.start === 'latest' ? await this.latestCursor(account) : FROM_START)
    const page = await pageOrEmpty<HorizonTransaction>(this.client, path, {
      order: 'asc',
      limit,
      cursor: from,
      include_failed: true,
    })
    const first = page.records[0]
    const gap =
      first === undefined ? null : await retentionGap(this.client, cursor, first.ledger, null, false)
    const ctx: NormalizeContext = { tenantId, network: this.network, source: this.name, account }
    const movements = page.records.flatMap((tx) => normalizeFee(tx, ctx) ?? [])
    const sourceRecords: PulledSourceRecord[] = includeSourceRecords ? page.records.map((record) => ({
      kind: 'transaction', id: record.hash, json: withoutLinks(record),
      movementExternalIds: movements.filter((m) => m.txHash === record.hash).map((m) => m.externalId),
    })) : []
    return {
      movements,
      ...(includeSourceRecords ? { movementSourceRecords: sourceRecords } : {}),
      ...(includeSourceRecords ? { sourceRecords: { transactions: page.records } } : {}),
      cursor: page.lastCursor ?? from,
      caughtUp: page.records.length < limit,
      ...(gap === null ? {} : { gap }),
    }
  }
}
/**
 * Fill each claim movement's origin with the create side of its balance:
 * the payer, and the memo the payer wrote (#179). One read per claimed
 * balance, counted against `lookupBudget`, and none at all on pages without a claim.
 */
async function withClaimOrigins(
  client: HorizonClient,
  movements: readonly NewMovement[],
  lookupBudget: number,
): Promise<{ readonly movements: readonly NewMovement[]; readonly stopAt: bigint | null }> {
  const out: NewMovement[] = []
  let budget = lookupBudget
  const cache = new Map<string, Awaited<ReturnType<typeof claimableOrigin>>>()
  for (const movement of movements) {
    const balanceId = movement.origin?.balanceId ?? null
    if (balanceId === null) {
      out.push(movement)
      continue
    }
    let origin = cache.get(balanceId) ?? null
    if (!cache.has(balanceId)) {
      if (budget <= 0 && movement.operationId != null && /^\d+$/.test(movement.operationId)) {
        const stopAt = BigInt(movement.operationId)
        return {
          movements: out.filter((m) => m.operationId == null || !/^\d+$/.test(m.operationId) || BigInt(m.operationId) < stopAt),
          stopAt,
        }
      }
      if (budget > 0) budget -= 1
      try {
        origin = await claimableOrigin(client, balanceId)
      } catch {
        // A balance Horizon can no longer explain is recorded as-is; the claim
        // itself is already a complete ledger fact.
        origin = null
      }
      cache.set(balanceId, origin)
    }
    out.push({
      ...movement,
      origin: {
        balanceId,
        creator: origin?.creator ?? movement.origin?.creator ?? null,
        memo: origin?.memo ?? null,
        txHash: origin?.txHash ?? null,
        ledger: origin?.ledger ?? null,
      },
      counterparty: movement.counterparty ?? origin?.creator ?? null,
    })
  }
  return { movements: out, stopAt: null }
}
