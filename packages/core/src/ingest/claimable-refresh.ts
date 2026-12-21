/**
 * The waiting-balance step: read each watched account's claimable balances,
 * keep the table current, and announce the ones that could pay an open
 * invoice (#180).
 *
 * It runs after `sync()`, at most once every ten minutes per account (the
 * position is an ordinary cursor), and never touches movements, balances or
 * the journal: a waiting balance is not money in the account yet. Each new
 * balance costs one extra call to read its create operation, which is where
 * the payer's memo lives.
 */
import type { Store } from '../store/index.js'
import type { CursorKey } from '../model/index.js'
import type { AssetId } from '../money/index.js'
import type { ClaimableStatus, NewClaimableBalance } from '../model/index.js'
import { claimWindow } from '../sources/horizon/predicates.js'
import { claimableOrigin, listClaimables } from '../sources/horizon/claimables.js'
import type { HorizonClient } from '../sources/horizon/client.js'

export interface ClaimableRefreshOptions {
  readonly store: Store
  readonly tenantId: string
  readonly network: string
  readonly account: string
  readonly client: HorizonClient
  /** Called with each asset; when it returns true the balance is announced. */
  readonly announceFor?: (asset: AssetId) => boolean
  /** Reads at most this often per account. Default 10 minutes. */
  readonly minIntervalMs?: number
  readonly force?: boolean
  readonly now?: () => Date
}

export interface ClaimableRefreshReport {
  readonly account: string
  readonly skipped: boolean
  readonly waiting: number
  readonly announced: number
  readonly claimed: number
  readonly gone: number
  readonly error: Error | null
}

const SOURCE = 'claimable-balances'

const claimableCursorKey = (tenantId: string, network: string, account: string): CursorKey => ({
  tenantId,
  network,
  source: SOURCE,
  account,
})

/** Assets the account is actually owed, or has already moved: what a waiting balance could settle. */
export async function relevantAssets(
  store: Store,
  tenantId: string,
  account: string,
): Promise<ReadonlySet<AssetId>> {
  const out = new Set<AssetId>()
  const owed = await store.listExpectations({ tenantId, account, status: ['open', 'partially_paid'] })
  for (const e of owed) out.add(e.amount.asset)
  const limit = 1000
  for (let afterSeq: number | undefined; ; ) {
    const page = await store.listMovements({ tenantId, account, limit, ...(afterSeq === undefined ? {} : { afterSeq }) })
    for (const m of page) out.add(m.amount.asset)
    if (page.length < limit) break
    afterSeq = page[page.length - 1]!.seq
  }
  return out
}

/**
 * Bring the account's waiting balances up to date. Bounded: one listing pass
 * plus one create-operation read per balance Horizon still lists, all outside
 * any database transaction except the writes themselves.
 */
export async function refreshClaimableBalances(options: ClaimableRefreshOptions): Promise<ClaimableRefreshReport> {
  const { store, tenantId, network, account, client } = options
  const now = options.now ?? (() => new Date())
  const minIntervalMs = options.minIntervalMs ?? 10 * 60 * 1000
  const key = claimableCursorKey(tenantId, network, account)
  const base: Omit<ClaimableRefreshReport, 'skipped' | 'waiting' | 'announced' | 'claimed' | 'gone' | 'error'> = { account }

  const saved = await store.getCursor(key)
  const last = saved === null ? null : Number(saved)
  if (!options.force && last !== null && now().getTime() - last < minIntervalMs) {
    return { ...base, skipped: true, waiting: 0, announced: 0, claimed: 0, gone: 0, error: null }
  }

  try {
    const listed = await listClaimables(client, account)
    const present = new Set(listed.map((c) => c.balanceId))
    const relevant = await relevantAssets(store, tenantId, account)

    let waiting = 0
    let announced = 0
    for (const parsed of listed) {
      const existing = await store.getClaimableBalance(tenantId, network, parsed.balanceId)
      const origin = existing === null ? await claimableOrigin(client, parsed.balanceId) : null
      const window = claimWindow(parsed.claimants, account, parsed.createdAt)
      const record: NewClaimableBalance = {
        tenantId,
        network,
        account,
        balanceId: parsed.balanceId,
        asset: parsed.asset,
        amount: parsed.amount,
        creator: origin?.creator ?? parsed.creator,
        memo: origin?.memo ?? null,
        txHash: origin?.txHash ?? null,
        ledger: origin?.ledger ?? parsed.ledger,
        claimableFrom: window?.from ?? null,
        claimableUntil: window?.until ?? null,
        conditions: parsed.claimants as unknown as never,
        status: 'waiting',
      }
      const announce =
        relevant.has(parsed.asset) &&
        (options.announceFor === undefined ? true : options.announceFor(parsed.asset))
      const result = await store.transaction((tx) => tx.upsertClaimableBalance(record, { announce }))
      if (result.record.status === 'waiting') waiting += 1
      if (result.announced) announced += 1
    }

    // Balances that left the listing were claimed or taken back.
    const stored = await store.listClaimableBalances({ tenantId, network, account, status: ['waiting'] })
    let claimed = 0
    let gone = 0
    for (const row of stored) {
      if (present.has(row.balanceId)) continue
      const mover = await store.findMovementByOriginBalance(tenantId, network, row.balanceId)
      const status: ClaimableStatus = mover !== null ? 'claimed' : 'gone'
      if (status === 'claimed') claimed += 1
      else gone += 1
      await store.transaction((tx) => tx.setClaimableBalanceStatus(tenantId, network, row.balanceId, status))
    }

    await store.transaction((tx) => tx.setCursor(key, String(now().getTime())))
    return { ...base, skipped: false, waiting, announced, claimed, gone, error: null }
  } catch (err) {
    return { ...base, skipped: false, waiting: 0, announced: 0, claimed: 0, gone: 0, error: err instanceof Error ? err : new Error(String(err)) }
  }
}
