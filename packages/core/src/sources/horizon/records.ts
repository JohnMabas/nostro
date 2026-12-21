/**
 * The subset of Horizon's JSON that nostro reads.
 *
 * Field names follow `protocols/horizon` in stellar/go-stellar-sdk and were
 * checked against live responses (see `fixtures/horizon/`). Everything is
 * optional beyond what every record carries, because which fields appear
 * depends on the effect or operation type.
 */

export interface HorizonAssetAmount {
  /** Canonical form supported by parseAsset(). */
  readonly asset: string
  readonly amount: string
}

export interface HorizonEffect {
  readonly id: string
  /** `<operation id>-<order>`, e.g. `278309109072396289-1`. */
  readonly paging_token: string
  readonly account: string
  readonly account_muxed?: string
  /** uint64 as a decimal string, present when the affected address was an `M...`. */
  readonly account_muxed_id?: string
  readonly type: string
  readonly created_at: string
  // account_credited / account_debited / claimable_balance_claimed
  readonly asset?: string
  readonly asset_type?: string
  readonly asset_code?: string
  readonly asset_issuer?: string
  readonly amount?: string
  // claimable_balance_claimant: the balance the credit settled
  readonly balance_id?: string
  // account_created
  readonly starting_balance?: string
  // trade (from the perspective of `account`)
  readonly seller?: string
  readonly sold_amount?: string
  readonly sold_asset_type?: string
  readonly sold_asset_code?: string
  readonly sold_asset_issuer?: string
  readonly bought_amount?: string
  readonly bought_asset_type?: string
  readonly bought_asset_code?: string
  readonly bought_asset_issuer?: string
  // liquidity_pool_trade (from the perspective of the *pool*)
  readonly sold?: HorizonAssetAmount
  readonly bought?: HorizonAssetAmount
  // liquidity_pool_deposited / liquidity_pool_withdrew
  readonly reserves_deposited?: readonly HorizonAssetAmount[]
  readonly reserves_received?: readonly HorizonAssetAmount[]
  readonly liquidity_pool_id?: string
  readonly shares_received?: string
  readonly shares_redeemed?: string
  readonly shares_revoked?: string
  readonly liquidity_pool?: { readonly id: string }
}

export interface HorizonTransaction {
  readonly hash: string
  readonly paging_token: string
  readonly ledger: number
  readonly created_at: string
  readonly successful: boolean
  readonly source_account: string
  /** Who paid the fee: the outer source for a fee-bump, else the source account. */
  readonly fee_account: string
  readonly fee_account_muxed_id?: string
  /** Stroops, as a decimal string. */
  readonly fee_charged: string | number
  readonly memo_type: 'none' | 'text' | 'id' | 'hash' | 'return'
  /** Text as decoded; id as a decimal string; hash and return as base64. */
  readonly memo?: string
}

export interface HorizonBalanceChange {
  readonly asset_type: string
  readonly asset_code?: string
  readonly asset_issuer?: string
  readonly type: 'transfer' | 'mint' | 'burn' | 'clawback'
  readonly from?: string
  readonly to?: string
  readonly amount: string
  readonly destination_muxed_id?: string
}

export interface HorizonOperation {
  readonly id: string
  readonly paging_token: string
  readonly type: string
  readonly source_account: string
  readonly transaction_hash: string
  /** Present with `join=transactions`. */
  readonly transaction?: HorizonTransaction
  // payment, path payments, clawback
  readonly from?: string
  readonly to?: string
  // claim_claimable_balance: the balance claimed
  readonly balance_id?: string
  // create_claimable_balance / claim_claimable_balance: the balance's sponsor, its payer
  readonly sponsor?: string
  readonly asset_type?: string
  readonly asset_code?: string
  readonly asset_issuer?: string
  readonly amount?: string
  readonly source_asset_type?: string
  readonly source_asset_code?: string
  readonly source_asset_issuer?: string
  readonly source_amount?: string
  // create_account
  readonly funder?: string
  // create_account, account_merge
  readonly account?: string
  readonly into?: string
  // invoke_host_function
  readonly asset_balance_changes?: readonly HorizonBalanceChange[] | null
}

/** One line of an account's `balances`. */
export interface HorizonBalance {
  /** Seven decimal places, e.g. `9936.9163730`. */
  readonly balance: string
  /** `native`, `credit_alphanum4`, `credit_alphanum12` or `liquidity_pool_shares`. */
  readonly asset_type: string
  readonly asset_code?: string
  readonly asset_issuer?: string
  /** The ledger the trustline last changed in. Absent on the native line, which lives on the account itself. */
  readonly last_modified_ledger?: number
  readonly liquidity_pool_id?: string
  readonly selling_liabilities?: string
  readonly buying_liabilities?: string
  readonly is_authorized?: boolean
  readonly is_authorized_to_maintain_liabilities?: boolean
  readonly sponsor?: string
}

/** `GET /accounts/{id}` or one record of `GET /accounts?sponsor=...`. */
export interface HorizonAccount {
  readonly id: string
  readonly paging_token?: string
  /** The ledger the account entry, and so its native balance, last changed in. */
  readonly last_modified_ledger: number
  readonly subentry_count?: number
  readonly num_sponsoring?: number
  readonly num_sponsored?: number
  readonly sponsor?: string
  readonly balances: readonly HorizonBalance[]
}

/** One record from `GET /ledgers`. */
export interface HorizonLedgerRecord {
  readonly id: string
  readonly paging_token: string
  readonly sequence: number
  readonly base_reserve_in_stroops?: number
  readonly base_fee_in_stroops?: number
}

/** One record from `GET /assets`. */
export interface HorizonAssetRecord {
  readonly asset_type: string
  readonly asset_code: string
  readonly asset_issuer: string
  readonly balances?: {
    readonly authorized?: string
    readonly authorized_to_maintain_liabilities?: string
    readonly unauthorized?: string
  }
  readonly claimable_balances_amount?: string
  readonly liquidity_pools_amount?: string
  readonly contracts_amount?: string
  readonly paging_token: string
}

/** The operation id (a TOID) an effect belongs to. */
export function operationIdOf(effect: Pick<HorizonEffect, 'paging_token'>): string {
  const dash = effect.paging_token.indexOf('-')
  return dash === -1 ? effect.paging_token : effect.paging_token.slice(0, dash)
}

/** The ledger a TOID falls in: the top 32 of its 64 bits. */
export function ledgerOfToid(toid: string): number {
  return Number(BigInt(toid) >> 32n)
}

export function cursorAfterLedger(ledger: number): string {
  if (!Number.isSafeInteger(ledger) || ledger < 1) {
    throw new RangeError('ledger must be a positive integer')
  }
  return ((BigInt(ledger) << 32n) | 0xffffffffn).toString()
}
