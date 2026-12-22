/**
 * The ingest loop: pull from a source, record, advance the cursor.
 *
 * `sync()` is bounded. It reads at most `maxBatches` batches per account and
 * returns a report, so it can run inside a route handler, a queue job or a
 * Lambda. Call it again (on a timer, or when a stream nudges you) to continue.
 *
 * Each batch is pulled *outside* a database transaction, so no transaction is
 * held open across network I/O. The write then re-reads the cursor and only
 * commits if it is unchanged since the pull: a compare-and-set that keeps two
 * workers from both advancing the same stream. Combined with the dedupe key
 * on movements, that makes ingest effectively-once.
 */
import type { CursorKey, Json, Movement, NewMovement } from '../model/index.js'
import type { MovementConflict, Store } from '../store/index.js'
import type { MovementSource } from './source.js'
import { sourceRecordDigest } from './source-records.js'
import { PAYMENT_REQUEST_NETWORK_PASSPHRASES } from '../matching/payment-request.js'

export interface SyncOptions {
  readonly store: Store
  readonly source: MovementSource
  readonly tenantId: string
  readonly accounts: readonly string[]
  /** Records per pull. Default 200 (Horizon's maximum page size). */
  readonly batchSize?: number
  /** Pulls per account per call. Default 10. */
  readonly maxBatches?: number
  /** Abort the sync between pulls; the current batch finishes first. */
  readonly signal?: AbortSignal
  /** Persist raw Horizon inputs with the movements they produced. Off by default. */
  readonly sourceRecords?: boolean
}

export interface AccountSyncReport {
  readonly account: string
  readonly batches: number
  readonly inserted: number
  readonly duplicates: number
  /** Re-deliveries that disagreed with recorded facts; each opened a SOURCE_GAP_DETECTED exception. */
  readonly conflicts: number
  /** Retention gaps found; each opened a SOURCE_GAP_DETECTED exception. */
  readonly gaps: number
  /** The cursor after this sync. */
  readonly cursor: string | null
  readonly caughtUp: boolean
  /** Another writer advanced the cursor mid-batch; this batch was discarded. */
  readonly contended: boolean
  readonly error: Error | null
  /**
   * Set when the stream stopped before a recent operation the source could
   * not find yet (#168). The next round reads it again; this is not an error.
   */
  readonly waiting?: { readonly operationId: string; readonly ledger: number }
}

export interface SyncReport {
  readonly accounts: readonly AccountSyncReport[]
  readonly inserted: number
  readonly duplicates: number
  readonly conflicts: number
  readonly gaps: number
  readonly errors: readonly { readonly account: string; readonly error: Error }[]
}

export class CursorContendedError extends Error {
  public readonly code = 'CURSOR_CONTENDED'
  constructor(key: CursorKey) {
    super(`The cursor for ${key.account} on ${key.network}/${key.source} moved during the batch.`)
    this.name = 'CursorContendedError'
  }
}

export async function sync(options: SyncOptions): Promise<SyncReport> {
  const batchSize = options.batchSize ?? 200
  const maxBatches = options.maxBatches ?? 10
  const reports: AccountSyncReport[] = []
  await checkNetwork(options.store, options.source)
  for (const account of options.accounts) {
    reports.push(await syncAccount(options, account, batchSize, maxBatches))
  }
  return {
    accounts: reports,
    inserted: reports.reduce((n, r) => n + r.inserted, 0),
    duplicates: reports.reduce((n, r) => n + r.duplicates, 0),
    conflicts: reports.reduce((n, r) => n + r.conflicts, 0),
    gaps: reports.reduce((n, r) => n + r.gaps, 0),
    errors: reports.flatMap((r) => (r.error === null ? [] : [{ account: r.account, error: r.error }])),
  }
}

async function syncAccount(
  { store, source, tenantId, signal, sourceRecords: keepSourceRecords }: SyncOptions,
  account: string,
  batchSize: number,
  maxBatches: number,
): Promise<AccountSyncReport> {
  const key: CursorKey = { tenantId, network: source.network, source: source.name, account }

  let batches = 0
  let inserted = 0
  let duplicates = 0
  let conflicts = 0
  let gaps = 0
  let caughtUp = false
  let contended = false
  let error: Error | null = null
  let waiting: { readonly operationId: string; readonly ledger: number } | null = null
  let cursor = await store.getCursor(key)

  try {
    while (batches < maxBatches && !caughtUp) {
      if (signal?.aborted === true) break
      const from = cursor
      const pulled = await source.pull({ tenantId, account, cursor: from, limit: batchSize, ...(keepSourceRecords === true ? { includeSourceRecords: true } : {}) })
      for (const m of pulled.movements) assertBelongs(m, key)
      batches += 1

      const result = await store.transaction(async (tx) => {
        if ((await tx.getCursor(key)) !== from) throw new CursorContendedError(key)
        const written = await tx.insertMovements(pulled.movements)
        if (keepSourceRecords === true && pulled.movementSourceRecords !== undefined) {
          const movements = [...written.inserted, ...written.duplicates, ...written.conflicts.map((c) => c.existing)]
          const ids = new Map(movements.map((movement) => [movement.externalId, movement.id]))
          const linked = pulled.movementSourceRecords.flatMap((record) => record.movementExternalIds.flatMap((externalId) => {
            const movementId = ids.get(externalId)
            if (movementId === undefined) return []
            const row = { tenantId, network: source.network, kind: record.kind, id: record.id,
              digest: sourceRecordDigest(record.json), json: record.json, firstSeenAt: new Date(), movementId }
            return [row]
          }))
          if (linked.length > 0) await tx.insertMovementSourceRecords(linked)
        }
        for (const conflict of written.conflicts) {
          await tx.openException({
            tenantId,
            code: 'SOURCE_GAP_DETECTED',
            movementId: conflict.existing.id,
            account,
            detail:
              `${source.name} re-delivered ${conflict.existing.externalId} with different facts; ` +
              `the recorded movement was left unchanged.`,
            evidence: conflictEvidence(conflict),
          })
        }
        let gapOpened = false
        if (pulled.gap !== undefined) {
          gapOpened = true
          await tx.openException({
            tenantId,
            code: 'SOURCE_GAP_DETECTED',
            account,
            detail:
              `${source.name} ${pulled.gap.reason}: Horizon keeps history from ledger ` +
              `${pulled.gap.elderLedger}, but the read needed ` +
              `${pulled.gap.cursorLedger === undefined ? 'the start of the account' : `ledger ${pulled.gap.cursorLedger}`}; ` +
              `records before the window were lost.`,
            evidence: {
              reason: pulled.gap.reason,
              source: source.name,
              ...(pulled.gap.cursorLedger === undefined ? {} : { cursorLedger: pulled.gap.cursorLedger }),
              firstLedger: pulled.gap.firstLedger,
              elderLedger: pulled.gap.elderLedger,
            },
          })
        }
        // Types the source does not know (#169): one open exception per account
        // and type, written with the cursor so a restart cannot lose it.
        const unknown = new Map((pulled.unknownTypes ?? []).map((u) => [`${u.reason}\u0000${u.type}`, u]))
        if (unknown.size > 0) {
          const open = await tx.listExceptions({ tenantId, code: 'SOURCE_GAP_DETECTED', status: 'open' })
          for (const e of open) {
            const evidence = e.evidence as { reason?: unknown; type?: unknown } | null
            if (e.account === account && typeof evidence?.reason === 'string' && typeof evidence.type === 'string') {
              unknown.delete(`${evidence.reason}\u0000${evidence.type}`)
            }
          }
          for (const u of unknown.values()) {
            const what = u.reason === 'unknown_effect' ? 'effect' : 'operation'
            await tx.openException({
              tenantId,
              code: 'SOURCE_GAP_DETECTED',
              account,
              detail:
                `${source.name} returned ${what} type "${u.type}", which nostro does not know. ` +
                (u.reason === 'unknown_effect'
                  ? 'No movement was recorded for it; check whether it moved value.'
                  : 'Its movements were recorded as plain transfers with no counterparty.'),
              evidence: { reason: u.reason, type: u.type, source: source.name, operationId: u.operationId, record: u.record },
            })
            gapOpened = true
          }
        }
        if (pulled.cursor !== null && pulled.cursor !== from) await tx.setCursor(key, pulled.cursor)
        return { ...written, gapOpened }
      })

      inserted += result.inserted.length
      duplicates += result.duplicates.length
      conflicts += result.conflicts.length
      if (result.gapOpened) gaps += 1
      cursor = pulled.cursor
      caughtUp = pulled.caughtUp
      if (pulled.waiting !== undefined) {
        waiting = pulled.waiting
        break
      }
    }
  } catch (err) {
    if (err instanceof CursorContendedError) contended = true
    else error = err instanceof Error ? err : new Error(String(err))
  }

  return { account, batches, inserted, duplicates, conflicts, gaps, cursor, caughtUp, contended, error, ...(waiting === null ? {} : { waiting }) }
}

/** The source serves a different chain than the one this database knows under its label (#167). */
export class NetworkChangedError extends Error {
  public readonly code = 'NETWORK_CHANGED'
  constructor(
    public readonly network: string,
    public readonly expected: string,
    public readonly actual: string,
  ) {
    super(
      `Network "${network}" is pinned to "${expected}", but the server answers for "${actual}". ` +
        `Nothing was written. If this is the wrong server, fix its URL; if the network was reset, ` +
        `start a new database or a new tenant, because the stored records belong to the old chain.`,
    )
    this.name = 'NetworkChangedError'
  }
}

/**
 * Check, before a round reads anything, that the source serves the chain this
 * database knows under the label, and pin the label on first use. Sources that
 * cannot identify their chain, or cannot be reached, are not checked.
 */
export async function checkNetwork(store: Store, source: MovementSource): Promise<void> {
  // A server that cannot be reached is not a different chain: the pulls report
  // that failure per account, as before.
  const identity = await source.networkIdentity?.().catch(() => null) ?? null
  if (identity === null) return
  const pinned = await store.getNetwork(source.network)
  // public and testnet must have their known passphrases; other labels keep the first one seen.
  const known: Readonly<Record<string, string>> = PAYMENT_REQUEST_NETWORK_PASSPHRASES
  const expected = Object.hasOwn(known, source.network) ? known[source.network] : pinned?.passphrase
  if (identity.passphrase === '') {
    if (expected !== undefined) {
      throw new NetworkChangedError(source.network, expected, identity.passphrase)
    }
    return
  }
  if (expected !== undefined && expected !== identity.passphrase) {
    throw new NetworkChangedError(source.network, expected, identity.passphrase)
  }
  if (pinned === null) {
    await store.transaction((tx) => tx.pinNetwork({ label: source.network, passphrase: identity.passphrase }))
  }
}

/** A source must only return movements for the stream it was asked about. */
function assertBelongs(m: NewMovement, key: CursorKey): void {
  if (
    m.tenantId !== key.tenantId ||
    m.account !== key.account ||
    m.network !== key.network ||
    m.source !== key.source
  ) {
    throw new Error(
      `Source ${key.source} returned movement ${m.externalId} for ` +
        `${m.tenantId}/${m.network}/${m.source}/${m.account}, outside the requested stream.`,
    )
  }
}

function facts(m: Movement | NewMovement): Json {
  return {
    account: m.account,
    direction: m.direction,
    kind: m.kind,
    amount: m.amount.toString(),
    asset: m.amount.asset,
    counterparty: m.counterparty ?? null,
    muxedId: m.muxedId == null ? null : m.muxedId.toString(),
    memo: m.memo == null ? null : { type: m.memo.type, value: String(m.memo.value) },
    ledger: m.ledger,
    txHash: m.txHash ?? null,
    operationId: m.operationId ?? null,
    occurredAt: m.occurredAt.toISOString(),
    enrichment: m.enrichment ?? 'complete',
  }
}

function conflictEvidence(conflict: MovementConflict): Json {
  return { recorded: facts(conflict.existing), redelivered: facts(conflict.incoming) }
}
