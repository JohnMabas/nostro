/**
 * An in-process `Store` with no dependencies.
 *
 * It exists so the quickstart runs with no database and so the matching engine
 * can be tested with no I/O. It is not a toy, though: it enforces every
 * constraint in the `Store` contract and passes the same conformance suite as
 * the SQL stores.
 *
 * Transactions are serialised: each one runs against a private copy of the
 * committed state, which replaces the committed state only if the callback
 * resolves. That gives serializable isolation and all-or-nothing rollback.
 * Reads outside a transaction see committed state only.
 *
 * Each transaction copies the state's indexes, so cost grows with the number
 * of records. That is fine for tests, development and small deployments; use
 * a SQL store for anything long-lived.
 */
import type {
  AccountEntity,
  AccountEntityQuery,
  AccountOpening,
  Allocation,
  ClaimableBalance,
  ClaimableBalanceQuery,
  ClaimableStatus,
  CursorKey,
  DecisionRecord,
  MovementConfirmation,
  MovementOrigin,
  NewDecisionSnapshot,
  Entity,
  EntityQuery,
  Disposition,
  Direction,
  ExceptionRecord,
  Expectation,
  ExpectationChanges,
  InternalTransferLink,
  InternalTransferQuery,
  JournalEntry,
  Movement,
  NewAccountEntity,
  NewAccountOpening,
  NewAllocation,
  NewClaimableBalance,
  NewDiscoveryRule,
  NewEntity,
  NewInternalTransferLink,
  NewException,
  NewExpectation,
  NewMovementConfirmation,
  NewSchedule,
  NewTokenRegistration,
  TokenRegistration,
  NewJournalEntry,
  NewMovement,
  NewWalletLimit,
  MovementValuation,
  NewMovementValuation,
  ValuationQuery,
  OpeningBalance,
  DiscoveryRule,
  WalletLimit,
} from '../model/index.js'
import type { SourceRecord, MovementSourceRecord, NetworkPin } from './store.js'
import {
  assertValidConfirmationStatus,
  assertValidNewClaimableBalance,
  assertValidNewJournalEntry,
  assertValidNewAccountEntity,
  ValidationError,
  assertValidNewAccountOpening,
  assertValidNewDiscoveryRule,
  assertValidNewEntity,
  assertValidNewInternalTransferLink,
  assertValidNewAllocation,
  assertValidNewException,
  assertValidNewExpectation,
  assertValidNewMovement,
  assertValidNewToken,
  assertValidNewWalletLimit,
} from '../model/index.js'
import type {
  AccountOpeningQuery,
  ClaimableUpsertResult,
  DecisionQuery,
  MovementConfirmationQuery,
  RefundLink,
  RefundQuery,
  TokenQuery,
  ExportBatch,
  NewExportBatch,
  AllocationQuery,
  SumAllocationsQuery,
  ExceptionQuery,
  ExpectationQuery,
  WalletLimitQuery,

  InsertMovementsResult,
  JournalQuery,
  JournalPeriod,
  JournalPeriodAction,
  MovementConflict,
  MovementQuery,
  Resolution,
  StoreReader,
  StoreTx,
} from './store.js'
import {
  amendExpectationRecord,
  checkAllocation,
  reversalInputs,
  checkCancel,
  closeExpiry,
  checkCursorValue,
  checkDisposition,
  checkJournalEntry,
  checkJournalPeriodClose,
  checkJournalPeriodReopen,
  checkResolution,
  fingerprintedAmount,
  issueMuxedId,
  pickFingerprintSuffix,
  storedMemo,
  sameFacts,
} from './rules.js'
import { Money } from '../money/index.js'
import type { AssetId } from '../money/index.js'
import { refundParts, refundCoverage } from './refunds.js'
import { postAccrual } from './accrual.js'
import { ConstraintError, NotFoundError, TransactionClosedError, movementOrder } from './store.js'
import type {
  ApiKeyRow,
  ApiWriteAuditEntry,
  ApiWriteQuery,
  ApiWriteRow,
  NewApiKeyRow,
  NewApiWriteRow,
  SyncStateRow,
  WatchedAccountRow,
} from './store.js'
import { EventHistoryPrunedError, eventCursorKey } from './events.js'
import type { EventQuery, NewOutboxEvent, OutboxEvent, PruneEventsResult } from './events.js'
import type { Schedule, ScheduleQuery } from '../model/index.js'
import type {
  DeliveryAttempt,
  DeliveryAttemptQuery,
  NewDeliveryAttempt,
  Rewind,
  RewindInput,
  RewindQuery,
} from './delivery.js'
import { DELIVERY_ATTEMPT_LIMIT, DELIVERY_ATTEMPT_TTL_MS } from './delivery.js'
import { allocationReversed, claimableBalanceWaiting, exceptionChanged, expectationAmended, expectationChanged, expectationCreated, journalPosted, movementDecided, movementRecorded } from './events.js'
import { expectationReferenceKeys } from '../matching/reference.js'
import type { DumpRecord, LoadableStore } from './dump.js'
import { eventSeqMapper, isOutboxCursor, oldestFirst, verifyLoadedMovements } from './dump.js'
import type { RemoveTenantInput, TenantAdminStore, TenantRemovalRecord, TenantSummary } from './tenants.js'
import { assertNoRemovalBlockers, validateRemoveTenantInput } from './tenants.js'

export interface MemoryStoreOptions {
  /** Id generator. Defaults to `crypto.randomUUID()`; inject one for deterministic tests. */
  readonly ids?: () => string
  /** Clock for `createdAt` and friends. Defaults to `new Date()`. */
  readonly now?: () => Date
}

interface State {
  seq: number
  readonly entities: Map<string, Entity>
  readonly accountEntities: Map<string, AccountEntity>
  readonly internalTransferLinks: Map<string, InternalTransferLink>
  readonly accountOpenings: Map<string, AccountOpening>
  readonly movements: Map<string, Movement>
  readonly sourceRecords: Map<string, SourceRecord>
  readonly networks: Map<string, NetworkPin>
  readonly movementSourceRecords: Map<string, Set<string>>
  /** Dedupe key → movement id. */
  readonly movementKeys: Map<string, string>
  readonly expectations: Map<string, Expectation>
  readonly accrualModes: Set<string>
  readonly schedules: Map<string, Schedule>
  /** (tenant, reference) → expectation id. */
  readonly expectationRefs: Map<string, string>
  /** (tenant, normalised key) → expectation ids. A key can name several invoices. */
  readonly expectationKeys: Map<string, readonly string[]>
  /** (tenant, memo_type, memo_key) → expectation ids. Indexed exact memo lookup (#185). */
  readonly expectationMemos: Map<string, readonly string[]>
  readonly allocations: Map<string, Allocation>
  /** Keyed by (tenant, movement). One decision record per decided movement. */
  readonly decisions: Map<string, DecisionRecord>
  readonly exceptions: Map<string, ExceptionRecord>
  readonly cursors: Map<string, string>
  /** Keyed by id. The digest index is checked by scanning, which is fine at a tenant's key count. */
  readonly apiKeys: Map<string, ApiKeyRow>
  /** (tenant, account) → the watched account. */
  readonly watched: Map<string, WatchedAccountRow>
  /** (tenant, account) → ignored discovered accounts (#183). */
  readonly ignoredDiscovered: Map<string, Date>
  /** (tenant, sponsor) → discovery rule (#183). */
  readonly discoveryRules: Map<string, DiscoveryRule>
  /** (tenant, account, asset) → wallet limit (#181). */
  readonly walletLimits: Map<string, WalletLimit>
  /** (tenant, network, source, account) → sync state. */
  readonly syncState: Map<string, SyncStateRow>
  journalSeq: number
  readonly journal: Map<string, JournalEntry>
  eventSeq: number
  readonly events: Map<string, OutboxEvent>
  readonly eventPrunedThrough: Map<string, number>
  deliveryAttemptSeq: number
  readonly deliveryAttempts: Map<string, DeliveryAttempt>
  rewindSeq: number
  readonly rewinds: Map<string, Rewind>
  apiWriteSeq: number
  readonly apiWrites: ApiWriteRow[]
  /** Movement id → its entry ids in posting order. Arrays are replaced, never pushed to. */
  readonly journalByMovement: Map<string, readonly string[]>
  readonly refunds: Map<string, RefundLink>
  readonly valuations: Map<string, MovementValuation>
  /** (network, asset) → the registered token (#178). */
  readonly tokens: Map<string, TokenRegistration>
  claimableSeq: number
  /** (tenant, network, balanceId) → the waiting balance (#180). */
  readonly claimables: Map<string, ClaimableBalance>
  /** (tenant, movementId) → what a second Horizon said (#182). */
  readonly confirmations: Map<string, MovementConfirmation>
  periodActions: readonly {
    readonly tenantId: string
    readonly action: 'close' | 'reopen'
    readonly through: Date | null
    readonly note: string | null
    readonly reason: string | null
    readonly acceptedOpen: string | null
    readonly blockerCounts: Readonly<Record<string, number>>
    readonly at: Date
  }[]
  /** Issue #246: (tenant, consumer) → retry state */
  readonly webhookRetryStates: Map<string, import('./store.js').WebhookRetryState>
  /** Issue #246: id → parked event */
  readonly parkedEvents: Map<string, import('./store.js').ParkedEvent>
  /** Issue #249: (tenant, fingerprint) → idempotency key */
  readonly idempotencyKeys: Map<string, import('./store.js').IdempotencyKey>
}

function emptyState(): State {
  return {
    seq: 0,
    entities: new Map(),
    accountEntities: new Map(),
    internalTransferLinks: new Map(),
    accountOpenings: new Map(),
    movements: new Map(),
    sourceRecords: new Map(),
    networks: new Map(),
    movementSourceRecords: new Map(),
    movementKeys: new Map(),
    expectations: new Map(),
    accrualModes: new Set(),
    schedules: new Map(),
    expectationRefs: new Map(),
    expectationKeys: new Map(),
    expectationMemos: new Map(),
    allocations: new Map(),
    decisions: new Map(),
    exceptions: new Map(),
    cursors: new Map(),
    apiKeys: new Map(),
    watched: new Map(),
    ignoredDiscovered: new Map(),
    discoveryRules: new Map(),
    walletLimits: new Map(),
    syncState: new Map(),
    journalSeq: 0,
    journal: new Map(),
    journalByMovement: new Map(),
    eventSeq: 0,
    events: new Map(),
    eventPrunedThrough: new Map(),
    deliveryAttemptSeq: 0,
    deliveryAttempts: new Map(),
    rewindSeq: 0,
    rewinds: new Map(),
    apiWriteSeq: 0,
    apiWrites: [],
    periodActions: [],
    refunds: new Map(),
    valuations: new Map(),
    tokens: new Map(),
    claimableSeq: 0,
    claimables: new Map(),
    confirmations: new Map(),
    webhookRetryStates: new Map(),
    parkedEvents: new Map(),
    idempotencyKeys: new Map(),
  }
}

/** Records are frozen, so copying the indexes is a complete snapshot. */
function cloneState(s: State): State {
  return {
    seq: s.seq,
    entities: new Map(s.entities),
    accountEntities: new Map(s.accountEntities),
    internalTransferLinks: new Map(s.internalTransferLinks),
    accountOpenings: new Map(s.accountOpenings),
    movements: new Map(s.movements),
    sourceRecords: new Map(s.sourceRecords),
    networks: new Map(s.networks),
    movementSourceRecords: new Map([...s.movementSourceRecords].map(([k, v]) => [k, new Set(v)])),
    movementKeys: new Map(s.movementKeys),
    expectations: new Map(s.expectations),
    accrualModes: new Set(s.accrualModes),
    schedules: new Map(s.schedules),
    expectationRefs: new Map(s.expectationRefs),
    expectationKeys: new Map(s.expectationKeys),
    expectationMemos: new Map(s.expectationMemos),
    allocations: new Map(s.allocations),
    decisions: new Map(s.decisions),
    exceptions: new Map(s.exceptions),
    cursors: new Map(s.cursors),
    apiKeys: new Map(s.apiKeys),
    watched: new Map(s.watched),
    ignoredDiscovered: new Map(s.ignoredDiscovered),
    discoveryRules: new Map(s.discoveryRules),
    walletLimits: new Map(s.walletLimits),
    syncState: new Map(s.syncState),
    journalSeq: s.journalSeq,
    journal: new Map(s.journal),
    journalByMovement: new Map(s.journalByMovement),
    eventSeq: s.eventSeq,
    events: new Map(s.events),
    eventPrunedThrough: new Map(s.eventPrunedThrough),
    deliveryAttemptSeq: s.deliveryAttemptSeq,
    deliveryAttempts: new Map(s.deliveryAttempts),
    rewindSeq: s.rewindSeq,
    rewinds: new Map(s.rewinds),
    apiWriteSeq: s.apiWriteSeq,
    apiWrites: [...s.apiWrites],
    periodActions: [...s.periodActions],
    refunds: new Map(s.refunds),
    valuations: new Map(s.valuations),
    tokens: new Map(s.tokens),
    claimableSeq: s.claimableSeq,
    claimables: new Map(s.claimables),
    confirmations: new Map(s.confirmations),
    webhookRetryStates: new Map(s.webhookRetryStates),
    parkedEvents: new Map(s.parkedEvents),
    idempotencyKeys: new Map(s.idempotencyKeys),
  }
}

const key = (...parts: readonly string[]): string => JSON.stringify(parts)
const tokenKey = (t: Pick<TokenRegistration, 'network' | 'asset'>) => key(t.network, t.asset)
const claimableKey = (c: Pick<ClaimableBalance, 'tenantId' | 'network' | 'balanceId'>) =>
  key(c.tenantId, c.network, c.balanceId)
const confirmationKey = (tenantId: string, movementId: string) => key(tenantId, movementId)

function matchesAmountRange(
  value: Money,
  q: { readonly amount?: Money; readonly minAmount?: Money; readonly maxAmount?: Money },
): boolean {
  if (q.amount !== undefined) {
    if (value.asset !== q.amount.asset || value.decimals !== q.amount.decimals || value.raw !== q.amount.raw) return false
  }
  if (q.minAmount !== undefined) {
    if (value.asset !== q.minAmount.asset || value.decimals !== q.minAmount.decimals || value.raw < q.minAmount.raw) {
      return false
    }
  }
  if (q.maxAmount !== undefined) {
    if (value.asset !== q.maxAmount.asset || value.decimals !== q.maxAmount.decimals || value.raw > q.maxAmount.raw) {
      return false
    }
  }
  return true
}
const movementKey = (m: { tenantId: string; network: string; source: string; externalId: string }) =>
  key(m.tenantId, m.network, m.source, m.externalId)
const decisionKey = (tenantId: string, movementId: string) => key(tenantId, movementId)
const cursorKey = (k: CursorKey) => key(k.tenantId, k.network, k.source, k.account)
const openingKey = (o: Pick<AccountOpening, 'tenantId' | 'network' | 'account'>) =>
  key(o.tenantId, o.network, o.account)
const entityKey = (e: Pick<Entity, 'tenantId' | 'id'>) => key(e.tenantId, e.id)
const accountEntityKey = (a: Pick<AccountEntity, 'tenantId' | 'network' | 'account'>) =>
  key(a.tenantId, a.network, a.account)
const internalTransferKey = (l: Pick<InternalTransferLink, 'tenantId' | 'network' | 'txHash' | 'movementIds'>) =>
  key(l.tenantId, l.network, l.txHash, [...l.movementIds].sort().join(':'))
const copyDate = (d: Date): Date => new Date(d.getTime())

/** An origin as every store keeps it: frozen, its memo stored like any memo. */
function storedOrigin(origin: MovementOrigin | null): MovementOrigin | null {
  return origin === null
    ? null
    : Object.freeze({
        balanceId: origin.balanceId,
        creator: origin.creator,
        memo: origin.memo == null ? null : Object.freeze(storedMemo(origin.memo)),
        txHash: origin.txHash,
        ledger: origin.ledger,
      })
}
const copyOpeningBalance = (b: OpeningBalance): OpeningBalance => Object.freeze({ amount: b.amount, lastModifiedLedger: b.lastModifiedLedger })

const memoIndexKey = (tenantId: string, memo: { readonly type: string; readonly value: string | bigint }) =>
  key(tenantId, memo.type, String(memo.value))

const addReferenceKeys = (state: State, e: Expectation): void => {
  for (const normalized of expectationReferenceKeys(e.reference, e.memo)) {
    const indexKey = key(e.tenantId, normalized)
    const ids = state.expectationKeys.get(indexKey) ?? []
    if (!ids.includes(e.id)) state.expectationKeys.set(indexKey, [...ids, e.id])
  }
  if (e.memo !== null) {
    const mk = memoIndexKey(e.tenantId, e.memo)
    const ids = state.expectationMemos.get(mk) ?? []
    if (!ids.includes(e.id)) state.expectationMemos.set(mk, [...ids, e.id])
  }
}

const removeReferenceKeys = (state: State, e: Expectation): void => {
  for (const normalized of expectationReferenceKeys(e.reference, e.memo)) {
    const indexKey = key(e.tenantId, normalized)
    const ids = (state.expectationKeys.get(indexKey) ?? []).filter((id) => id !== e.id)
    if (ids.length === 0) state.expectationKeys.delete(indexKey)
    else state.expectationKeys.set(indexKey, ids)
  }
  if (e.memo !== null) {
    const mk = memoIndexKey(e.tenantId, e.memo)
    const ids = (state.expectationMemos.get(mk) ?? []).filter((id) => id !== e.id)
    if (ids.length === 0) state.expectationMemos.delete(mk)
    else state.expectationMemos.set(mk, ids)
  }
}

abstract class MemoryReader implements StoreReader {
  /** The state reads run against: committed state, or a transaction's draft. */
  protected abstract snapshot(): State

  protected check(): void {}

  async listRefundLinks(q: RefundQuery): Promise<RefundLink[]> {
    this.check()
    return [...this.snapshot().refunds.values()].filter(link => link.tenantId === q.tenantId &&
      (q.creditMovementId === undefined || link.creditMovementId === q.creditMovementId) &&
      (q.refundMovementId === undefined || link.refundMovementId === q.refundMovementId) &&
      (q.movementIds === undefined || q.movementIds.includes(link.creditMovementId) || q.movementIds.includes(link.refundMovementId)))
  }

  async accrualGetMode(tenantId: string): Promise<boolean> {
    this.check()
    return this.snapshot().accrualModes.has(tenantId)
  }

  async getMovement(tenantId: string, id: string): Promise<Movement | null> {
    this.check()
    const m = this.snapshot().movements.get(id)
    return m !== undefined && m.tenantId === tenantId ? m : null
  }

  async findMovementByOriginBalance(tenantId: string, network: string, balanceId: string): Promise<Movement | null> {
    this.check()
    let found: Movement | null = null
    for (const m of this.snapshot().movements.values()) {
      if (m.tenantId !== tenantId || m.network !== network) continue
      if (m.direction !== 'credit' || m.origin?.balanceId !== balanceId) continue
      if (found === null || m.seq < found.seq) found = m
    }
    return found
  }

  async getTokenRegistration(network: string, asset: AssetId): Promise<TokenRegistration | null> {
    this.check()
    return this.snapshot().tokens.get(tokenKey({ network, asset })) ?? null
  }

  async listTokenRegistrations(q: TokenQuery): Promise<TokenRegistration[]> {
    this.check()
    const out = [...this.snapshot().tokens.values()]
      .filter((t) => q.network === undefined || t.network === q.network)
      .sort((a, b) => (a.network < b.network ? -1 : a.network > b.network ? 1 : a.asset < b.asset ? -1 : 1))
    return q.limit === undefined ? out : out.slice(0, q.limit)
  }

  async getClaimableBalance(tenantId: string, network: string, balanceId: string): Promise<ClaimableBalance | null> {
    this.check()
    return (
      this.snapshot().claimables.get(claimableKey({ tenantId, network, balanceId })) ?? null
    )
  }

  async listClaimableBalances(q: ClaimableBalanceQuery): Promise<ClaimableBalance[]> {
    this.check()
    const out: ClaimableBalance[] = []
    for (const c of this.snapshot().claimables.values()) {
      if (c.tenantId !== q.tenantId) continue
      if (q.network !== undefined && c.network !== q.network) continue
      if (q.account !== undefined && c.account !== q.account) continue
      if (q.asset !== undefined && c.asset !== q.asset) continue
      if (q.status !== undefined && !q.status.includes(c.status)) continue
      if (q.afterSeq !== undefined && c.seq <= q.afterSeq) continue
      out.push(c)
    }
    out.sort((a, b) => a.seq - b.seq)
    return q.limit === undefined ? out : out.slice(0, q.limit)
  }

  async getMovementConfirmation(tenantId: string, movementId: string): Promise<MovementConfirmation | null> {
    this.check()
    return this.snapshot().confirmations.get(confirmationKey(tenantId, movementId)) ?? null
  }

  async listMovementConfirmations(q: MovementConfirmationQuery): Promise<MovementConfirmation[]> {
    this.check()
    if (q.movementIds?.length === 0) return []
    const movementIds = q.movementIds === undefined ? null : new Set(q.movementIds)
    const state = this.snapshot()
    const out: MovementConfirmation[] = []
    for (const c of state.confirmations.values()) {
      if (c.tenantId !== q.tenantId) continue
      if (movementIds !== null && !movementIds.has(c.movementId)) continue
      if (q.status !== undefined && !q.status.includes(c.status)) continue
      if (q.firstAttemptBefore !== undefined && c.firstAttemptAt.getTime() >= q.firstAttemptBefore.getTime()) continue
      if (q.network !== undefined) {
        const m = state.movements.get(c.movementId)
        if (m === undefined || m.network !== q.network) continue
      }
      out.push(c)
    }
    out.sort((a, b) => a.firstAttemptAt.getTime() - b.firstAttemptAt.getTime() || (a.movementId < b.movementId ? -1 : 1))
    return q.limit === undefined ? out : out.slice(0, q.limit)
  }

  async getNetwork(label: string): Promise<NetworkPin | null> {
    this.check()
    return this.snapshot().networks.get(label) ?? null
  }

  async listMovementSourceRecords(tenantId: string, movementId: string): Promise<SourceRecord[]> {
    this.check()
    const movement = this.snapshot().movements.get(movementId)
    if (movement === undefined || movement.tenantId !== tenantId) return []
    const ids = this.snapshot().movementSourceRecords.get(movementId) ?? new Set<string>()
    return [...ids].flatMap((id) => {
      const row = this.snapshot().sourceRecords.get(id)
      return row === undefined || row.tenantId !== tenantId ? [] : [row]
    })
  }

  async listMovements(q: MovementQuery): Promise<Movement[]> {
    this.check()
    if (q.ids?.length === 0) return []
    const ids = q.ids === undefined ? null : new Set(q.ids)
    const order = movementOrder(q)
    const desc = order === 'desc'
    const out: Movement[] = []
    for (const m of this.snapshot().movements.values()) {
      if (m.tenantId !== q.tenantId) continue
      if (ids !== null && !ids.has(m.id)) continue
      if (q.disposition !== undefined && m.disposition !== q.disposition) continue
      if (q.account !== undefined && m.account !== q.account) continue
      if (q.entityId !== undefined && m.entityId !== q.entityId) continue
      if (q.txHash !== undefined && m.txHash !== q.txHash) continue
      if (q.counterparty !== undefined && m.counterparty !== q.counterparty) continue
      if (q.counterAsset !== undefined && m.counterAmount?.asset !== q.counterAsset) continue
      if (q.kind !== undefined && m.kind !== q.kind) continue
      if (q.asset !== undefined && m.amount.asset !== q.asset) continue
      if (q.direction !== undefined && m.direction !== q.direction) continue
      if (q.memo !== undefined && (m.memo === null || String(m.memo.value) !== q.memo)) continue
      if (!matchesAmountRange(m.amount, q)) continue
      if (q.fromLedger !== undefined && m.ledger < q.fromLedger) continue
      if (q.toLedger !== undefined && m.ledger >= q.toLedger) continue
      if (q.occurredFrom !== undefined && m.occurredAt.getTime() < q.occurredFrom.getTime()) continue
      if (q.occurredBefore !== undefined && m.occurredAt.getTime() >= q.occurredBefore.getTime()) continue
      if (q.afterSeq !== undefined && (desc ? m.seq >= q.afterSeq : m.seq <= q.afterSeq)) continue
      out.push(m)
    }
    if (order === 'newest') out.sort((a, b) => b.ledger - a.ledger || b.seq - a.seq)
    else out.sort((a, b) => (desc ? b.seq - a.seq : a.seq - b.seq))
    return q.limit === undefined ? out : out.slice(0, q.limit)
  }

  async getExpectation(tenantId: string, id: string): Promise<Expectation | null> {
    this.check()
    const e = this.snapshot().expectations.get(id)
    return e !== undefined && e.tenantId === tenantId ? e : null
  }

  async getExpectationByReference(tenantId: string, reference: string): Promise<Expectation | null> {
    this.check()
    const id = this.snapshot().expectationRefs.get(key(tenantId, reference))
    return id === undefined ? null : (this.snapshot().expectations.get(id) ?? null)
  }

  async getSchedule(tenantId: string, id: string): Promise<Schedule | null> {
    this.check()
    const sc = this.snapshot().schedules.get(id)
    return sc !== undefined && sc.tenantId === tenantId ? sc : null
  }

  async listSchedules(q: ScheduleQuery): Promise<Schedule[]> {
    this.check()
    let out = [...this.snapshot().schedules.values()].filter((sc) => sc.tenantId === q.tenantId)
    if (q.activeOnly) out = out.filter((sc) => sc.endedAt === null)
    out.sort((a, b) => a.startAt.getTime() - b.startAt.getTime() || (a.id < b.id ? -1 : 1))
    return out.slice(0, q.limit ?? 100)
  }

  async getExpectationsByNormalizedReference(tenantId: string, normalized: string): Promise<Expectation[]> {
    this.check()
    if (normalized === '') return []
    const out: Expectation[] = []
    for (const id of this.snapshot().expectationKeys.get(key(tenantId, normalized)) ?? []) {
      const e = this.snapshot().expectations.get(id)
      if (e !== undefined && e.tenantId === tenantId) out.push(e)
    }
    return out.sort((a, b) => a.seq - b.seq)
  }

  async listExpectations(q: ExpectationQuery): Promise<Expectation[]> {
    this.check()
    if (q.ids?.length === 0) return []
    const ids = q.ids === undefined ? null : new Set(q.ids)
    const desc = q.order === 'desc'
    const source: Iterable<Expectation> =
      q.memo !== undefined
        ? (this.snapshot().expectationMemos.get(memoIndexKey(q.tenantId, q.memo)) ?? [])
            .map((id) => this.snapshot().expectations.get(id))
            .filter((e): e is Expectation => e !== undefined)
        : this.snapshot().expectations.values()
    const out: Expectation[] = []
    for (const e of source) {
      if (e.tenantId !== q.tenantId) continue
      if (ids !== null && !ids.has(e.id)) continue
      if (q.account !== undefined && e.account !== q.account) continue
      if (q.asset !== undefined && e.amount.asset !== q.asset) continue
      if (q.direction !== undefined && e.direction !== q.direction) continue
      if (!matchesAmountRange(e.amount, q)) continue
      if (q.dueFrom !== undefined && (e.dueAt === null || e.dueAt.getTime() < q.dueFrom.getTime())) continue
      if (q.dueTo !== undefined && (e.dueAt === null || e.dueAt.getTime() >= q.dueTo.getTime())) continue
      if (
        q.overdueBefore !== undefined &&
        ((e.status !== 'open' && e.status !== 'partially_paid') ||
          e.dueAt === null ||
          e.dueAt.getTime() >= q.overdueBefore.getTime())
      ) {
        continue
      }
      if (q.referencePrefix !== undefined && !e.reference.startsWith(q.referencePrefix)) continue
      if (q.status !== undefined && !q.status.includes(e.status)) continue
      if (q.expiresBefore && (!e.expiresAt || e.expiresAt > q.expiresBefore)) continue
      if (q.muxedId !== undefined && e.muxedId !== q.muxedId) continue
      if (q.memo !== undefined && (e.memo === null || e.memo.type !== q.memo.type || e.memo.value !== q.memo.value)) continue
      if (q.afterSeq !== undefined && (desc ? e.seq >= q.afterSeq : e.seq <= q.afterSeq)) continue
      out.push(e)
    }
    out.sort((a, b) => (desc ? b.seq - a.seq : a.seq - b.seq))
    return q.limit === undefined ? out : out.slice(0, q.limit)
  }

  async listAllocations(q: AllocationQuery): Promise<Allocation[]> {
    this.check()
    if (q.movementIds?.length === 0 || q.expectationIds?.length === 0) return []
    const movementIds = q.movementIds === undefined ? null : new Set(q.movementIds)
    const expectationIds = q.expectationIds === undefined ? null : new Set(q.expectationIds)
    const out: Allocation[] = []
    for (const a of this.snapshot().allocations.values()) {
      if ((!q.includeReversed && a.reversedAt) || (q.id !== undefined && q.id !== a.id)) continue
      if (a.tenantId !== q.tenantId) continue
      if (q.movementId !== undefined && a.movementId !== q.movementId) continue
      if (movementIds !== null && !movementIds.has(a.movementId)) continue
      if (q.expectationId !== undefined && a.expectationId !== q.expectationId) continue
      if (expectationIds !== null && !expectationIds.has(a.expectationId)) continue
      out.push(a)
    }
    return out
  }

  async sumAllocations(q: SumAllocationsQuery): Promise<Map<string, bigint>> {
    this.check()
    const totals = new Map<string, bigint>()
    if (q.expectationIds.length === 0) return totals
    const ids = new Set(q.expectationIds)
    for (const a of this.snapshot().allocations.values()) {
      if (a.tenantId !== q.tenantId || !ids.has(a.expectationId)) continue
      totals.set(a.expectationId, (totals.get(a.expectationId) ?? 0n) + a.amount.raw)
    }
    return totals
  }

  async getDecision(tenantId: string, movementId: string): Promise<DecisionRecord | null> {
    this.check()
    const decision = this.snapshot().decisions.get(decisionKey(tenantId, movementId))
    return decision ?? null
  }

  async listDecisions(q: DecisionQuery): Promise<DecisionRecord[]> {
    this.check()
    const out = [...this.snapshot().decisions.values()]
      .filter(
        (d) =>
          d.tenantId === q.tenantId &&
          (q.movementId === undefined || d.movementId === q.movementId) &&
          (q.from === undefined || d.decidedAt >= q.from) &&
          (q.to === undefined || d.decidedAt < q.to) &&
          (q.afterSeq === undefined || d.seq > q.afterSeq),
      )
      .sort((a, b) => a.seq - b.seq)
    return q.limit === undefined ? out : out.slice(0, q.limit)
  }

  async getException(tenantId: string, id: string): Promise<ExceptionRecord | null> {
    this.check()
    const e = this.snapshot().exceptions.get(id)
    return e !== undefined && e.tenantId === tenantId ? e : null
  }

  async listExceptions(q: ExceptionQuery): Promise<ExceptionRecord[]> {
    this.check()
    if (q.ids?.length === 0 || q.movementIds?.length === 0 || q.expectationIds?.length === 0) return []
    const ids = q.ids === undefined ? null : new Set(q.ids)
    const movementIds = q.movementIds === undefined ? null : new Set(q.movementIds)
    const expectationIds = q.expectationIds === undefined ? null : new Set(q.expectationIds)
    const desc = q.order === 'desc'
    const out: ExceptionRecord[] = []
    for (const e of this.snapshot().exceptions.values()) {
      if (e.tenantId !== q.tenantId) continue
      if (ids !== null && !ids.has(e.id)) continue
      if (q.status !== undefined && e.status !== q.status) continue
      if (q.code !== undefined && e.code !== q.code) continue
      if (q.movementId !== undefined && e.movementId !== q.movementId) continue
      if (movementIds !== null && (e.movementId === null || !movementIds.has(e.movementId))) continue
      if (q.expectationId !== undefined && e.expectationId !== q.expectationId) continue
      if (expectationIds !== null && (e.expectationId === null || !expectationIds.has(e.expectationId))) continue
      if (q.afterSeq !== undefined && (desc ? e.seq >= q.afterSeq : e.seq <= q.afterSeq)) continue
      out.push(e)
    }
    out.sort((a, b) => (desc ? b.seq - a.seq : a.seq - b.seq))
    return q.limit === undefined ? out : out.slice(0, q.limit)
  }

  async listEvents(q: EventQuery): Promise<OutboxEvent[]> {
    this.check()
    const prunedThrough = this.snapshot().eventPrunedThrough.get(q.tenantId) ?? 0
    if (q.afterSeq !== undefined && q.afterSeq < prunedThrough) {
      throw new EventHistoryPrunedError(q.tenantId, q.afterSeq, prunedThrough)
    }
    const out: OutboxEvent[] = []
    for (const e of this.snapshot().events.values()) {
      if (e.tenantId !== q.tenantId) continue
      if (q.subjectId !== undefined && e.subjectId !== q.subjectId) continue
      if (q.afterSeq !== undefined && e.seq <= q.afterSeq) continue
      out.push(e)
      if (q.limit !== undefined && out.length >= q.limit) break
    }
    return out
  }

  async getEventsPrunedThrough(tenantId: string): Promise<number> {
    this.check()
    return this.snapshot().eventPrunedThrough.get(tenantId) ?? 0
  }

  async getLatestEventSeq(tenantId: string): Promise<number> {
    this.check()
    let latest = 0
    for (const event of this.snapshot().events.values()) {
      if (event.tenantId === tenantId && event.seq > latest) latest = event.seq
    }
    return latest
  }

  async listDeliveryAttempts(q: DeliveryAttemptQuery): Promise<DeliveryAttempt[]> {
    this.check()
    const out = [...this.snapshot().deliveryAttempts.values()]
      .filter((a) =>
        a.tenantId === q.tenantId &&
        a.consumer === q.consumer &&
        (q.outcome === undefined || a.outcome === q.outcome) &&
        (q.beforeSeq === undefined || a.seq < q.beforeSeq))
      .sort((a, b) => b.seq - a.seq)
    return q.limit === undefined ? out : out.slice(0, q.limit)
  }

  async listDeliveryConsumers(tenantId: string): Promise<string[]> {
    this.check()
    const state = this.snapshot()
    const consumers = new Set<string>()
    for (const [storedKey, value] of state.cursors) {
      const [cursorTenant, network, source, account] = JSON.parse(storedKey) as string[]
      if (cursorTenant === tenantId && network === 'nostro' && source === 'outbox' && value !== null && account !== undefined) {
        consumers.add(account)
      }
    }
    for (const a of state.deliveryAttempts.values()) {
      if (a.tenantId === tenantId) consumers.add(a.consumer)
    }
    for (const r of state.parkedEvents.values()) {
      if (r.tenantId === tenantId) consumers.add(r.consumer)
    }
    for (const r of state.webhookRetryStates.values()) {
      if (r.tenantId === tenantId) consumers.add(r.consumer)
    }
    for (const r of state.rewinds.values()) {
      if (r.tenantId === tenantId) consumers.add(r.consumer)
    }
    return [...consumers].sort()
  }

  async listRewinds(q: RewindQuery): Promise<Rewind[]> {
    this.check()
    return [...this.snapshot().rewinds.values()]
      .filter((r) => r.tenantId === q.tenantId && (q.consumer === undefined || r.consumer === q.consumer))
      .sort((a, b) => b.seq - a.seq)
      .slice(0, q.limit ?? DELIVERY_ATTEMPT_LIMIT)
  }

  // Issue #246: Webhook retry state methods
  async getWebhookRetryState(tenantId: string, consumer: string): Promise<import('./store.js').WebhookRetryState | null> {
    this.check()
    const state = this.snapshot().webhookRetryStates.get(key(tenantId, consumer))
    return state ?? null
  }

  async getParkedEvents(tenantId: string, consumer: string): Promise<import('./store.js').ParkedEvent[]> {
    this.check()
    return [...this.snapshot().parkedEvents.values()]
      .filter((e) => e.tenantId === tenantId && e.consumer === consumer)
      .sort((a, b) => a.eventSeq - b.eventSeq)
  }

  // Issue #249: Idempotency key methods
  async getIdempotencyKey(tenantId: string, fingerprint: string): Promise<import('./store.js').IdempotencyKey | null> {
    this.check()
    const ikey = this.snapshot().idempotencyKeys.get(key(tenantId, fingerprint))
    return ikey ?? null
  }

  async getEntity(tenantId: string, id: string): Promise<Entity | null> {
    this.check()
    return this.snapshot().entities.get(entityKey({ tenantId, id })) ?? null
  }

  async listEntities(q: EntityQuery): Promise<Entity[]> {
    this.check()
    const out = [...this.snapshot().entities.values()].filter((e) => e.tenantId === q.tenantId)
    out.sort((a, b) => a.id.localeCompare(b.id))
    return q.limit === undefined ? out : out.slice(0, q.limit)
  }

  async getAccountEntity(tenantId: string, network: string, account: string): Promise<AccountEntity | null> {
    this.check()
    return this.snapshot().accountEntities.get(accountEntityKey({ tenantId, network, account })) ?? null
  }

  async listAccountEntities(q: AccountEntityQuery): Promise<AccountEntity[]> {
    this.check()
    const out = [...this.snapshot().accountEntities.values()].filter((a) =>
      a.tenantId === q.tenantId &&
      (q.network === undefined || a.network === q.network) &&
      (q.account === undefined || a.account === q.account) &&
      (q.entityId === undefined || a.entityId === q.entityId)
    )
    out.sort((a, b) => a.account.localeCompare(b.account) || a.network.localeCompare(b.network))
    return q.limit === undefined ? out : out.slice(0, q.limit)
  }

  async getInternalTransferLink(tenantId: string, id: string): Promise<InternalTransferLink | null> {
    this.check()
    const link = this.snapshot().internalTransferLinks.get(id)
    return link !== undefined && link.tenantId === tenantId ? link : null
  }

  async listInternalTransferLinks(q: InternalTransferQuery): Promise<InternalTransferLink[]> {
    this.check()
    if (q.movementIds?.length === 0) return []
    const movementIds = q.movementIds === undefined ? null : new Set(q.movementIds)
    const out = [...this.snapshot().internalTransferLinks.values()].filter((l) =>
      l.tenantId === q.tenantId &&
      (q.network === undefined || l.network === q.network) &&
      (q.txHash === undefined || l.txHash === q.txHash) &&
      (movementIds === null || l.movementIds.some((id) => movementIds.has(id)))
    )
    out.sort((a, b) => a.createdAt.getTime() - b.createdAt.getTime() || a.id.localeCompare(b.id))
    return q.limit === undefined ? out : out.slice(0, q.limit)
  }

  async getAccountOpening(tenantId: string, network: string, account: string): Promise<AccountOpening | null> {
    this.check()
    return this.snapshot().accountOpenings.get(openingKey({ tenantId, network, account })) ?? null
  }

  async listAccountOpenings(q: AccountOpeningQuery): Promise<AccountOpening[]> {
    this.check()
    const out = [...this.snapshot().accountOpenings.values()].filter((o) =>
      o.tenantId === q.tenantId &&
      (q.network === undefined || o.network === q.network) &&
      (q.account === undefined || o.account === q.account)
    )
    out.sort((a, b) => a.ledger - b.ledger || a.id.localeCompare(b.id))
    return q.limit === undefined ? out : out.slice(0, q.limit)
  }

  async listJournalEntries(q: JournalQuery): Promise<JournalEntry[]> {
    this.check()
    if (q.movementIds?.length === 0) return []
    const state = this.snapshot()
    const ids =
      q.movementId === undefined ? [...state.journal.keys()] : (state.journalByMovement.get(q.movementId) ?? [])
    const movementIds = q.movementIds === undefined ? null : new Set(q.movementIds)
    const desc = q.order === 'desc'
    const out: JournalEntry[] = []
    for (const id of ids) {
      const e = state.journal.get(id)!
      if (e.tenantId !== q.tenantId) continue
      if (q.entryId !== undefined && e.id !== q.entryId) continue
      if (movementIds !== null && (e.movementId === null || !movementIds.has(e.movementId))) continue
      if (q.expectationId !== undefined && e.expectationId !== q.expectationId) continue
      if (q.reversesEntryId !== undefined && e.reversesEntryId !== q.reversesEntryId) continue
      if (q.afterSeq !== undefined && (desc ? e.seq >= q.afterSeq : e.seq <= q.afterSeq)) continue
      if (q.effectiveFrom !== undefined && e.effectiveAt.getTime() < q.effectiveFrom.getTime()) continue
      if (q.effectiveBefore !== undefined && e.effectiveAt.getTime() >= q.effectiveBefore.getTime()) continue
      if (q.postedBefore !== undefined && e.postedAt.getTime() >= q.postedBefore.getTime()) continue
      if (q.account !== undefined && !e.lines.some((l) => l.account === q.account)) continue
      if (q.entityId !== undefined && !e.lines.some((l) => l.entityId === q.entityId)) continue
      out.push(e)
    }
    out.sort((a, b) => (desc ? b.seq - a.seq : a.seq - b.seq))
    return q.limit === undefined ? out : out.slice(0, q.limit)
  }

  async rematchWindow(k: CursorKey) {
    this.check()
    const state = this.snapshot()
    const saved = state.cursors.get(cursorKey(k))
    const pruned = state.eventPrunedThrough.get(k.tenantId) ?? 0
    let latest = pruned
    for (const event of state.events.values()) {
      if (event.tenantId === k.tenantId && (event.type === 'expectation.created' || event.type === 'expectation.amended')) {
        latest = Math.max(latest, event.seq)
      }
    }
    return { position: saved == null ? null : Number(saved), latest, pruned }
  }

  async getCursor(k: CursorKey): Promise<string | null> {
    this.check()
    return this.snapshot().cursors.get(cursorKey(k)) ?? null
  }

  async findApiKeyByDigest(digest: string): Promise<ApiKeyRow | null> {
    this.check()
    for (const row of this.snapshot().apiKeys.values()) if (row.digest === digest) return row
    return null
  }

  async listApiKeys(tenantId?: string): Promise<ApiKeyRow[]> {
    this.check()
    return [...this.snapshot().apiKeys.values()]
      .filter((row) => tenantId === undefined || row.tenantId === tenantId)
      .sort((a, b) => a.createdAt.getTime() - b.createdAt.getTime() || (a.id < b.id ? -1 : 1))
  }

  async listWatchedAccounts(tenantId: string): Promise<WatchedAccountRow[]> {
    this.check()
    return [...this.snapshot().watched.values()]
      .filter((row) => row.tenantId === tenantId)
      .sort((a, b) => a.addedAt.getTime() - b.addedAt.getTime() || (a.account < b.account ? -1 : 1))
  }

  async listIgnoredDiscoveredAccounts(tenantId: string): Promise<string[]> {
    this.check()
    const out: string[] = []
    for (const k of this.snapshot().ignoredDiscovered.keys()) {
      const [t, account] = JSON.parse(k) as [string, string]
      if (t === tenantId && account !== undefined) out.push(account)
    }
    return out.sort()
  }

  async listDiscoveryRules(tenantId: string): Promise<DiscoveryRule[]> {
    this.check()
    return [...this.snapshot().discoveryRules.values()]
      .filter((r) => r.tenantId === tenantId)
      .sort((a, b) => (a.sponsor < b.sponsor ? -1 : a.sponsor > b.sponsor ? 1 : 0))
  }

  async getDiscoveryRule(tenantId: string, sponsor: string): Promise<DiscoveryRule | null> {
    this.check()
    return this.snapshot().discoveryRules.get(key(tenantId, sponsor)) ?? null
  }

  async listWalletLimits(q: WalletLimitQuery): Promise<WalletLimit[]> {
    this.check()
    return [...this.snapshot().walletLimits.values()]
      .filter(
        (l) =>
          l.tenantId === q.tenantId &&
          (q.account === undefined || l.account === q.account) &&
          (q.asset === undefined || l.asset === q.asset),
      )
      .sort((a, b) => (a.account < b.account ? -1 : a.account > b.account ? 1 : a.asset < b.asset ? -1 : a.asset > b.asset ? 1 : 0))
  }

  async listSyncState(tenantId: string): Promise<SyncStateRow[]> {
    this.check()
    return [...this.snapshot().syncState.values()]
      .filter((row) => row.tenantId === tenantId)
      .sort((a, b) => (a.account < b.account ? -1 : a.account > b.account ? 1 : a.source < b.source ? -1 : a.source > b.source ? 1 : a.network < b.network ? -1 : 1))
  }

  async getJournalPeriod(tenantId: string): Promise<JournalPeriod | null> {
    this.check()
    const actions = this.snapshot().periodActions
    for (let i = actions.length - 1; i >= 0; i--) {
      const action = actions[i]!
      if (action.tenantId !== tenantId) continue
      return action.action === 'close'
        ? Object.freeze({
            tenantId,
            through: copyDate(action.through!),
            note: action.note,
            closedAt: copyDate(action.at),
          })
        : null
    }
    return null
  }

  async listJournalPeriodHistory(tenantId: string): Promise<JournalPeriodAction[]> {
    this.check()
    return this.snapshot().periodActions
      .filter((action) => action.tenantId === tenantId)
      .map((action) =>
        Object.freeze({
          tenantId: action.tenantId,
          action: action.action,
          through: action.through === null ? null : copyDate(action.through),
          note: action.note,
          reason: action.reason,
          acceptedOpen: action.acceptedOpen,
          blockerCounts: { ...action.blockerCounts },
          at: copyDate(action.at),
        }),
      )
  }

  async getValuation(tenantId: string, movementId: string): Promise<MovementValuation | null> {
    this.check()
    return this.snapshot().valuations.get(`${tenantId}:${movementId}`) ?? null
  }

  async listValuations(q: ValuationQuery): Promise<MovementValuation[]> {
    this.check()
    const out: MovementValuation[] = []
    for (const v of this.snapshot().valuations.values()) {
      if (v.tenantId !== q.tenantId) continue
      if (q.movementId !== undefined && v.movementId !== q.movementId) continue
      if (q.reportingAsset !== undefined && v.reportingAsset !== q.reportingAsset) continue
      out.push(v)
    }
    return out
  }

  async listApiWrites(q: ApiWriteQuery): Promise<ApiWriteAuditEntry[]> {
    this.check()
    const desc = q.order === 'desc'
    const byRequest = new Map<string, { started?: ApiWriteRow; finished?: ApiWriteRow }>()
    for (const row of this.snapshot().apiWrites) {
      if (row.tenantId !== q.tenantId) continue
      const pair = byRequest.get(row.requestId) ?? {}
      if (row.phase === 'started') pair.started = row
      else pair.finished = row
      byRequest.set(row.requestId, pair)
    }
    const out: ApiWriteAuditEntry[] = []
    for (const { started, finished } of byRequest.values()) {
      const base = started ?? finished
      if (base === undefined) continue
      if (q.keyId !== undefined && base.keyId !== q.keyId) continue
      if (q.subjectId !== undefined && (finished?.subjectId ?? started?.subjectId) !== q.subjectId) continue
      if (q.operationId !== undefined && base.operationId !== q.operationId) continue
      if (q.from !== undefined && base.occurredAt.getTime() < q.from.getTime()) continue
      if (q.to !== undefined && base.occurredAt.getTime() >= q.to.getTime()) continue
      if (q.afterSeq !== undefined && (desc ? base.seq >= q.afterSeq : base.seq <= q.afterSeq)) continue
      out.push(
        Object.freeze({
          seq: base.seq,
          requestId: base.requestId,
          tenantId: base.tenantId,
          startedAt: copyDate(base.occurredAt),
          finishedAt: finished === undefined ? null : copyDate(finished.occurredAt),
          keyId: base.keyId,
          keyLabel: base.keyLabel,
          method: base.method,
          operationId: base.operationId,
          subjectId: finished?.subjectId ?? base.subjectId,
          bodySha256: base.bodySha256,
          statusCode: finished?.statusCode ?? null,
          problemCode: finished?.problemCode ?? null,
        }),
      )
    }
    out.sort((a, b) => (desc ? b.seq - a.seq : a.seq - b.seq))
    return q.limit === undefined ? out : out.slice(0, q.limit)
  }
}

class MemoryTx extends MemoryReader implements StoreTx {
  private open = true

  constructor(
    readonly draft: State,
    private readonly ids: () => string,
    private readonly now: () => Date,
  ) {
    super()
  }

  protected snapshot(): State {
    return this.draft
  }

  close(): void {
    this.open = false
  }

  protected override check(): void {
    if (!this.open) throw new TransactionClosedError()
  }

  async lockJournalPeriod(tenantId: string): Promise<JournalPeriod | null> {
    this.check()
    return this.getJournalPeriod(tenantId)
  }

  async closeJournalPeriod(
    tenantId: string,
    through: Date,
    note: string | null,
    acceptedOpen?: string | null,
    blockerCounts?: Readonly<Record<string, number>>,
  ): Promise<void> {
    this.check()
    const current = await this.lockJournalPeriod(tenantId)
    checkJournalPeriodClose(tenantId, through, note, current?.through ?? null, acceptedOpen ?? null)
    this.draft.periodActions = [
      ...this.draft.periodActions,
      Object.freeze({
        tenantId,
        action: 'close' as const,
        through: copyDate(through),
        note,
        reason: null,
        acceptedOpen: acceptedOpen ?? null,
        blockerCounts: { ...(blockerCounts ?? {}) },
        at: this.now(),
      }),
    ]
  }

  async reopenJournalPeriod(tenantId: string, reason: string): Promise<void> {
    this.check()
    const period = await this.lockJournalPeriod(tenantId)
    checkJournalPeriodReopen(tenantId, reason, period !== null)
    this.draft.periodActions = [
      ...this.draft.periodActions,
      Object.freeze({
        tenantId,
        action: 'reopen' as const,
        through: null,
        note: null,
        reason,
        acceptedOpen: null,
        blockerCounts: {},
        at: this.now(),
      }),
    ]
  }

  private movement(tenantId: string, id: string): Movement {
    const m = this.draft.movements.get(id)
    if (m === undefined || m.tenantId !== tenantId) throw new NotFoundError('movement', id)
    return m
  }

  private expectation(tenantId: string, id: string): Expectation {
    const e = this.draft.expectations.get(id)
    if (e === undefined || e.tenantId !== tenantId) throw new NotFoundError('expectation', id)
    return e
  }

  private allocationsOf(field: 'movementId' | 'expectationId', id: string): Allocation[] {
    return [...this.draft.allocations.values()].filter((a) => !a.reversedAt && a[field] === id)
  }

  /** Append to the event log, in this transaction. */
  private emit(event: NewOutboxEvent | null): void {
    if (event === null) return
    const record: OutboxEvent = Object.freeze({
      id: this.ids(),
      seq: ++this.draft.eventSeq,
      ...event,
      createdAt: this.now(),
    })
    this.draft.events.set(record.id, record)
  }

  async insertEntity(n: NewEntity): Promise<Entity> {
    this.check()
    assertValidNewEntity(n)
    const k = entityKey(n)
    if (this.draft.entities.has(k)) {
      throw new ConstraintError('entity_duplicate', `entity ${n.id} already exists in this tenant`)
    }
    const record: Entity = Object.freeze({ ...n, createdAt: this.now() })
    this.draft.entities.set(k, record)
    return record
  }

  async assignAccountEntity(n: NewAccountEntity): Promise<AccountEntity> {
    this.check()
    assertValidNewAccountEntity(n)
    if (!this.draft.entities.has(entityKey({ tenantId: n.tenantId, id: n.entityId }))) {
      throw new ConstraintError('entity_unknown', `entity ${n.entityId} does not exist in this tenant`)
    }
    const k = accountEntityKey(n)
    const record: AccountEntity = Object.freeze({
      ...n,
      createdAt: this.now(),
    })
    this.draft.accountEntities.set(k, record)
    return record
  }

  async linkInternalTransfer(n: NewInternalTransferLink): Promise<InternalTransferLink> {
    this.check()
    assertValidNewInternalTransferLink(n)
    const [a, b] = n.movementIds.map((id) => this.movement(n.tenantId, id)) as [Movement, Movement]
    if (a.network !== n.network || b.network !== n.network) {
      throw new ConstraintError('internal_transfer_invalid', 'both movements must be on the transfer network')
    }
    const sameEntity = a.entityId === b.entityId
    if (sameEntity !== n.sameEntity) {
      throw new ConstraintError('internal_transfer_invalid', 'sameEntity disagrees with the linked movements')
    }
    const k = internalTransferKey(n)
    if (this.draft.internalTransferLinks.has(k)) {
      throw new ConstraintError('internal_transfer_duplicate', 'these movements are already linked')
    }
    const existing = [...this.draft.internalTransferLinks.values()].find((l) =>
      l.movementIds.some((id) => n.movementIds.includes(id)))
    if (existing !== undefined) {
      throw new ConstraintError('internal_transfer_duplicate', 'a movement is already part of another internal transfer')
    }
    const record: InternalTransferLink = Object.freeze({
      ...n,
      id: this.ids(),
      movementIds: Object.freeze([n.movementIds[0]!, n.movementIds[1]!]) as readonly [string, string],
      sameEntity,
      createdAt: this.now(),
    })
    this.draft.internalTransferLinks.set(record.id, record)
    return record
  }

  async insertAccountOpening(opening: NewAccountOpening): Promise<AccountOpening> {
    this.check()
    assertValidNewAccountOpening(opening)
    const k = openingKey(opening)
    if (this.draft.accountOpenings.has(k)) {
      throw new ConstraintError('account_opening_duplicate', `${opening.network}:${opening.account} already has an opening`)
    }
    const hasMovements = [...this.draft.movements.values()].some((m) =>
      m.tenantId === opening.tenantId && m.network === opening.network && m.account === opening.account)
    if (hasMovements) {
      throw new ConstraintError('account_opening_has_movements', `${opening.network}:${opening.account} already has movements`)
    }
    const record: AccountOpening = Object.freeze({
      ...opening,
      id: this.ids(),
      occurredAt: copyDate(opening.occurredAt ?? this.now()),
      balances: Object.freeze(opening.balances.map(copyOpeningBalance)),
      note: opening.note ?? null,
      createdAt: this.now(),
    })
    this.draft.accountOpenings.set(k, record)
    return record
  }

  async pinNetwork(pin: { readonly label: string; readonly passphrase: string }): Promise<void> {
    this.check()
    if (this.draft.networks.has(pin.label)) return
    this.draft.networks.set(pin.label, Object.freeze({ label: pin.label, passphrase: pin.passphrase, pinnedAt: this.now() }))
  }

  async insertMovementSourceRecords(records: readonly MovementSourceRecord[]): Promise<void> {
    this.check()
    for (const input of records) {
      const movement = this.draft.movements.get(input.movementId)
      if (movement === undefined || movement.tenantId !== input.tenantId || movement.network !== input.network) {
        throw new ConstraintError('source_record_movement', 'source record movement is missing or outside its tenant/network')
      }
      const recordId = key(input.tenantId, input.network, input.kind, input.id, input.digest)
      if (!this.draft.sourceRecords.has(recordId)) {
        this.draft.sourceRecords.set(recordId, Object.freeze({
          tenantId: input.tenantId, network: input.network, kind: input.kind, id: input.id,
          digest: input.digest, json: input.json, firstSeenAt: copyDate(input.firstSeenAt),
        }))
      }
      const links = this.draft.movementSourceRecords.get(input.movementId) ?? new Set<string>()
      links.add(recordId)
      this.draft.movementSourceRecords.set(input.movementId, links)
    }
  }

  async insertMovements(batch: readonly NewMovement[]): Promise<InsertMovementsResult> {
    this.check()
    batch.forEach(assertValidNewMovement)
    const inserted: Movement[] = []
    const duplicates: Movement[] = []
    const conflicts: MovementConflict[] = []
    for (const n of batch) {
      const assignment = this.draft.accountEntities.get(accountEntityKey(n))
      const entityId = n.entityId ?? assignment?.entityId ?? null
      if (entityId !== null && !this.draft.entities.has(entityKey({ tenantId: n.tenantId, id: entityId }))) {
        throw new ConstraintError('entity_unknown', `entity ${entityId} does not exist in this tenant`)
      }
      const candidate: Movement = Object.freeze({
        id: '',
        tenantId: n.tenantId,
        seq: 0,
        network: n.network,
        source: n.source,
        externalId: n.externalId,
        revision: n.revision ?? 1,
        account: n.account,
        entityId,
        direction: n.direction,
        kind: n.kind,
        amount: n.amount,
        counterAmount: n.counterAmount ?? null,
        counterparty: n.counterparty ?? null,
        muxedId: n.muxedId ?? null,
        memo: n.memo == null ? null : Object.freeze(storedMemo(n.memo)),
        origin: storedOrigin(n.origin ?? null),
        ledger: n.ledger,
        txHash: n.txHash ?? null,
        operationId: n.operationId ?? null,
        occurredAt: copyDate(n.occurredAt),
        enrichment: n.enrichment ?? 'complete',
        disposition: 'pending',
        ignoredReason: null,
        createdAt: this.now(),
      })
      const k = movementKey(n)
      const existingId = this.draft.movementKeys.get(k)
      if (existingId !== undefined) {
        const existing = this.draft.movements.get(existingId)!
        if (sameFacts(existing, n)) duplicates.push(existing)
        else conflicts.push({ existing, incoming: n })
        continue
      }
      const movement: Movement = Object.freeze({
        ...candidate,
        id: this.ids(),
        seq: ++this.draft.seq,
      })
      this.draft.movements.set(movement.id, movement)
      this.draft.movementKeys.set(k, movement.id)
      inserted.push(movement)
      this.emit(movementRecorded(movement))
    }
    return { inserted, duplicates, conflicts }
  }

  async upsertTokenRegistration(n: NewTokenRegistration): Promise<TokenRegistration> {
    this.check()
    assertValidNewToken(n)
    const k = tokenKey(n)
    const existing = this.draft.tokens.get(k)
    const at = this.now()
    if (existing === undefined) {
      const record: TokenRegistration = Object.freeze({
        network: n.network,
        asset: n.asset,
        canonicalAsset: n.canonicalAsset ?? null,
        contractId: n.contractId ?? null,
        decimals: n.decimals,
        symbol: n.symbol ?? null,
        name: n.name ?? null,
        createdAt: at,
        updatedAt: at,
      })
      this.draft.tokens.set(k, record)
      return record
    }
    // The first registration fixes decimals and the canonical asset for good.
    const record: TokenRegistration = Object.freeze({
      ...existing,
      contractId: n.contractId ?? existing.contractId,
      symbol: n.symbol ?? existing.symbol,
      name: n.name ?? existing.name,
      updatedAt: at,
    })
    this.draft.tokens.set(k, record)
    return record
  }

  async upsertClaimableBalance(
    n: NewClaimableBalance,
    options?: { readonly announce?: boolean },
  ): Promise<ClaimableUpsertResult> {
    this.check()
    assertValidNewClaimableBalance(n)
    const k = claimableKey({ tenantId: n.tenantId, network: n.network, balanceId: n.balanceId })
    const at = this.now()
    const existing = this.draft.claimables.get(k)
    if (existing !== undefined && existing.status !== 'waiting') {
      // A balance that left `waiting` is never reopened.
      return { record: existing, announced: false }
    }
    if (existing === undefined) {
      const record: ClaimableBalance = Object.freeze({
        id: this.ids(),
        tenantId: n.tenantId,
        seq: ++this.draft.claimableSeq,
        network: n.network,
        account: n.account,
        balanceId: n.balanceId,
        asset: n.asset,
        amount: n.amount,
        creator: n.creator ?? null,
        memo: n.memo == null ? null : Object.freeze(storedMemo(n.memo)),
        txHash: n.txHash ?? null,
        ledger: n.ledger ?? null,
        claimableFrom: n.claimableFrom ?? null,
        claimableUntil: n.claimableUntil ?? null,
        conditions: n.conditions ?? null,
        status: n.status ?? 'waiting',
        createdAt: at,
        updatedAt: at,
      })
      this.draft.claimables.set(k, record)
      const announced = options?.announce === true && record.status === 'waiting'
      if (announced) this.emit(claimableBalanceWaiting(record))
      return { record, announced }
    }
    const record: ClaimableBalance = Object.freeze({
      ...existing,
      amount: n.amount,
      creator: n.creator ?? existing.creator,
      memo: n.memo === undefined ? existing.memo : n.memo == null ? null : Object.freeze(storedMemo(n.memo)),
      txHash: n.txHash ?? existing.txHash,
      ledger: n.ledger ?? existing.ledger,
      claimableFrom: n.claimableFrom ?? null,
      claimableUntil: n.claimableUntil ?? null,
      conditions: n.conditions ?? null,
      updatedAt: at,
    })
    this.draft.claimables.set(k, record)
    return { record, announced: false }
  }

  async setClaimableBalanceStatus(
    tenantId: string,
    network: string,
    balanceId: string,
    status: ClaimableStatus,
  ): Promise<ClaimableBalance> {
    this.check()
    const k = claimableKey({ tenantId, network, balanceId })
    const existing = this.draft.claimables.get(k)
    if (existing === undefined) throw new NotFoundError('claimable_balance', balanceId)
    if (existing.status === status) return existing
    const record: ClaimableBalance = Object.freeze({
      ...existing,
      status,
      updatedAt: this.now(),
    })
    this.draft.claimables.set(k, record)
    return record
  }

  async recordMovementConfirmation(n: NewMovementConfirmation): Promise<MovementConfirmation> {
    this.check()
    assertValidConfirmationStatus(n.status)
    this.movement(n.tenantId, n.movementId)
    const checkedAt = n.checkedAt ?? this.now()
    const k = confirmationKey(n.tenantId, n.movementId)
    const existing = this.draft.confirmations.get(k)
    const record: MovementConfirmation = Object.freeze({
      tenantId: n.tenantId,
      movementId: n.movementId,
      status: n.status,
      horizon: n.horizon,
      checkedAt,
      firstAttemptAt: existing === undefined ? checkedAt : existing.firstAttemptAt,
      attempts: (existing?.attempts ?? 0) + 1,
      evidence: n.evidence ?? null,
    })
    this.draft.confirmations.set(k, record)
    return record
  }

  async setDisposition(
    tenantId: string,
    movementId: string,
    disposition: Disposition,
    reason?: string,
  ): Promise<Movement> {
    this.check()
    const m = this.movement(tenantId, movementId)
    checkDisposition(
      m,
      this.allocationsOf('movementId', m.id),
      [...this.draft.exceptions.values()].filter((e) => e.movementId === m.id),
      disposition,
      reason,
      refundCoverage(m, await this.listRefundLinks({tenantId,movementIds:[m.id]})),
    )
    const next: Movement = Object.freeze({
      ...m,
      disposition,
      ignoredReason: disposition === 'ignored' ? reason! : null,
    })
    this.draft.movements.set(next.id, next)
    if (m.disposition !== disposition) this.emit(movementDecided(next, m.disposition, this.allocationsOf('movementId', m.id)))
    return next
  }

  async setCursor(k: CursorKey, value: string): Promise<void> {
    this.check()
    checkCursorValue(value)
    this.draft.cursors.set(cursorKey(k), value)
  }

  async insertApiKey(input: NewApiKeyRow): Promise<ApiKeyRow> {
    this.check()
    for (const row of this.draft.apiKeys.values()) {
      if (row.digest === input.digest) throw new ConstraintError('api_key_digest_unique', 'that key is already stored')
    }
    const row: ApiKeyRow = Object.freeze({
      id: input.id,
      tenantId: input.tenantId,
      label: input.label,
      digest: input.digest,
      scopes: Object.freeze([...input.scopes]),
      createdAt: copyDate(input.createdAt),
      revokedAt: null,
      lastUsedAt: null,
      expiresAt: input.expiresAt == null ? null : copyDate(input.expiresAt),
      ratePerMinute: input.ratePerMinute ?? null,
      replacedBy: null,
    })
    this.draft.apiKeys.set(row.id, row)
    return row
  }

  async replaceApiKey(id: string, replacedBy: string, expiresAt: Date): Promise<ApiKeyRow> {
    this.check()
    const row = this.draft.apiKeys.get(id)
    if (row === undefined) throw new NotFoundError('api_key', id)
    const earlier = row.expiresAt !== null && row.expiresAt.getTime() < expiresAt.getTime() ? row.expiresAt : expiresAt
    const next: ApiKeyRow = Object.freeze({ ...row, replacedBy, expiresAt: copyDate(earlier) })
    this.draft.apiKeys.set(id, next)
    return next
  }

  async revokeApiKey(id: string, at: Date): Promise<ApiKeyRow> {
    this.check()
    const row = this.draft.apiKeys.get(id)
    if (row === undefined) throw new NotFoundError('api_key', id)
    if (row.revokedAt !== null) return row
    const next: ApiKeyRow = Object.freeze({ ...row, revokedAt: copyDate(at) })
    this.draft.apiKeys.set(id, next)
    return next
  }

  async recordApiKeyUse(uses: readonly { readonly id: string; readonly at: Date }[]): Promise<void> {
    this.check()
    for (const { id, at } of uses) {
      const row = this.draft.apiKeys.get(id)
      if (row === undefined) continue
      if (row.lastUsedAt !== null && row.lastUsedAt.getTime() >= at.getTime()) continue
      this.draft.apiKeys.set(id, Object.freeze({ ...row, lastUsedAt: copyDate(at) }))
    }
  }

  async insertApiWrite(input: NewApiWriteRow): Promise<ApiWriteRow> {
    this.check()
    const seq = ++this.draft.apiWriteSeq
    const row: ApiWriteRow = Object.freeze({
      ...input,
      seq,
      occurredAt: copyDate(input.occurredAt),
    })
    this.draft.apiWrites.push(row)
    return row
  }

  async addWatchedAccount(row: WatchedAccountRow): Promise<WatchedAccountRow> {
    this.check()
    const k = key(row.tenantId, row.account)
    if (row.source !== 'discovered') {
      this.draft.ignoredDiscovered.delete(k)
    }
    const existing = this.draft.watched.get(k)
    if (existing !== undefined) return existing
    const stored: WatchedAccountRow = Object.freeze({
      ...row,
      addedAt: copyDate(row.addedAt),
    })
    this.draft.watched.set(k, stored)
    return stored
  }

  async removeWatchedAccount(tenantId: string, account: string): Promise<boolean> {
    this.check()
    const k = key(tenantId, account)
    const existing = this.draft.watched.get(k)
    if (existing === undefined) return false
    this.draft.watched.delete(k)
    if (existing.source === 'discovered') {
      this.draft.ignoredDiscovered.set(k, this.now())
    }
    return true
  }

  async addDiscoveryRule(n: NewDiscoveryRule): Promise<DiscoveryRule> {
    this.check()
    assertValidNewDiscoveryRule(n)
    const k = key(n.tenantId, n.sponsor)
    const existing = this.draft.discoveryRules.get(k)
    const now = this.now()
    if (existing !== undefined) {
      const updated: DiscoveryRule = Object.freeze({
        ...existing,
        maxAccounts: n.maxAccounts ?? existing.maxAccounts,
        updatedAt: now,
      })
      this.draft.discoveryRules.set(k, updated)
      return updated
    }
    const record: DiscoveryRule = Object.freeze({
      id: this.ids(),
      tenantId: n.tenantId,
      sponsor: n.sponsor,
      maxAccounts: n.maxAccounts ?? 1_000,
      lastRunAt: null,
      lastCount: null,
      lastError: null,
      createdAt: now,
      updatedAt: now,
    })
    this.draft.discoveryRules.set(k, record)
    return record
  }

  async removeDiscoveryRule(tenantId: string, sponsor: string): Promise<boolean> {
    this.check()
    return this.draft.discoveryRules.delete(key(tenantId, sponsor))
  }

  async recordDiscoveryRun(
    tenantId: string,
    sponsor: string,
    result: { readonly at: Date; readonly count: number; readonly error: string | null },
  ): Promise<DiscoveryRule | null> {
    this.check()
    const k = key(tenantId, sponsor)
    const existing = this.draft.discoveryRules.get(k)
    if (existing === undefined) return null
    const updated: DiscoveryRule = Object.freeze({
      ...existing,
      lastRunAt: copyDate(result.at),
      lastCount: result.count,
      lastError: result.error,
      updatedAt: this.now(),
    })
    this.draft.discoveryRules.set(k, updated)
    return updated
  }

  async setWalletLimit(n: NewWalletLimit): Promise<WalletLimit> {
    this.check()
    assertValidNewWalletLimit(n)
    const k = key(n.tenantId, n.account, n.asset)
    const existing = this.draft.walletLimits.get(k)
    const now = this.now()
    const record: WalletLimit = Object.freeze({
      id: existing?.id ?? this.ids(),
      tenantId: n.tenantId,
      account: n.account,
      asset: n.asset,
      minAmount: n.minAmount ?? null,
      maxAmount: n.maxAmount ?? null,
      createdAt: existing?.createdAt ?? now,
      updatedAt: now,
    })
    this.draft.walletLimits.set(k, record)
    return record
  }

  async removeWalletLimit(tenantId: string, account: string, assetId: string): Promise<boolean> {
    this.check()
    return this.draft.walletLimits.delete(key(tenantId, account, assetId))
  }

  async recordSyncState(state: SyncStateRow): Promise<void> {
    this.check()
    this.draft.syncState.set(
      key(state.tenantId, state.network, state.source, state.account),
      Object.freeze({
        ...state,
        lastAttemptAt: copyDate(state.lastAttemptAt),
        lastSuccessAt: state.lastSuccessAt === null ? null : copyDate(state.lastSuccessAt),
        lastErrorAt: state.lastErrorAt === null ? null : copyDate(state.lastErrorAt),
      }),
    )
  }

  async recordDeliveryAttempt(attempt: NewDeliveryAttempt): Promise<DeliveryAttempt> {
    this.check()
    const record: DeliveryAttempt = Object.freeze({
      ...attempt,
      id: this.ids(),
      seq: ++this.draft.deliveryAttemptSeq,
      at: copyDate(attempt.at),
    })
    this.draft.deliveryAttempts.set(record.id, record)
    const sameConsumer = [...this.draft.deliveryAttempts.values()]
      .filter((a) => a.tenantId === attempt.tenantId && a.consumer === attempt.consumer)
      .sort((a, b) => b.seq - a.seq)
    const cutoff = attempt.at.getTime() - DELIVERY_ATTEMPT_TTL_MS
    const keepFrom = sameConsumer.length > DELIVERY_ATTEMPT_LIMIT ? sameConsumer[DELIVERY_ATTEMPT_LIMIT - 1]!.seq : -Infinity
    for (const old of sameConsumer) {
      if (old.seq < keepFrom || old.at.getTime() < cutoff) this.draft.deliveryAttempts.delete(old.id)
    }
    return record
  }

  async rewindConsumer(input: RewindInput): Promise<Rewind | null> {
    this.check()
    const key = eventCursorKey(input.tenantId, input.consumer)
    const current = this.draft.cursors.get(cursorKey(key))
    if ((current === null || current === undefined ? 0 : Number(current)) !== input.expectedSeq) return null
    checkCursorValue(String(input.toSeq))
    this.draft.cursors.set(cursorKey(key), String(input.toSeq))
    const record: Rewind = Object.freeze({
      id: this.ids(),
      seq: ++this.draft.rewindSeq,
      tenantId: input.tenantId,
      consumer: input.consumer,
      fromSeq: input.expectedSeq,
      toSeq: input.toSeq,
      actor: input.actor,
      at: copyDate(input.at),
    })
    this.draft.rewinds.set(record.id, record)
    return record
  }

  async pruneEventsBefore(tenantId: string, olderThan: Date): Promise<PruneEventsResult> {
    this.check()
    if (!Number.isFinite(olderThan.getTime())) throw new Error('olderThan must be a valid date')
    const events = [...this.draft.events.values()]
      .filter((event) => event.tenantId === tenantId)
      .sort((a, b) => a.seq - b.seq)
    const firstRecent = events.find((event) => event.createdAt > olderThan)
    const prefixThrough = firstRecent?.seq === undefined
      ? events.at(-1)?.seq ?? 0
      : firstRecent.seq - 1
    const consumerPositions = [...this.draft.cursors.entries()].flatMap(([storedKey, value]) => {
      const [cursorTenant, network, source] = JSON.parse(storedKey) as string[]
      return cursorTenant === tenantId && network === 'nostro' && source === 'outbox' ? [Number(value)] : []
    })
    const safeThrough = Math.min(prefixThrough, consumerPositions.length === 0 ? prefixThrough : Math.min(...consumerPositions))
    const removed = events.filter((event) => event.seq <= safeThrough && event.createdAt <= olderThan)
    for (const event of removed) this.draft.events.delete(event.id)
    const prunedThrough = Math.max(this.draft.eventPrunedThrough.get(tenantId) ?? 0, removed.at(-1)?.seq ?? 0)
    if (prunedThrough > 0) this.draft.eventPrunedThrough.set(tenantId, prunedThrough)
    return { deleted: removed.length, prunedThrough }
  }

  async insertSchedule(n: NewSchedule): Promise<Schedule> {
    this.check()
    const now = this.now()
    const schedule: Schedule = Object.freeze({
      id: this.ids(),
      tenantId: n.tenantId,
      generatedThrough: null,
      dueAfterDays: n.dueAfterDays ?? 0,
      expiresAfterDays: n.expiresAfterDays ?? null,
      referencePattern: n.referencePattern,
      account: n.account,
      direction: n.direction ?? 'credit',
      amount: n.amount,
      memo: n.memo ?? null,
      payers: Object.freeze([...(n.payers ?? [])]),
      cadence: n.cadence,
      startAt: n.startAt,
      endAt: n.endAt ?? null,
      endedAt: null,
      createdAt: now,
      updatedAt: now,
    })
    this.draft.schedules.set(schedule.id, schedule)
    return schedule
  }

  async advanceSchedule(tenantId: string, id: string, through: Date): Promise<boolean> {
    this.check()
    const sc = this.draft.schedules.get(id)
    if (!sc || sc.tenantId !== tenantId || sc.endedAt || (sc.generatedThrough && sc.generatedThrough >= through)) return false
    this.draft.schedules.set(id, Object.freeze({ ...sc, generatedThrough: through }))
    return true
  }

  async endSchedule(tenantId: string, id: string, endedAt: Date): Promise<Schedule> {
    this.check()
    const sc = this.draft.schedules.get(id)
    if (sc === undefined || sc.tenantId !== tenantId) throw new NotFoundError('expectation', id)
    const next = Object.freeze({ ...sc, endedAt, updatedAt: this.now() })
    this.draft.schedules.set(id, next)
    return next
  }

  async insertExpectations(batch: readonly NewExpectation[]): Promise<Expectation[]> {
    this.check()
    for (let i = 0; i < batch.length; i++) {
      try {
        assertValidNewExpectation(batch[i]!)
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err)
        if (err instanceof ValidationError) throw new ValidationError(`expectation at index ${i}`, msg)
        throw new Error(`expectation at index ${i}: ${msg}`)
      }
    }
    const out: Expectation[] = []
    for (let i = 0; i < batch.length; i++) {
      try {
        out.push(await this.insertExpectationSingle(batch[i]!))
      } catch (err) {
        if (err instanceof ConstraintError) {
          throw new ConstraintError(err.constraint, `expectation at index ${i}: ${err.message}`)
        }
        throw err
      }
    }
    return out
  }

  async insertExpectation(n: NewExpectation): Promise<Expectation> {
    const [created] = await this.insertExpectations([n])
    return created!
  }

  private async insertExpectationSingle(n: NewExpectation): Promise<Expectation> {
    this.check()
    assertValidNewExpectation(n)
    const refKey = key(n.tenantId, n.reference)
    if (this.draft.expectationRefs.has(refKey)) {
      throw new ConstraintError(
        'expectation_reference_unique',
        `reference ${JSON.stringify(n.reference)} already exists in this tenant`,
      )
    }
    let muxedId: bigint | null
    if (n.muxedId === 'issue') {
      let max = 0n
      for (const e of this.draft.expectations.values()) {
        if (e.tenantId === n.tenantId && e.account === n.account && e.muxedId !== null && e.muxedId > max) max = e.muxedId
      }
      muxedId = issueMuxedId(max)
    } else {
      muxedId = n.muxedId ?? null
    }
    if (muxedId !== null) {
      for (const e of this.draft.expectations.values()) {
        if (e.tenantId === n.tenantId && e.account === n.account && e.muxedId === muxedId) {
          throw new ConstraintError(
            'expectation_muxed_id_unique',
            `muxed id ${muxedId.toString()} is already used on account ${n.account}`,
          )
        }
      }
    }
    // Resolve fingerprintSuffix under the transaction's draft state.
    let fingerprintSuffix: bigint | null = null
    if (n.fingerprintSuffix === 'allocate') {
      const taken = new Set<bigint>()
      const openAmounts = new Set<bigint>()
      for (const e of this.draft.expectations.values()) {
        if (
          e.tenantId === n.tenantId &&
          e.account === n.account &&
          e.amount.asset === n.amount.asset &&
          (e.status === 'open' || e.status === 'partially_paid')
        ) {
          if (e.fingerprintSuffix !== null) taken.add(e.fingerprintSuffix)
          if (e.amount.decimals === n.amount.decimals) {
            const allocated = this.allocationsOf('expectationId', e.id).reduce((sum, a) => sum + a.amount.raw, 0n)
            openAmounts.add(e.amount.raw - allocated)
          }
        }
      }
      fingerprintSuffix = pickFingerprintSuffix(n.amount.raw, taken, openAmounts)
    } else if (n.fingerprintSuffix != null) {
      // Check uniqueness among open and part-paid expectations on the same (account, asset).
      for (const e of this.draft.expectations.values()) {
        if (
          e.tenantId === n.tenantId &&
          e.account === n.account &&
          e.amount.asset === n.amount.asset &&
          (e.status === 'open' || e.status === 'partially_paid') &&
          e.fingerprintSuffix === n.fingerprintSuffix
        ) {
          throw new ConstraintError(
            'expectation_fingerprint_unique',
            `fingerprint suffix ${n.fingerprintSuffix.toString()} is already in use on account ${n.account} / asset ${n.amount.asset}`,
          )
        }
      }
      fingerprintSuffix = n.fingerprintSuffix
    }
    const storedAmount = fingerprintedAmount(n.amount, fingerprintSuffix)
    const now = this.now()
    const expectation: Expectation = Object.freeze({
      id: this.ids(),
      tenantId: n.tenantId,
      seq: ++this.draft.seq,
      reference: n.reference,
      account: n.account,
      direction: n.direction ?? 'credit',
      amount: storedAmount,
      muxedId,
      memo: n.memo == null ? null : Object.freeze(storedMemo(n.memo)),
      payers: Object.freeze([...(n.payers ?? [])]),
      dueAt: n.dueAt == null ? null : copyDate(n.dueAt),
      expiresAt: n.expiresAt == null ? null : copyDate(n.expiresAt),
      status: 'open',
      cancelReason: null,
      scheduleId: n.scheduleId ?? null,
      schedulePeriod: n.schedulePeriod ?? null,
      metadata: Object.freeze({ ...(n.metadata ?? {}) }),
      fingerprintSuffix,
      createdAt: now,
      updatedAt: now,
    })
    this.draft.expectations.set(expectation.id, expectation)
    this.draft.expectationRefs.set(refKey, expectation.id)
    addReferenceKeys(this.draft, expectation)
    this.emit(expectationCreated(expectation))
    if (await this.accrualGetMode(n.tenantId)) {
      await this.postAccrualExpectation(
        expectation.id,
        n.tenantId,
        expectation.direction,
        expectation.amount,
        expectation.reference,
      )
    }
    return expectation
  }

  async cancelExpectation(tenantId: string, id: string, reason: string): Promise<Expectation> {
    this.check()
    const e = this.expectation(tenantId, id)
    checkCancel(e, reason)
    const next: Expectation = Object.freeze({
      ...e,
      status: 'cancelled',
      cancelReason: reason,
      updatedAt: this.now(),
    })
    this.draft.expectations.set(id, next)
    this.emit(expectationChanged(next, null))
    await closeExpiry(this, e, next.status)
    if (await this.accrualGetMode(tenantId)) {
      await this.postAccrualExpectation(next.id, tenantId, next.direction, next.amount, next.reference)
    }
    return next
  }

  async amendExpectation(tenantId: string, id: string, changes: ExpectationChanges, reason: string): Promise<Expectation> {
    this.check()
    const e = this.expectation(tenantId, id)
    const allocations = this.allocationsOf('expectationId', e.id)
    let muxedIdTaken = false
    if (changes.muxedId !== undefined && changes.muxedId !== e.muxedId && changes.muxedId !== null) {
      for (const other of this.draft.expectations.values()) {
        if (other.id !== e.id && other.tenantId === tenantId && other.account === e.account && other.muxedId === changes.muxedId) {
          muxedIdTaken = true
          break
        }
      }
    }
    const next = amendExpectationRecord(e, allocations, changes, reason, this.now(), muxedIdTaken)
    this.draft.expectations.set(id, next)
    removeReferenceKeys(this.draft, e)
    addReferenceKeys(this.draft, next)
    this.emit(expectationAmended(next, e, reason))
    await closeExpiry(this, e, next.status, next.expiresAt)
    if (await this.accrualGetMode(tenantId)) {
      await this.postAccrualExpectation(next.id, tenantId, next.direction, next.amount, next.reference)
    }
    return next
  }

  async reverseAllocation(tenantId: string, id: string, reason: string): Promise<Allocation> {
    const { movement, allocation } = await reversalInputs(this, tenantId, id, reason)
    const e = this.expectation(tenantId, allocation.expectationId)
    const now = this.now()
    const reversed = Object.freeze({ ...allocation, reversedAt: now, reversalReason: reason })
    this.draft.allocations.set(id, reversed)
    const status = this.allocationsOf('expectationId', e.id).length ? 'partially_paid' : 'open'
    const updated: Expectation = Object.freeze({ ...e, status, updatedAt: now })
    this.draft.expectations.set(e.id, updated)
    this.emit(allocationReversed(reversed, updated, movement))
    return reversed
  }

  async allocate(n: NewAllocation): Promise<Allocation> {
    this.check()
    assertValidNewAllocation(n)
    const m = this.movement(n.tenantId, n.movementId)
    const e = this.expectation(n.tenantId, n.expectationId)

    const status = checkAllocation(
      n,
      m,
      e,
      this.allocationsOf('movementId', m.id),
      this.allocationsOf('expectationId', e.id),
      refundCoverage(
        m,
        await this.listRefundLinks({
          tenantId: n.tenantId,
          movementIds: [m.id],
        }),
      ),
    )

    const now = this.now()
    const allocation: Allocation = Object.freeze({
      id: this.ids(),
      tenantId: n.tenantId,
      movementId: m.id,
      expectationId: e.id,
      amount: n.amount,
      strategy: n.strategy,
      score: n.score ?? null,
      decision: n.decision ?? null,
      createdAt: now,
    })
    this.draft.allocations.set(allocation.id, allocation)
    const updated: Expectation = Object.freeze({
      ...e,
      status,
      updatedAt: now,
    })
    this.draft.expectations.set(e.id, updated)
    if (status !== e.status) this.emit(expectationChanged(updated, allocation))
    await closeExpiry(this, e, status)
    return allocation
  }

  async recordDecision(n: NewDecisionSnapshot): Promise<DecisionRecord> {
    this.check()
    const record: DecisionRecord = Object.freeze({
      tenantId: n.tenantId,
      movementId: n.movementId,
      seq: this.draft.seq++,
      decidedAt: n.decidedAt,
      snapshot: n.snapshot,
    })
    this.draft.decisions.set(decisionKey(n.tenantId, n.movementId), record)
    return record
  }

  async postJournalEntry(n: NewJournalEntry): Promise<JournalEntry> {
    this.check()
    assertValidNewJournalEntry(n)
    const period = await this.lockJournalPeriod(n.tenantId)
    const movement = n.movementId == null ? null : this.movement(n.tenantId, n.movementId)
    if (n.reversesEntryId != null) {
      const [target] = await this.listJournalEntries({
        tenantId: n.tenantId,
        entryId: n.reversesEntryId,
      })
      if (target === undefined) throw new NotFoundError('journal_entry', n.reversesEntryId)
      if (target.kind !== 'manual' || target.reversesEntryId !== null) {
        throw new ValidationError('reversesEntryId', 'only unreversed manual entries can be reversed')
      }
      if (
        (
          await this.listJournalEntries({
            tenantId: n.tenantId,
            reversesEntryId: n.reversesEntryId,
          })
        ).length > 0
      ) {
        throw new ConstraintError('journal_already_reversed', `journal entry ${target.id} has already been reversed`)
      }
    }
    const existing =
      movement !== null
        ? await this.listJournalEntries({
            tenantId: n.tenantId,
            movementId: movement.id,
          })
        : n.expectationId == null
          ? []
          : await this.listJournalEntries({
              tenantId: n.tenantId,
              expectationId: n.expectationId,
            })
    const now = this.now()
    const entryToPost = { ...n, effectiveAt: n.effectiveAt ?? now }
    checkJournalEntry(entryToPost, movement, existing, period?.through ?? null)
    for (const line of n.lines) {
      if (line.expectationId != null) this.expectation(n.tenantId, line.expectationId)
      if (line.exceptionId != null) {
        const x = this.draft.exceptions.get(line.exceptionId)
        if (x === undefined || x.tenantId !== n.tenantId) throw new NotFoundError('exception', line.exceptionId)
      }
    }
    if (n.expectationId != null) this.expectation(n.tenantId, n.expectationId)
    const entry: JournalEntry = Object.freeze({
      id: this.ids(),
      tenantId: n.tenantId,
      seq: ++this.draft.journalSeq,
      movementId: movement?.id ?? null,
      expectationId: n.expectationId ?? null,
      reversesEntryId: n.reversesEntryId ?? null,
      postingNo: n.postingNo ?? null,
      kind: n.kind,
      effectiveAt: copyDate(entryToPost.effectiveAt),
      postedAt: now,
      description: n.description,
      lines: Object.freeze(
        n.lines.map((l) => {
          const dimensions =
            l.dimensions ??
            (l.expectationId == null ? null : { ...this.expectation(n.tenantId, l.expectationId).metadata })
          return Object.freeze({
            account: l.account,
            entityId: l.entityId ?? movement?.entityId ?? null,
            dimensions: dimensions === null ? null : Object.freeze({ ...dimensions }),
            role: l.role,
            side: l.side,
            amount: l.amount,
            expectationId: l.expectationId ?? null,
            exceptionId: l.exceptionId ?? null,
          })
        }),
      ),
    })
    this.draft.journal.set(entry.id, entry)
    if (movement !== null) {
      this.draft.journalByMovement.set(movement.id, [...(this.draft.journalByMovement.get(movement.id) ?? []), entry.id])
    }
    this.emit(journalPosted(entry))
    return entry
  }

  async openException(n: NewException): Promise<ExceptionRecord> {
    this.check()
    assertValidNewException(n)
    if (n.movementId != null) this.movement(n.tenantId, n.movementId)
    if (n.expectationId != null) this.expectation(n.tenantId, n.expectationId)
    const record: ExceptionRecord = Object.freeze({
      id: this.ids(),
      tenantId: n.tenantId,
      seq: ++this.draft.seq,
      code: n.code,
      status: 'open',
      movementId: n.movementId ?? null,
      expectationId: n.expectationId ?? null,
      account: n.account ?? null,
      amount: n.amount ?? null,
      detail: n.detail,
      evidence: n.evidence ?? null,
      openedAt: this.now(),
      resolvedAt: null,
      resolutionNote: null,
    })
    this.draft.exceptions.set(record.id, record)
    this.emit(exceptionChanged(record))
    return record
  }

  async resolveException(tenantId: string, id: string, resolution: Resolution): Promise<ExceptionRecord> {
    this.check()
    const e = this.draft.exceptions.get(id)
    if (e === undefined || e.tenantId !== tenantId) throw new NotFoundError('exception', id)
    checkResolution(e, resolution)
    const next: ExceptionRecord = Object.freeze({
      ...e,
      status: resolution.status,
      resolvedAt: this.now(),
      resolutionNote: resolution.note,
    })
    this.draft.exceptions.set(id, next)
    this.emit(exceptionChanged(next))
    return next
  }

  async postAccrualExpectation(expectationId: string, tenantId: string, direction: Direction, amount: Money, reference: string): Promise<void> {
    await postAccrual(this, expectationId, tenantId, direction, amount, reference)
  }

  async accrualSetMode(tenantId: string, active: boolean): Promise<void> {
    this.check()
    if (active) this.draft.accrualModes.add(tenantId)
    else this.draft.accrualModes.delete(tenantId)
  }

  async linkRefund(tenantId: string, creditMovementId: string, refundMovementId: string): Promise<RefundLink> {
    this.check()
    const [existing] = await this.listRefundLinks({
      tenantId,
      refundMovementId,
    })
    if (existing) {
      if (existing.creditMovementId !== creditMovementId) throw new ConstraintError('refund_invalid','refund already linked to another credit')
      return existing
    }
    const parts = await refundParts(this, tenantId, creditMovementId, refundMovementId)
    const link = Object.freeze({
      id: this.ids(),
      ...parts,
      createdAt: this.now(),
    })
    this.draft.refunds.set(link.id, link)
    return link
  }

  async insertValuations(batch: readonly NewMovementValuation[]): Promise<void> {
    this.check()
    const now = this.now()
    for (const n of batch) {
      this.movement(n.tenantId, n.movementId)
      const k = `${n.tenantId}:${n.movementId}`
      if (this.draft.valuations.has(k)) continue
      const v: MovementValuation = Object.freeze({
        movementId: n.movementId,
        tenantId: n.tenantId,
        reportingAsset: n.reportingAsset,
        priceNumerator: n.priceNumerator,
        priceDenominator: n.priceDenominator,
        priceSource: n.priceSource,
        priceTimestamp: copyDate(n.priceTimestamp),
        value: n.value,
        valuedAt: n.valuedAt ? copyDate(n.valuedAt) : now,
      })
      this.draft.valuations.set(k, v)
    }
  }

  // Issue #246: Webhook retry state write methods
  async setWebhookRetryState(tenantId: string, consumer: string, state: import('./store.js').WebhookRetryState): Promise<void> {
    this.check()
    const frozen = Object.freeze({
      ...state,
      nextAttemptAt: copyDate(state.nextAttemptAt),
    })
    this.draft.webhookRetryStates.set(key(tenantId, consumer), frozen)
  }

  async clearWebhookRetryState(tenantId: string, consumer: string): Promise<void> {
    this.check()
    this.draft.webhookRetryStates.delete(key(tenantId, consumer))
  }

  async parkEvent(tenantId: string, consumer: string, eventSeq: number, reason: string): Promise<import('./store.js').ParkedEvent> {
    this.check()
    const id = this.ids()
    const parked: import('./store.js').ParkedEvent = Object.freeze({
      id,
      tenantId,
      consumer,
      eventSeq,
      parkedAt: this.now(),
      parkedReason: reason,
      refusalCount: 1,
    })
    this.draft.parkedEvents.set(id, parked)
    return parked
  }

  async unparkEvent(tenantId: string, consumer: string, eventSeq: number): Promise<void> {
    this.check()
    for (const [id, parked] of this.draft.parkedEvents) {
      if (parked.tenantId === tenantId && parked.consumer === consumer && parked.eventSeq === eventSeq) {
        this.draft.parkedEvents.delete(id)
        return
      }
    }
  }

  async clearParkedEventsBeforeSeq(tenantId: string, consumer: string, seq: number): Promise<void> {
    this.check()
    const toDelete: string[] = []
    for (const [id, parked] of this.draft.parkedEvents) {
      if (parked.tenantId === tenantId && parked.consumer === consumer && parked.eventSeq < seq) {
        toDelete.push(id)
      }
    }
    for (const id of toDelete) {
      this.draft.parkedEvents.delete(id)
    }
  }

  // Issue #249: Idempotency key write methods
  async setIdempotencyKey(ikey: import('./store.js').IdempotencyKey): Promise<void> {
    this.check()
    const frozen = Object.freeze({
      ...ikey,
      createdAt: copyDate(ikey.createdAt),
      expiresAt: copyDate(ikey.expiresAt),
    })
    this.draft.idempotencyKeys.set(key(ikey.tenantId, ikey.fingerprint), frozen)
  }

  async pruneIdempotencyKeys(before: Date): Promise<number> {
    this.check()
    const toDelete: string[] = []
    for (const [k, ikey] of this.draft.idempotencyKeys) {
      if (ikey.expiresAt <= before) {
        toDelete.push(k)
      }
    }
    for (const k of toDelete) {
      this.draft.idempotencyKeys.delete(k)
    }
    return toDelete.length
  }
}

export class MemoryStore extends MemoryReader implements LoadableStore, TenantAdminStore {
  private committed: State = emptyState()
  private tail: Promise<unknown> = Promise.resolve()
  private readonly ids: () => string
  private readonly now: () => Date

  constructor(options: MemoryStoreOptions = {}) {
    super()
    this.ids = options.ids ?? (() => globalThis.crypto.randomUUID())
    this.now = options.now ?? (() => new Date())
  }

  async postAccrualExpectation(expectationId: string, tenantId: string, direction: Direction, amount: Money, reference: string): Promise<void> {
    await this.transaction(tx => tx.postAccrualExpectation(expectationId, tenantId, direction, amount, reference))
  }

  private readonly exportBatches = new Map<string, ExportBatch[]>()
  private readonly tenantRemovals: TenantRemovalRecord[] = []

  async exportGetMark(tenantId: string, destination: string): Promise<string | null> {
    const list = this.exportBatches.get(key(tenantId, destination)) ?? []
    return list.length === 0 ? null : String(list[list.length - 1]!.lastSeq)
  }

  async exportSetMark(tenantId: string, destination: string, lastSeq: number): Promise<void> {
    const list = this.exportBatches.get(key(tenantId, destination)) ?? []
    const last = list[list.length - 1]
    await this.exportClaimBatch({
      tenantId, destination, number: last === undefined ? 1 : last.number + 1, format: '',
      firstSeq: (last?.lastSeq ?? 0) + 1, lastSeq, entityId: null, lineCount: 0, totals: {}, checksum: '',
    })
  }

  async exportClaimBatch(batch: NewExportBatch): Promise<ExportBatch | null> {
    const k = key(batch.tenantId, batch.destination)
    const list = this.exportBatches.get(k) ?? []
    if (list.some((b) => b.number === batch.number)) return null
    const { tenantId: _tenant, ...rest } = batch
    const stored: ExportBatch = {
      ...rest,
      totals: { ...batch.totals },
      createdAt: this.now(),
    }
    this.exportBatches.set(
      k,
      [...list, stored].sort((a, b) => a.number - b.number),
    )
    return { ...stored, totals: { ...stored.totals } }
  }

  async exportListBatches(tenantId: string, destination?: string): Promise<ExportBatch[]> {
    return [...this.exportBatches.entries()]
      .filter(([k]) => { const [t, d] = JSON.parse(k) as [string, string]; return t === tenantId && (destination === undefined || d === destination) })
      .flatMap(([, list]) => list)
      .sort((a, b) => a.destination.localeCompare(b.destination) || a.number - b.number)
      .map((b) => ({ ...b, totals: { ...b.totals } }))
  }

  protected snapshot(): State {
    return this.committed
  }

  transaction<T>(fn: (tx: StoreTx) => Promise<T>): Promise<T> {
    const run = this.tail.then(async () => {
      const tx = new MemoryTx(cloneState(this.committed), this.ids, this.now)
      try {
        const result = await fn(tx)
        const oldEventSeq = this.committed.eventSeq
        this.committed = tx.draft
        // Issue #248: Notify listeners of new events after commit
        if (tx.draft.eventSeq > oldEventSeq) {
          // Find the events that were added in this transaction
          for (const event of tx.draft.events.values()) {
            if (event.seq > oldEventSeq) {
              this.notifyEventListeners(event.tenantId, event.seq)
            }
          }
        }
        return result
      } finally {
        tx.close()
      }
    })
    // The next transaction waits for this one whether it commits or not.
    this.tail = run.catch(() => undefined)
    return run
  }

  async loadRecords(
    tenantId: string,
    records: AsyncIterable<DumpRecord> | Iterable<DumpRecord>,
  ): Promise<Record<string, number>> {
    return this.transaction(async (tx) => {
      const mtx = tx as MemoryTx
      const draft = mtx.draft
      const hasTenant =
        [...draft.movements.values()].some((r) => r.tenantId === tenantId) ||
        [...draft.expectations.values()].some((r) => r.tenantId === tenantId) ||
        [...draft.exceptions.values()].some((r) => r.tenantId === tenantId) ||
        [...draft.events.values()].some((r) => r.tenantId === tenantId) ||
        [...draft.journal.values()].some((r) => r.tenantId === tenantId) ||
        [...draft.entities.values()].some((r) => r.tenantId === tenantId) ||
        [...draft.watched.values()].some((r) => r.tenantId === tenantId)
      if (hasTenant) {
        throw new Error(`Tenant ${tenantId} already exists and has records; load refuses non-empty tenants.`)
      }

      const counts: Record<string, number> = {}
      const eventSeqMap = new Map<number, number>()
      const journalSeqMap = new Map<number, number>()
      const deferredCursors: { network: string; source: string; account: string; value: string }[] = []
      const deferredAttempts: Extract<DumpRecord, { kind: 'delivery_attempt' }>['data'][] = []
      const deferredRewinds: Extract<DumpRecord, { kind: 'rewind' }>['data'][] = []
      const deferredParked: Extract<DumpRecord, { kind: 'parked_event' }>['data'][] = []
      const deferredBatches: Extract<DumpRecord, { kind: 'export_batch' }>['data'][] = []
      let deferredPruneThrough: number | null = null

      for await (const rec of records) {
        counts[rec.kind] = (counts[rec.kind] ?? 0) + 1
        switch (rec.kind) {
          case 'entity':
            draft.entities.set(entityKey({ tenantId, id: rec.data.id }), Object.freeze({ ...rec.data, tenantId }))
            break
          case 'account_entity':
            draft.accountEntities.set(
              accountEntityKey({ tenantId, network: rec.data.network, account: rec.data.account }),
              Object.freeze({ ...rec.data, tenantId }),
            )
            break
          case 'account_opening':
            draft.accountOpenings.set(
              openingKey({ tenantId, network: rec.data.network, account: rec.data.account }),
              Object.freeze({ ...rec.data, tenantId }),
            )
            break
          case 'watched_account':
            draft.watched.set(
              key(tenantId, rec.data.account),
              Object.freeze({ ...rec.data, tenantId }),
            )
            break
          case 'sync_state':
            draft.syncState.set(
              key(tenantId, rec.data.network, rec.data.source, rec.data.account),
              Object.freeze({ ...rec.data, tenantId }),
            )
            break
          case 'schedule':
            draft.schedules.set(rec.data.id, Object.freeze({ ...rec.data, tenantId }))
            break
          case 'expectation': {
            const newSeq = ++draft.seq
            const exp = Object.freeze({ ...rec.data, tenantId, seq: newSeq })
            draft.expectations.set(exp.id, exp)
            draft.expectationRefs.set(key(tenantId, exp.reference), exp.id)
            addReferenceKeys(draft, exp)
            break
          }
          case 'movement': {
            const newSeq = ++draft.seq
            const mov = Object.freeze({ ...rec.data, tenantId, seq: newSeq })
            draft.movements.set(mov.id, mov)
            draft.movementKeys.set(movementKey(mov), mov.id)
            break
          }
          case 'allocation': {
            const newSeq = ++draft.seq
            const alloc = Object.freeze({ ...rec.data, tenantId, seq: newSeq })
            draft.allocations.set(alloc.id, alloc)
            break
          }
          case 'exception': {
            const newSeq = ++draft.seq
            const ex = Object.freeze({ ...rec.data, tenantId, seq: newSeq })
            draft.exceptions.set(ex.id, ex)
            break
          }
          case 'decision': {
            const newSeq = ++draft.seq
            draft.decisions.set(decisionKey(tenantId, rec.data.movementId), Object.freeze({ ...rec.data, tenantId, seq: newSeq }))
            break
          }
          case 'internal_transfer_link':
            {
              const link = Object.freeze({ ...rec.data, tenantId })
              draft.internalTransferLinks.set(internalTransferKey(link), link)
            }
            break
          case 'movement_source_record':
            await tx.insertMovementSourceRecords([{ ...rec.data, tenantId }])
            break
          case 'refund_link':
            draft.refunds.set(rec.data.id, Object.freeze({ ...rec.data, tenantId }))
            break
          case 'movement_valuation':
            draft.valuations.set(`${tenantId}:${rec.data.movementId}`, Object.freeze({ ...rec.data, tenantId }))
            break
          case 'journal_period':
            draft.periodActions = [
              ...draft.periodActions,
              Object.freeze({ tenantId, action: 'close' as const, through: copyDate(rec.data.through), note: rec.data.note, reason: null, acceptedOpen: null, blockerCounts: Object.freeze({}), at: copyDate(rec.data.closedAt) }),
            ]
            break
          case 'journal_entry': {
            const newSeq = ++draft.journalSeq
            journalSeqMap.set(rec.data.seq, newSeq)
            const entry = Object.freeze({ ...rec.data, tenantId, seq: newSeq })
            draft.journal.set(entry.id, entry)
            if (entry.movementId !== null) {
              draft.journalByMovement.set(entry.movementId, [...(draft.journalByMovement.get(entry.movementId) ?? []), entry.id])
            }
            break
          }
          case 'export_batch':
            deferredBatches.push(rec.data)
            break
          case 'accrual_mode':
            // The memory store has no accrual mode (accrualGetMode is always false), so it cannot hold this tenant faithfully.
            if (rec.data.enabled) throw new Error(`Tenant ${tenantId} uses accrual mode, which the memory store does not support.`)
            break
          case 'event': {
            const newSeq = ++draft.eventSeq
            eventSeqMap.set(rec.data.seq, newSeq)
            draft.events.set(rec.data.id, Object.freeze({ ...rec.data, tenantId, seq: newSeq }))
            break
          }
          case 'event_prune_state':
            deferredPruneThrough = rec.data.prunedThrough
            break
          case 'cursor':
            deferredCursors.push(rec.data)
            break
          case 'delivery_attempt':
            deferredAttempts.push(rec.data)
            break
          case 'rewind':
            deferredRewinds.push(rec.data)
            break
          case 'webhook_retry_state':
            draft.webhookRetryStates.set(key(tenantId, rec.data.consumer), Object.freeze({ ...rec.data, tenantId }))
            break
          case 'parked_event':
            deferredParked.push(rec.data)
            break
        }
      }

      const mapEventSeq = eventSeqMapper(eventSeqMap)

      if (deferredPruneThrough !== null) {
        draft.eventPrunedThrough.set(tenantId, mapEventSeq(deferredPruneThrough))
      }
      for (const c of deferredCursors) {
        const val = isOutboxCursor(c) ? String(mapEventSeq(Number(c.value))) : c.value
        draft.cursors.set(key(tenantId, c.network, c.source, c.account), val)
      }
      for (const a of oldestFirst(deferredAttempts)) {
        const newSeq = ++draft.deliveryAttemptSeq
        draft.deliveryAttempts.set(a.id, Object.freeze({ ...a, tenantId, seq: newSeq, eventSeq: mapEventSeq(a.eventSeq) }))
      }
      for (const r of oldestFirst(deferredRewinds)) {
        draft.rewinds.set(r.id, Object.freeze({ ...r, tenantId, seq: ++draft.rewindSeq, fromSeq: mapEventSeq(r.fromSeq), toSeq: mapEventSeq(r.toSeq) }))
      }
      for (const p of deferredParked) {
        draft.parkedEvents.set(p.id, Object.freeze({ ...p, tenantId, eventSeq: mapEventSeq(p.eventSeq) }))
      }
      await verifyLoadedMovements(tx, tenantId)
      // Export batches live outside the transactional state, so record them only once the load has verified.
      for (const b of deferredBatches) {
        const k = key(tenantId, b.destination)
        const list = this.exportBatches.get(k) ?? []
        const mapped = {
          ...b,
          firstSeq: journalSeqMap.get(b.firstSeq) ?? b.firstSeq,
          lastSeq: journalSeqMap.get(b.lastSeq) ?? b.lastSeq,
          totals: { ...b.totals },
        }
        this.exportBatches.set(k, [...list, mapped])
      }

      return counts
    })
  }

  async listTenants(): Promise<TenantSummary[]> {
    const s = this.committed
    const stats = new Map<string, { movements: number; journalEntries: number; openExceptions: number; first: number | null; last: number | null }>()
    const touch = (tenantId: string, at?: Date | null) => {
      let entry = stats.get(tenantId)
      if (entry === undefined) {
        entry = { movements: 0, journalEntries: 0, openExceptions: 0, first: null, last: null }
        stats.set(tenantId, entry)
      }
      if (at !== undefined && at !== null) {
        const ms = at.getTime()
        if (entry.first === null || ms < entry.first) entry.first = ms
        if (entry.last === null || ms > entry.last) entry.last = ms
      }
      return entry
    }

    for (const r of s.movements.values()) {
      const e = touch(r.tenantId, r.createdAt)
      e.movements += 1
    }
    for (const r of s.journal.values()) {
      const e = touch(r.tenantId, r.postedAt)
      e.journalEntries += 1
    }
    for (const r of s.exceptions.values()) {
      const e = touch(r.tenantId, r.openedAt)
      if (r.status === 'open') e.openExceptions += 1
      if (r.resolvedAt !== null) touch(r.tenantId, r.resolvedAt)
    }
    for (const r of s.expectations.values()) {
      touch(r.tenantId, r.createdAt)
      touch(r.tenantId, r.updatedAt)
    }
    for (const r of s.allocations.values()) touch(r.tenantId, r.createdAt)
    for (const r of s.decisions.values()) touch(r.tenantId, r.decidedAt)
    for (const r of s.events.values()) touch(r.tenantId, r.createdAt)
    for (const r of s.schedules.values()) touch(r.tenantId, r.createdAt)
    for (const r of s.entities.values()) touch(r.tenantId, r.createdAt)
    for (const r of s.accountEntities.values()) touch(r.tenantId, r.createdAt)
    for (const r of s.accountOpenings.values()) touch(r.tenantId, r.createdAt)
    for (const r of s.internalTransferLinks.values()) touch(r.tenantId, r.createdAt)
    for (const r of s.refunds.values()) touch(r.tenantId, r.createdAt)
    for (const r of s.valuations.values()) touch(r.tenantId, r.valuedAt)
    for (const r of s.apiKeys.values()) touch(r.tenantId, r.createdAt)
    for (const r of s.watched.values()) touch(r.tenantId, r.addedAt)
    for (const r of s.discoveryRules.values()) touch(r.tenantId, r.createdAt)
    for (const r of s.walletLimits.values()) touch(r.tenantId, r.createdAt)
    for (const r of s.syncState.values()) touch(r.tenantId, r.lastAttemptAt)
    for (const r of s.deliveryAttempts.values()) touch(r.tenantId, r.at)
    for (const r of s.rewinds.values()) touch(r.tenantId, r.at)
    for (const r of s.periodActions) touch(r.tenantId, r.at)
    for (const k of s.cursors.keys()) touch((JSON.parse(k) as string[])[0]!)
    for (const t of s.eventPrunedThrough.keys()) touch(t)
    for (const [k, list] of this.exportBatches) {
      const [t] = JSON.parse(k) as [string, string]
      for (const b of list) touch(t, b.createdAt)
    }

    return [...stats.entries()]
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([tenantId, e]) => ({
        tenantId,
        movements: e.movements,
        journalEntries: e.journalEntries,
        openExceptions: e.openExceptions,
        firstActivity: e.first === null ? null : new Date(e.first),
        lastActivity: e.last === null ? null : new Date(e.last),
      }))
  }

  async removeTenant(input: RemoveTenantInput): Promise<TenantRemovalRecord> {
    validateRemoveTenantInput(input)
    const { tenantId, actor, reason, dryRun } = input
    const run = this.tail.then(async () => {
      const draft = cloneState(this.committed)
      const watchedAccounts = [...draft.watched.values()]
        .filter((w) => w.tenantId === tenantId)
        .map((w) => w.account)
        .sort()
      const activeApiKeys = [...draft.apiKeys.values()]
        .filter((k) => k.tenantId === tenantId && k.revokedAt === null)
        .map((k) => ({ id: k.id, label: k.label }))
        .sort((a, b) => a.id.localeCompare(b.id))
      const blockers = { watchedAccounts, activeApiKeys }

      const counts: Record<string, number> = {}
      const addCount = (table: string, n: number) => {
        counts[table] = n
      }
      const dropMapValues = <V extends { readonly tenantId: string }>(table: string, map: Map<string, V>) => {
        let n = 0
        for (const [k, v] of map) {
          if (v.tenantId === tenantId) {
            map.delete(k)
            n += 1
          }
        }
        addCount(table, n)
      }
      const dropMapByTenantPrefix = <V>(table: string, map: Map<string, V>) => {
        let n = 0
        for (const k of map.keys()) {
          const [t] = JSON.parse(k) as string[]
          if (t === tenantId) {
            map.delete(k)
            n += 1
          }
        }
        addCount(table, n)
      }

      let journalLines = 0
      for (const j of draft.journal.values()) {
        if (j.tenantId === tenantId) journalLines += j.lines.length
      }
      addCount('journal_lines', journalLines)

      const removedMovementIds = new Set<string>()
      for (const m of draft.movements.values()) {
        if (m.tenantId === tenantId) removedMovementIds.add(m.id)
      }
      for (const mid of removedMovementIds) draft.journalByMovement.delete(mid)

      dropMapValues('journal_entries', draft.journal)
      const beforePeriod = draft.periodActions.length
      draft.periodActions = draft.periodActions.filter((p) => p.tenantId !== tenantId)
      addCount('journal_period_actions', beforePeriod - draft.periodActions.length)
      dropMapValues('refund_links', draft.refunds)
      dropMapValues('internal_transfer_links', draft.internalTransferLinks)
      dropMapValues('movement_valuations', draft.valuations)
      dropMapValues('decisions', draft.decisions)
      dropMapValues('allocations', draft.allocations)
      dropMapValues('exceptions', draft.exceptions)

      let refIndexCount = 0
      for (const [k, ids] of draft.expectationKeys) {
        const [t] = JSON.parse(k) as string[]
        if (t === tenantId) {
          refIndexCount += ids.length
          draft.expectationKeys.delete(k)
        }
      }
      addCount('expectation_reference_index', refIndexCount)
      dropMapByTenantPrefix('__expectation_refs__', draft.expectationRefs)
      delete counts['__expectation_refs__']
      dropMapByTenantPrefix('__movement_keys__', draft.movementKeys)
      delete counts['__movement_keys__']

      let sourceLinks = 0
      for (const mid of removedMovementIds) {
        sourceLinks += draft.movementSourceRecords.get(mid)?.size ?? 0
        draft.movementSourceRecords.delete(mid)
      }
      addCount('movement_source_records', sourceLinks)
      dropMapValues('source_records', draft.sourceRecords)
      dropMapValues('movements', draft.movements)
      dropMapValues('expectations', draft.expectations)
      dropMapValues('schedules', draft.schedules)
      dropMapValues('account_entities', draft.accountEntities)
      dropMapValues('entities', draft.entities)
      dropMapValues('account_openings', draft.accountOpenings)
      dropMapValues('events', draft.events)
      const hadPrune = draft.eventPrunedThrough.delete(tenantId)
      addCount('event_prune_state', hadPrune ? 1 : 0)
      dropMapValues('webhook_delivery_attempts', draft.deliveryAttempts)
      dropMapValues('webhook_rewinds', draft.rewinds)
      dropMapValues('webhook_retry_states', draft.webhookRetryStates)
      dropMapValues('webhook_parked_events', draft.parkedEvents)
      dropMapByTenantPrefix('cursors', draft.cursors)

      let batchCount = 0
      const batchKeysToDelete: string[] = []
      for (const [k, list] of this.exportBatches) {
        const [t] = JSON.parse(k) as [string, string]
        if (t === tenantId) {
          batchCount += list.length
          batchKeysToDelete.push(k)
        }
      }
      addCount('export_batches', batchCount)
      addCount('exports', 0)
      addCount('accrual_modes', 0)
      dropMapValues('wallet_limits', draft.walletLimits)
      dropMapValues('discovery_rules', draft.discoveryRules)
      dropMapByTenantPrefix('ignored_discovered_accounts', draft.ignoredDiscovered)
      dropMapValues('sync_state', draft.syncState)
      dropMapValues('watched_accounts', draft.watched)
      dropMapValues('api_keys', draft.apiKeys)
      dropMapValues('idempotency_keys', draft.idempotencyKeys)

      const now = this.now()
      const id = this.ids()
      if (dryRun) {
        return {
          id,
          tenantId,
          removedAt: now,
          actor,
          reason,
          counts,
          blockers,
        }
      }

      assertNoRemovalBlockers(tenantId, blockers)

      const record: TenantRemovalRecord = Object.freeze({
        id,
        tenantId,
        removedAt: now,
        actor,
        reason,
        counts: Object.freeze({ ...counts }),
      })
      for (const k of batchKeysToDelete) this.exportBatches.delete(k)
      this.committed = draft
      this.tenantRemovals.push(record)
      return record
    })
    this.tail = run.catch(() => undefined)
    return run
  }

  /** Audit records written by `removeTenant()`. */
  listTenantRemovals(): readonly TenantRemovalRecord[] {
    return this.tenantRemovals.map((r) => ({ ...r, counts: { ...r.counts } }))
  }

  // Issue #248: Watch for new events
  private eventListeners = new Set<(tenantId: string, seq: number) => void>()

  watchEvents(listener: (tenantId: string, seq: number) => void): () => void {
    this.eventListeners.add(listener)
    return () => this.eventListeners.delete(listener)
  }

  private notifyEventListeners(tenantId: string, seq: number): void {
    for (const listener of this.eventListeners) {
      // Run listeners async to avoid blocking transaction
      Promise.resolve().then(() => listener(tenantId, seq)).catch(() => {})
    }
  }

  async close(): Promise<void> {
    this.eventListeners.clear()
  }
}
