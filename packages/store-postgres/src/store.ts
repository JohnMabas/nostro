/**
 * A `Store` on PostgreSQL.
 *
 * Every rule comes from `nostro`'s shared store rules; this file only makes
 * the reads those rules depend on safe under concurrency. Rows a write
 * depends on are locked with `SELECT … FOR UPDATE` inside the transaction, so
 * two workers allocating against one expectation serialise on its row, and
 * a cursor read inside a transaction locks the cursor's row (creating it if
 * absent) until that transaction ends.
 *
 * Isolation is PostgreSQL's default, READ COMMITTED. Statements after a lock
 * wait see what the other transaction committed, which is exactly what the
 * over-allocation and compare-and-set checks need.
 */
import { randomUUID } from 'node:crypto'
import { AsyncLocalStorage } from 'node:async_hooks'
import pg from 'pg'
import type { Pool, PoolClient, QueryResultRow } from 'pg'
import { EventHistoryPrunedError, parseAsset } from '@nostro-labs/nostro'
import type {
  ExportBatch,
  NewExportBatch,
  AccountEntity,
  AccountEntityQuery,
  AccountOpening,
  AccountOpeningQuery,
  ApiKeyRow,
  ApiWriteAuditEntry,
  ApiWriteQuery,
  ApiWriteRow,
  NewApiKeyRow,
  NewApiWriteRow,
  SyncStateRow,
  WatchedAccountRow,
  Allocation,
  AllocationQuery,
  ClaimableBalance,
  ClaimableBalanceQuery,
  ClaimableUpsertResult,
  ClaimableStatus,
  SumAllocationsQuery,
  CursorKey,
  DecisionQuery,
  NewSchedule,
  Schedule,
  ScheduleQuery,
  DecisionRecord,
  MovementConfirmation,
  MovementConfirmationQuery,
  NewClaimableBalance,
  NewMovementConfirmation,
  NewTokenRegistration,
  TokenQuery,
  TokenRegistration,
  DeliveryAttempt,
  DeliveryAttemptQuery,
  Disposition,
  Direction,
  Entity,
  EntityQuery,
  EventQuery,
  ExceptionQuery,
  ExceptionRecord,
  Expectation,
  ExpectationChanges,
  ExpectationQuery,
  InsertMovementsResult,
  InternalTransferLink,
  InternalTransferQuery,
  JournalEntry,
  JournalPeriod,
  JournalPeriodAction,
  JournalQuery,
  Json,
  Memo,
  MigratableStore,
  Movement,
  MovementConflict,
  MovementQuery,
  AssetId,
  DiscoveryRule,
  NewDiscoveryRule,
  WalletLimit,
  NewWalletLimit,
  WalletLimitQuery,
  NewAccountEntity,
  NewAccountOpening,
  NewAllocation,
  NewDecisionSnapshot,
  NewEntity,
  NewInternalTransferLink,
  NewException,
  NewExpectation,
  NewJournalEntry,
  NewJournalLine,
  NewMovement,
  NewDeliveryAttempt,
  NewOutboxEvent,
  OutboxEvent,
  Rewind,
  WebhookRetryState,
  ParkedEvent,
  IdempotencyKey,
  RewindInput,
  RewindQuery,
  PruneEventsResult,
  RefundLink,
  RefundQuery,
  Resolution,
  SchemaVersion,
  StoreReader,
  StoreTx,
  MovementValuation,
  NewMovementValuation,
  SourceRecord,
  MovementSourceRecord,
  NetworkPin,
  ValuationQuery,
  RemoveTenantInput,
  TenantAdminStore,
  TenantRemovalRecord,
  TenantSummary,
} from '@nostro-labs/nostro'
import {
  TENANT_DELETE_ORDER,
  movementOrder,
  assertNoRemovalBlockers,
  validateRemoveTenantInput,
} from '@nostro-labs/nostro'
import {
  refundParts,
  refundCoverage,
  refundLinkFromRow,
  postAccrual,
  Money,
  ConstraintError,
  NotFoundError,
  TransactionClosedError,
  ValidationError,
  assertValidNewAccountEntity,
  assertValidNewAccountOpening,
  assertValidNewAllocation,
  assertValidNewEntity,
  assertValidNewInternalTransferLink,
  assertValidNewException,
  assertValidNewExpectation,
  assertValidNewJournalEntry,
  assertValidNewMovement,
  assertValidNewClaimableBalance,
  assertValidConfirmationStatus,
  assertValidNewDiscoveryRule,
  assertValidNewToken,
  assertValidNewWalletLimit,
  DELIVERY_ATTEMPT_LIMIT,
  DELIVERY_ATTEMPT_TTL_MS,
  eventCursorKey,
  amendExpectationRecord,
  checkAllocation,
  allocationReversed, reversalInputs,
  checkCancel,
  closeExpiry,
  checkCursorValue,
  checkDisposition,
  checkJournalEntry,
  checkJournalPeriodClose,
  checkJournalPeriodReopen,
  checkResolution,
  claimableBalanceWaiting,
  exceptionChanged,
  fingerprintedAmount,
  issueMuxedId,
  pickFingerprintSuffix,
  expectationAmended,
  expectationChanged,
  expectationCreated,
  expectationReferenceKeys,
  journalPosted,
  movementDecided,
  movementRecorded,
  sameFacts,
  SchemaCheckResult,
  SchemaChecksumError,
  SchemaManifest,
  SchemaTableManifest,
  SchemaVersionError,
  compareSchemaManifest,
  verifyLoadedMovements,
  eventSeqMapper,
  isOutboxCursor,
  oldestFirst,
} from '@nostro-labs/nostro'
import type { DumpRecord, LoadableStore } from '@nostro-labs/nostro'
import type {
  AccountEntityRow,
  AccountOpeningRow,
  AllocationRow,
  DecisionRow,
  EntityRow,
  InternalTransferLinkRow,
  DeliveryAttemptRow,
  EventRow,
  ExceptionRow,
  ExpectationRow,
  JournalEntryRow,
  JournalLineRow,
  MovementRow,
  MovementValuationRow,
  ClaimableBalanceRow,
  MovementConfirmationRow,
  TokenRegistrationRow,
  ScheduleRow,
  RewindRow,
} from './rows.js'
import { memoColumns, storedOpeningBalance, toAccountEntity, toAccountOpening, toAllocation, toClaimableBalance, toDecisionRecord, toDeliveryAttempt, toEntity, toEvent, toException, toExpectation, toInternalTransferLink, toJournalEntry, toMovement, toMovementConfirmation, toRewind, toSchedule, toTokenRegistration, toValuation } from './rows.js'
import { MIGRATIONS, MIGRATION_CHECKSUMS, isAcceptedMigrationChecksum, quoteSchema, rlsPolicySql, RLS_BYPASS_SETTING, RLS_TENANT_SETTING } from './schema.js'

export interface PostgresRlsOptions {
  /** Enable per-tenant isolation. Off by default. */
  readonly enabled: boolean
  /** GUC read by the RLS policies. Default `nostro.tenant`. */
  readonly tenantSetting?: string
  /** Role adopted by store transactions; use a NOBYPASSRLS role. */
  readonly appRole?: string
}

export interface PostgresStoreOptions {
  /** A pool you own. The store never ends it. */
  readonly pool?: Pool
  /** Or a connection string; the store creates a pool and ends it on `close()`. */
  readonly connectionString?: string
  /** PostgreSQL schema holding nostro's tables. Default `nostro`. */
  readonly schema?: string
  /** Id generator. Defaults to `crypto.randomUUID()`. */
  readonly ids?: () => string
  /** Clock for `createdAt` and friends. Defaults to `new Date()`. */
  readonly now?: () => Date
  /** Optional per-tenant row-level security. */
  readonly rls?: PostgresRlsOptions
}

export interface TenantScopedStore {
  readonly tenantId: string
  transaction<T>(fn: (tx: StoreTx) => Promise<T>): Promise<T>
  getMovement(id: string): Promise<Movement | null>
  listMovements(query: Omit<MovementQuery, 'tenantId'>): Promise<Movement[]>
  listEvents(query: Omit<EventQuery, 'tenantId'>): Promise<OutboxEvent[]>
  getCursor(key: Omit<CursorKey, 'tenantId'>): Promise<string | null>
  findApiKeyByDigest(digest: string): Promise<ApiKeyRow | null>
  listApiKeys(): Promise<ApiKeyRow[]>
}

type Run = <R extends QueryResultRow>(sql: string, params?: readonly unknown[]) => Promise<R[]>

const tenantlessMethods = new Set(['pruneIdempotencyKeys', 'findApiKeyByDigest', 'revokeApiKey', 'replaceApiKey', 'recordApiKeyUse', 'getTokenRegistration', 'listTokenRegistrations', 'migrate', 'schemaVersion', 'checkSchema', 'close', 'transaction', 'forTenant', 'listTenants'])

function tenantOf(method: string, args: readonly unknown[]): string | undefined {
  if (tenantlessMethods.has(method)) return undefined
  if (method === 'postAccrualExpectation') return typeof args[1] === 'string' ? args[1] : undefined
  const first: unknown = args[0]
  if (typeof first === 'string') return first
  if (Array.isArray(first)) {
    let found: string | undefined
    for (const row of first as readonly { readonly tenantId?: unknown }[]) {
      const tenantId = row?.tenantId
      if (typeof tenantId !== 'string' || (found !== undefined && found !== tenantId)) {
        throw new Error(`a batch in ${method} must belong to exactly one tenant`)
      }
      found = tenantId
    }
    return found
  }
  if (first !== null && typeof first === 'object' && 'tenantId' in first) {
    const tenantId = (first as { readonly tenantId?: unknown }).tenantId
    return typeof tenantId === 'string' ? tenantId : undefined
  }
  return undefined
}

interface RetryStateRow {
  tenant_id: string
  consumer: string
  consecutive_failures: number
  next_attempt_at: Date
  last_failure_reason: string | null
}
interface ParkedEventRow {
  id: string
  tenant_id: string
  consumer: string
  event_seq: string | number
  parked_at: Date
  parked_reason: string
  refusal_count: number
}
interface IdempotencyKeyRow {
  id: string
  tenant_id: string
  fingerprint: string
  status_code: number
  response_body: string
  created_at: Date
  expires_at: Date
}

const toWebhookRetryState = (r: RetryStateRow): WebhookRetryState =>
  Object.freeze({
    tenantId: r.tenant_id,
    consumer: r.consumer,
    consecutiveFailures: Number(r.consecutive_failures),
    nextAttemptAt: r.next_attempt_at,
    ...(r.last_failure_reason === null ? {} : { lastFailureReason: r.last_failure_reason }),
  })

const toParkedEvent = (r: ParkedEventRow): ParkedEvent =>
  Object.freeze({
    id: r.id,
    tenantId: r.tenant_id,
    consumer: r.consumer,
    eventSeq: Number(r.event_seq),
    parkedAt: r.parked_at,
    parkedReason: r.parked_reason,
    refusalCount: Number(r.refusal_count),
  })

const toIdempotencyKey = (r: IdempotencyKeyRow): IdempotencyKey =>
  Object.freeze({
    id: r.id,
    tenantId: r.tenant_id,
    fingerprint: r.fingerprint,
    statusCode: Number(r.status_code),
    responseBody: r.response_body,
    createdAt: r.created_at,
    expiresAt: r.expires_at,
  })

class TenantPin {
  private pinned: string | undefined

  constructor(private readonly set: (tenantId: string) => Promise<void>) {}

  get tenant(): string | undefined {
    return this.pinned
  }

  async apply(tenantId: string | undefined): Promise<void> {
    if (tenantId === undefined) return
    if (this.pinned !== undefined && this.pinned !== tenantId) {
      throw new Error(`a transaction is pinned to tenant ${JSON.stringify(this.pinned)}, not ${JSON.stringify(tenantId)}`)
    }
    if (this.pinned === undefined) {
      await this.set(tenantId)
      this.pinned = tenantId
    }
  }
}

function tenantReadProxy<T extends object>(target: T, context: AsyncLocalStorage<string>): T {
  return new Proxy(target, {
    get(object, property) {
      const value = Reflect.get(object, property, object)
      // `run` takes SQL first, not a tenant.
      if (typeof property !== 'string' || typeof value !== 'function' || property === 'run' || tenantlessMethods.has(property)) return value
      return (...args: unknown[]) => {
        const tenantId = tenantOf(property, args)
        return context.run(tenantId ?? '', () => (value as (...a: unknown[]) => unknown).apply(object, args))
      }
    },
  })
}

function tenantTxProxy(tx: PgTx, pin: TenantPin): StoreTx {
  return new Proxy(tx, {
    get(object, property) {
      const value = Reflect.get(object, property, object)
      if (typeof property !== 'string' || typeof value !== 'function' || property === 'close' || property === 'run') return value
      return async (...args: unknown[]) => {
        await pin.apply(tenantOf(property, args))
        return (value as (...a: unknown[]) => unknown).apply(object, args)
      }
    },
  }) as StoreTx
}

function quoteRole(role: string): string {
  if (role.trim() === '') throw new Error('appRole must be a non-empty PostgreSQL role name')
  return `"${role.replaceAll('"', '""')}"`
}

/** Builds `WHERE` clauses with numbered parameters. */
class Where {
  readonly params: unknown[] = []
  private readonly clauses: string[] = []

  add(sql: (p: string) => string, value: unknown): this {
    if (value !== undefined) {
      this.params.push(value)
      this.clauses.push(sql(`$${this.params.length}`))
    }
    return this
  }

  limit(n: number | undefined): string {
    if (n === undefined) return ''
    this.params.push(n)
    return ` LIMIT $${this.params.length}`
  }

  raw(sql:string): this { this.clauses.push(sql); return this }

  toString(): string {
    return this.clauses.length === 0 ? '' : ` WHERE ${this.clauses.join(' AND ')}`
  }
}

class PgReader implements StoreReader {
  constructor(
    protected readonly s: string,
    protected readonly run: Run,
  ) {}

  async getMovement(tenantId: string, id: string): Promise<Movement | null> {
    const [row] = await this.run<MovementRow>(
      `SELECT * FROM ${this.s}.movements WHERE tenant_id = $1 AND id = $2`,
      [tenantId, id],
    )
    return row === undefined ? null : toMovement(row)
  }

  async listMovementSourceRecords(tenantId: string, movementId: string): Promise<SourceRecord[]> {
    const rows = await this.run<{ tenant_id:string; network:string; kind:SourceRecord['kind']; horizon_id:string; digest:string; json:Json; first_seen_at:Date }>(
      `SELECT sr.* FROM ${this.s}.source_records sr JOIN ${this.s}.movement_source_records msr ON msr.source_record_id=sr.id
       WHERE msr.tenant_id=$1 AND msr.movement_id=$2 ORDER BY sr.id`, [tenantId,movementId])
    return rows.map(r=>({tenantId:r.tenant_id,network:r.network,kind:r.kind,id:r.horizon_id,digest:r.digest,json:r.json,firstSeenAt:new Date(r.first_seen_at)}))
  }

  async listMovements(q: MovementQuery): Promise<Movement[]> {
    const order = movementOrder(q)
    if (q.ids?.length === 0) return []
    const desc = order === 'desc'
    const w = new Where()
      .add((p) => `tenant_id = ${p}`, q.tenantId)
      .add((p) => `id = ANY(${p}::text[])`, q.ids === undefined ? undefined : [...q.ids])
      .add((p) => `disposition = ${p}`, q.disposition)
      .add((p) => `account = ${p}`, q.account)
      .add((p) => `entity_id = ${p}`, q.entityId)
      .add((p) => `tx_hash = ${p}`, q.txHash)
      .add((p) => `counterparty = ${p}`, q.counterparty)
      .add((p) => `counter_asset = ${p}`, q.counterAsset)
      .add((p) => `kind = ${p}`, q.kind)
      .add((p) => `asset = ${p}`, q.asset)
      .add((p) => `direction = ${p}`, q.direction)
      .add((p) => `ledger >= ${p}`, q.fromLedger)
      .add((p) => `ledger < ${p}`, q.toLedger)
      .add((p) => `occurred_at >= ${p}`, q.occurredFrom)
      .add((p) => `occurred_at < ${p}`, q.occurredBefore)
      .add((p) => (desc ? `seq < ${p}` : `seq > ${p}`), q.afterSeq)
      // Id, hash and return memos are in memo_value; a text memo's bytes are in memo_text.
      .add((p) => `(memo_value = ${p} OR memo_text = convert_to(${p}, 'UTF8'))`, q.memo)
    addPgAmountFilters(w, q)
    const orderBy = order === 'newest' ? 'ledger DESC, seq DESC' : `seq${desc ? ' DESC' : ''}`
    const sql = `SELECT * FROM ${this.s}.movements${w} ORDER BY ${orderBy}${w.limit(q.limit)}`
    return (await this.run<MovementRow>(sql, w.params)).map(toMovement)
  }

  async findMovementByOriginBalance(tenantId: string, network: string, balanceId: string): Promise<Movement | null> {
    const [row] = await this.run<MovementRow>(
      `SELECT * FROM ${this.s}.movements
        WHERE tenant_id = $1 AND network = $2 AND origin_balance_id = $3 AND direction = 'credit'
        ORDER BY seq LIMIT 1`,
      [tenantId, network, balanceId],
    )
    return row === undefined ? null : toMovement(row)
  }

  async getTokenRegistration(network: string, asset: AssetId): Promise<TokenRegistration | null> {
    const [row] = await this.run<TokenRegistrationRow>(
      `SELECT * FROM ${this.s}.token_registrations WHERE network = $1 AND asset = $2`,
      [network, asset],
    )
    return row === undefined ? null : toTokenRegistration(row)
  }

  async listTokenRegistrations(q: TokenQuery): Promise<TokenRegistration[]> {
    const w = new Where().add((p) => `network = ${p}`, q.network)
    const sql = `SELECT * FROM ${this.s}.token_registrations${w} ORDER BY network, asset${w.limit(q.limit)}`
    return (await this.run<TokenRegistrationRow>(sql, w.params)).map(toTokenRegistration)
  }

  async getClaimableBalance(tenantId: string, network: string, balanceId: string): Promise<ClaimableBalance | null> {
    const [row] = await this.run<ClaimableBalanceRow>(
      `SELECT * FROM ${this.s}.claimable_balances WHERE tenant_id = $1 AND network = $2 AND balance_id = $3`,
      [tenantId, network, balanceId],
    )
    return row === undefined ? null : toClaimableBalance(row)
  }

  async listClaimableBalances(q: ClaimableBalanceQuery): Promise<ClaimableBalance[]> {
    const w = new Where()
      .add((p) => `tenant_id = ${p}`, q.tenantId)
      .add((p) => `network = ${p}`, q.network)
      .add((p) => `account = ${p}`, q.account)
      .add((p) => `asset = ${p}`, q.asset)
      .add((p) => `status = ANY(${p})`, q.status === undefined ? undefined : [...q.status])
      .add((p) => `seq > ${p}`, q.afterSeq)
    const sql = `SELECT * FROM ${this.s}.claimable_balances${w} ORDER BY seq${w.limit(q.limit)}`
    return (await this.run<ClaimableBalanceRow>(sql, w.params)).map(toClaimableBalance)
  }

  async getMovementConfirmation(tenantId: string, movementId: string): Promise<MovementConfirmation | null> {
    const [row] = await this.run<MovementConfirmationRow>(
      `SELECT * FROM ${this.s}.movement_confirmations WHERE tenant_id = $1 AND movement_id = $2`,
      [tenantId, movementId],
    )
    return row === undefined ? null : toMovementConfirmation(row)
  }

  async listMovementConfirmations(q: MovementConfirmationQuery): Promise<MovementConfirmation[]> {
    if (q.movementIds?.length === 0) return []
    const w = new Where()
      .add((p) => `c.tenant_id = ${p}`, q.tenantId)
      .add((p) => `c.movement_id = ANY(${p}::text[])`, q.movementIds === undefined ? undefined : [...q.movementIds])
      .add((p) => `c.status = ANY(${p})`, q.status === undefined ? undefined : [...q.status])
      .add((p) => `c.first_attempt_at < ${p}`, q.firstAttemptBefore)
    const join = q.network === undefined ? '' : ` JOIN ${this.s}.movements m ON m.id = c.movement_id AND m.network = $${w.params.length + 1}`
    const params = q.network === undefined ? [...w.params] : [...w.params, q.network]
    const sql = `SELECT c.* FROM ${this.s}.movement_confirmations c${join}${w} ORDER BY c.first_attempt_at, c.movement_id${w.limit(q.limit)}`
    return (await this.run<MovementConfirmationRow>(sql, params)).map(toMovementConfirmation)
  }

  async getExpectation(tenantId: string, id: string): Promise<Expectation | null> {
    const [row] = await this.run<ExpectationRow>(
      `SELECT * FROM ${this.s}.expectations WHERE tenant_id = $1 AND id = $2`,
      [tenantId, id],
    )
    return row === undefined ? null : toExpectation(row)
  }

  async getExpectationByReference(tenantId: string, reference: string): Promise<Expectation | null> {
    const [row] = await this.run<ExpectationRow>(
      `SELECT * FROM ${this.s}.expectations WHERE tenant_id = $1 AND reference = $2`,
      [tenantId, reference],
    )
    return row === undefined ? null : toExpectation(row)
  }

  async getExpectationsByNormalizedReference(tenantId: string, normalized: string): Promise<Expectation[]> {
    if (normalized === '') return []
    const rows = await this.run<ExpectationRow>(
      `SELECT e.* FROM ${this.s}.expectation_reference_index k
         JOIN ${this.s}.expectations e ON e.id = k.expectation_id
        WHERE k.tenant_id = $1 AND k.normalized = $2
        ORDER BY e.seq`,
      [tenantId, normalized],
    )
    return rows.map(toExpectation)
  }

  async listExpectations(q: ExpectationQuery): Promise<Expectation[]> {
    if (q.ids?.length === 0) return []
    const desc = q.order === 'desc'
    const w = new Where()
      .add((p) => `tenant_id = ${p}`, q.tenantId)
      .add((p) => `id = ANY(${p}::text[])`, q.ids === undefined ? undefined : [...q.ids])
      .add((p) => `account = ${p}`, q.account)
      .add((p) => `asset = ${p}`, q.asset)
      .add((p) => `direction = ${p}`, q.direction)
      .add((p) => `due_at >= ${p}`, q.dueFrom)
      .add((p) => `due_at < ${p}`, q.dueTo)
      .add((p) => `status IN ('open', 'partially_paid') AND due_at IS NOT NULL AND due_at < ${p}`, q.overdueBefore)
      .add((p) => `starts_with(reference, ${p})`, q.referencePrefix)
      .add((p) => `status = ANY(${p})`, q.status === undefined ? undefined : [...q.status])
      .add((p) => `expires_at <= ${p}`, q.expiresBefore)
      .add((p) => `muxed_id = ${p}`, q.muxedId === undefined ? undefined : q.muxedId.toString())
      .add((p) => (desc ? `seq < ${p}` : `seq > ${p}`), q.afterSeq)
    if (q.memo !== undefined) {
      if (q.memo.type === 'text') {
        w.add((p) => `memo_type = 'text' AND memo_text = ${p}`, Buffer.from(q.memo.value, 'utf8'))
      } else {
        w.add((p) => `memo_type = ${p}`, q.memo.type).add((p) => `memo_value = ${p}`, String(q.memo.value))
      }
    }
    addPgAmountFilters(w, q)
    const sql = `SELECT * FROM ${this.s}.expectations${w} ORDER BY seq${desc ? ' DESC' : ''}${w.limit(q.limit)}`
    return (await this.run<ExpectationRow>(sql, w.params)).map(toExpectation)
  }

  async getSchedule(tenantId: string, id: string): Promise<Schedule | null> {
    const [row] = await this.run<ScheduleRow>(`SELECT * FROM ${this.s}.schedules WHERE tenant_id = $1 AND id = $2`, [tenantId, id])
    return row === undefined ? null : toSchedule(row)
  }

  async listSchedules(q: ScheduleQuery): Promise<Schedule[]> {
    const w = new Where().add((p) => `tenant_id = ${p}`, q.tenantId)
    if (q.activeOnly) w.raw('ended_at IS NULL')
    const rows = await this.run<ScheduleRow>(`SELECT * FROM ${this.s}.schedules${w} ORDER BY start_at, id${w.limit(q.limit ?? 100)}`, w.params)
    return rows.map(toSchedule)
  }

  async listAllocations(q: AllocationQuery): Promise<Allocation[]> {
    if (q.movementIds?.length === 0 || q.expectationIds?.length === 0) return []
    const w = new Where()
      .add((p) => `tenant_id = ${p}`, q.tenantId)
      .add((p) => `id = ${p}`, q.id)
      .add((p) => `movement_id = ${p}`, q.movementId)
      .add((p) => `expectation_id = ${p}`, q.expectationId)
      .add((p) => `movement_id = ANY(${p}::text[])`, q.movementIds === undefined ? undefined : [...q.movementIds])
      .add((p) => `expectation_id = ANY(${p}::text[])`, q.expectationIds === undefined ? undefined : [...q.expectationIds])
    return (await this.run<AllocationRow>(`SELECT * FROM ${this.s}.allocations${w}${q.includeReversed ? '' : ' AND reversed_at IS NULL'} ORDER BY seq`, w.params)).map(
      toAllocation,
    )
  }

  async sumAllocations(q: SumAllocationsQuery): Promise<Map<string, bigint>> {
    const totals = new Map<string, bigint>()
    if (q.expectationIds.length === 0) return totals
    const rows = await this.run<{ expectation_id: string; total: string }>(
      `SELECT expectation_id, sum(amount)::text AS total
         FROM ${this.s}.allocations
        WHERE tenant_id = $1 AND expectation_id = ANY($2::text[])
        GROUP BY expectation_id`,
      [q.tenantId, [...q.expectationIds]],
    )
    for (const r of rows) {
      totals.set(r.expectation_id, BigInt(r.total))
    }
    return totals
  }

  async getDecision(tenantId: string, movementId: string): Promise<DecisionRecord | null> {
    const [row] = await this.run<DecisionRow>(
      `SELECT * FROM ${this.s}.decisions WHERE tenant_id = $1 AND movement_id = $2`,
      [tenantId, movementId],
    )
    return row === undefined ? null : toDecisionRecord(row)
  }

  async listDecisions(q: DecisionQuery): Promise<DecisionRecord[]> {
    const w = new Where()
      .add((p) => `tenant_id = ${p}`, q.tenantId)
      .add((p) => `movement_id = ${p}`, q.movementId)
      .add((p) => `decided_at >= ${p}`, q.from)
      .add((p) => `decided_at < ${p}`, q.to)
      .add((p) => `seq > ${p}`, q.afterSeq)
    const sql = `SELECT * FROM ${this.s}.decisions${w} ORDER BY seq${w.limit(q.limit)}`
    return (await this.run<DecisionRow>(sql, w.params)).map(toDecisionRecord)
  }

  async getException(tenantId: string, id: string): Promise<ExceptionRecord | null> {
    const [row] = await this.run<ExceptionRow>(
      `SELECT * FROM ${this.s}.exceptions WHERE tenant_id = $1 AND id = $2`,
      [tenantId, id],
    )
    return row === undefined ? null : toException(row)
  }

  async listExceptions(q: ExceptionQuery): Promise<ExceptionRecord[]> {
    if (q.ids?.length === 0 || q.movementIds?.length === 0 || q.expectationIds?.length === 0) return []
    const desc = q.order === 'desc'
    const w = new Where()
      .add((p) => `tenant_id = ${p}`, q.tenantId)
      .add((p) => `id = ANY(${p}::text[])`, q.ids === undefined ? undefined : [...q.ids])
      .add((p) => `status = ${p}`, q.status)
      .add((p) => `code = ${p}`, q.code)
      .add((p) => `movement_id = ${p}`, q.movementId)
      .add((p) => `movement_id = ANY(${p}::text[])`, q.movementIds === undefined ? undefined : [...q.movementIds])
      .add((p) => `expectation_id = ${p}`, q.expectationId)
      .add((p) => `expectation_id = ANY(${p}::text[])`, q.expectationIds === undefined ? undefined : [...q.expectationIds])
      .add((p) => (desc ? `seq < ${p}` : `seq > ${p}`), q.afterSeq)
    const sql = `SELECT * FROM ${this.s}.exceptions${w} ORDER BY seq${desc ? ' DESC' : ''}${w.limit(q.limit)}`
    return (await this.run<ExceptionRow>(sql, w.params)).map(toException)
  }

  async getEntity(tenantId: string, id: string): Promise<Entity | null> {
    const [row] = await this.run<EntityRow>(
      `SELECT * FROM ${this.s}.entities WHERE tenant_id = $1 AND id = $2`,
      [tenantId, id],
    )
    return row === undefined ? null : toEntity(row)
  }

  async listEntities(q: EntityQuery): Promise<Entity[]> {
    const w = new Where().add((p) => `tenant_id = ${p}`, q.tenantId)
    const rows = await this.run<EntityRow>(
      `SELECT * FROM ${this.s}.entities${w} ORDER BY id${w.limit(q.limit)}`,
      w.params,
    )
    return rows.map(toEntity)
  }

  async getAccountEntity(tenantId: string, network: string, account: string): Promise<AccountEntity | null> {
    const [row] = await this.run<AccountEntityRow>(
      `SELECT * FROM ${this.s}.account_entities WHERE tenant_id = $1 AND network = $2 AND account = $3`,
      [tenantId, network, account],
    )
    return row === undefined ? null : toAccountEntity(row)
  }

  async listAccountEntities(q: AccountEntityQuery): Promise<AccountEntity[]> {
    const w = new Where()
      .add((p) => `tenant_id = ${p}`, q.tenantId)
      .add((p) => `network = ${p}`, q.network)
      .add((p) => `account = ${p}`, q.account)
      .add((p) => `entity_id = ${p}`, q.entityId)
    const rows = await this.run<AccountEntityRow>(
      `SELECT * FROM ${this.s}.account_entities${w} ORDER BY account, network${w.limit(q.limit)}`,
      w.params,
    )
    return rows.map(toAccountEntity)
  }

  async getInternalTransferLink(tenantId: string, id: string): Promise<InternalTransferLink | null> {
    const [row] = await this.run<InternalTransferLinkRow>(
      `SELECT * FROM ${this.s}.internal_transfer_links WHERE tenant_id = $1 AND id = $2`,
      [tenantId, id],
    )
    return row === undefined ? null : toInternalTransferLink(row)
  }

  async listInternalTransferLinks(q: InternalTransferQuery): Promise<InternalTransferLink[]> {
    if (q.movementIds?.length === 0) return []
    const w = new Where()
      .add((p) => `tenant_id = ${p}`, q.tenantId)
      .add((p) => `network = ${p}`, q.network)
      .add((p) => `tx_hash = ${p}`, q.txHash)
      .add(
        (p) => `(movement_a = ANY(${p}::text[]) OR movement_b = ANY(${p}::text[]))`,
        q.movementIds === undefined ? undefined : [...q.movementIds],
      )
    const rows = await this.run<InternalTransferLinkRow>(
      `SELECT * FROM ${this.s}.internal_transfer_links${w} ORDER BY created_at, id${w.limit(q.limit)}`,
      w.params,
    )
    return rows.map(toInternalTransferLink)
  }

  async getAccountOpening(tenantId: string, network: string, account: string): Promise<AccountOpening | null> {
    const [row] = await this.run<AccountOpeningRow>(
      `SELECT * FROM ${this.s}.account_openings WHERE tenant_id = $1 AND network = $2 AND account = $3`,
      [tenantId, network, account],
    )
    return row === undefined ? null : toAccountOpening(row)
  }

  async listAccountOpenings(q: AccountOpeningQuery): Promise<AccountOpening[]> {
    const w = new Where()
      .add((p) => `tenant_id = ${p}`, q.tenantId)
      .add((p) => `network = ${p}`, q.network)
      .add((p) => `account = ${p}`, q.account)
    const rows = await this.run<AccountOpeningRow>(
      `SELECT * FROM ${this.s}.account_openings${w} ORDER BY ledger, id${w.limit(q.limit)}`,
      w.params,
    )
    return rows.map(toAccountOpening)
  }

  async listJournalEntries(q: JournalQuery): Promise<JournalEntry[]> {
    if (q.movementIds?.length === 0) return []
    const desc = q.order === 'desc'
    const w = new Where()
      .add((p) => `tenant_id = ${p}`, q.tenantId)
      .add((p) => `movement_id = ${p}`, q.movementId)
      .add((p) => `expectation_id = ${p}`, q.expectationId)
      .add((p) => `reverses_entry_id = ${p}`, q.reversesEntryId)
      .add((p) => `movement_id = ANY(${p}::text[])`, q.movementIds === undefined ? undefined : [...q.movementIds])
      .add((p) => (desc ? `seq < ${p}` : `seq > ${p}`), q.afterSeq)
      .add((p) => `effective_at >= ${p}`, q.effectiveFrom)
      .add((p) => `effective_at < ${p}`, q.effectiveBefore)
      .add((p) => `posted_at < ${p}`, q.postedBefore)
      .add(
        (p) => `EXISTS (SELECT 1 FROM ${this.s}.journal_lines l WHERE l.entry_id = ${this.s}.journal_entries.id AND l.account = ${p})`,
        q.account,
      )
      .add(
        (p) => `EXISTS (SELECT 1 FROM ${this.s}.journal_lines l WHERE l.entry_id = ${this.s}.journal_entries.id AND l.entity_id = ${p})`,
        q.entityId,
      )
    const entries = await this.run<JournalEntryRow>(
      `SELECT * FROM ${this.s}.journal_entries${w} ORDER BY seq${desc ? ' DESC' : ''}${w.limit(q.limit)}`,
      w.params,
    )
    if (entries.length === 0) return []
    const lines = await this.run<JournalLineRow>(
      `SELECT * FROM ${this.s}.journal_lines WHERE entry_id = ANY($1) ORDER BY entry_id, line_no`,
      [entries.map((e) => e.id)],
    )
    const byEntry = new Map<string, JournalLineRow[]>()
    for (const l of lines) byEntry.set(l.entry_id, [...(byEntry.get(l.entry_id) ?? []), l])
    return entries.map((e) => toJournalEntry(e, byEntry.get(e.id) ?? []))
  }

  async listEvents(q: EventQuery): Promise<OutboxEvent[]> {
    const prunedThrough = await this.getEventsPrunedThrough(q.tenantId)
    if (q.afterSeq !== undefined && q.afterSeq < prunedThrough) {
      throw new EventHistoryPrunedError(q.tenantId, q.afterSeq, prunedThrough)
    }
    const w = new Where()
      .add((p) => `tenant_id = ${p}`, q.tenantId)
      .add((p) => `subject_id = ${p}`, q.subjectId)
      .add((p) => `seq > ${p}`, q.afterSeq)
    return (await this.run<EventRow>(`SELECT * FROM ${this.s}.events${w} ORDER BY seq${w.limit(q.limit)}`, w.params)).map(toEvent)
  }

  async getEventsPrunedThrough(tenantId: string): Promise<number> {
    const [row] = await this.run<{ seq: string | number }>(
      `SELECT coalesce(pruned_through, 0) AS seq FROM ${this.s}.event_prune_state WHERE tenant_id = $1`,
      [tenantId],
    )
    return Number(row?.seq ?? 0)
  }

  async getLatestEventSeq(tenantId: string): Promise<number> {
    const [row] = await this.run<{ seq: string | number | null }>(
      `SELECT max(seq) AS seq FROM ${this.s}.events WHERE tenant_id = $1`,
      [tenantId],
    )
    return Number(row?.seq ?? 0)
  }

  async listDeliveryAttempts(q: DeliveryAttemptQuery): Promise<DeliveryAttempt[]> {
    const w = new Where()
      .add((p) => `tenant_id = ${p}`, q.tenantId)
      .add((p) => `consumer = ${p}`, q.consumer)
      .add((p) => `outcome = ${p}`, q.outcome)
      .add((p) => `seq < ${p}`, q.beforeSeq)
    const rows = await this.run<DeliveryAttemptRow>(
      `SELECT * FROM ${this.s}.webhook_delivery_attempts${w} ORDER BY seq DESC${w.limit(q.limit)}`,
      w.params,
    )
    return rows.map(toDeliveryAttempt)
  }

  async listDeliveryConsumers(tenantId: string): Promise<string[]> {
    const rows = await this.run<{ account: string }>(
      `SELECT account FROM ${this.s}.cursors
         WHERE tenant_id = $1 AND network = 'nostro' AND source = 'outbox' AND value IS NOT NULL
       UNION
       SELECT DISTINCT consumer AS account FROM ${this.s}.webhook_delivery_attempts WHERE tenant_id = $2
       UNION
       SELECT DISTINCT consumer AS account FROM ${this.s}.webhook_rewinds WHERE tenant_id = $3
       UNION
       SELECT consumer AS account FROM ${this.s}.webhook_retry_states WHERE tenant_id = $4
       UNION
       SELECT DISTINCT consumer AS account FROM ${this.s}.webhook_parked_events WHERE tenant_id = $5
       ORDER BY account`,
      [tenantId, tenantId, tenantId, tenantId, tenantId],
    )
    return rows.map((r) => r.account)
  }

  async listRewinds(q: RewindQuery): Promise<Rewind[]> {
    const w = new Where().add((p) => `tenant_id = ${p}`, q.tenantId).add((p) => `consumer = ${p}`, q.consumer)
    const rows = await this.run<RewindRow>(
      `SELECT * FROM ${this.s}.webhook_rewinds${w} ORDER BY seq DESC${w.limit(q.limit ?? DELIVERY_ATTEMPT_LIMIT)}`,
      w.params,
    )
    return rows.map(toRewind)
  }

  async getWebhookRetryState(tenantId: string, consumer: string): Promise<WebhookRetryState | null> {
    const [row] = await this.run<RetryStateRow>(
      `SELECT * FROM ${this.s}.webhook_retry_states WHERE tenant_id = $1 AND consumer = $2`,
      [tenantId, consumer],
    )
    return row === undefined ? null : toWebhookRetryState(row)
  }

  async getParkedEvents(tenantId: string, consumer: string): Promise<ParkedEvent[]> {
    const rows = await this.run<ParkedEventRow>(
      `SELECT * FROM ${this.s}.webhook_parked_events WHERE tenant_id = $1 AND consumer = $2 ORDER BY event_seq, id`,
      [tenantId, consumer],
    )
    return rows.map(toParkedEvent)
  }

  async getIdempotencyKey(tenantId: string, fingerprint: string): Promise<IdempotencyKey | null> {
    const [row] = await this.run<IdempotencyKeyRow>(
      `SELECT * FROM ${this.s}.idempotency_keys WHERE tenant_id = $1 AND fingerprint = $2`,
      [tenantId, fingerprint],
    )
    return row === undefined ? null : toIdempotencyKey(row)
  }

  async rematchWindow(k: CursorKey) {
    const sql = `SELECT
      (SELECT value FROM ${this.s}.cursors WHERE tenant_id = $1 AND network = $2 AND source = $3 AND account = $4) AS saved,
      (SELECT MAX(seq) FROM ${this.s}.events WHERE tenant_id = $5 AND type IN ('expectation.created','expectation.amended')) AS latest,
      (SELECT pruned_through FROM ${this.s}.event_prune_state WHERE tenant_id = $6) AS pruned`
    const args = [k.tenantId, k.network, k.source, k.account, k.tenantId, k.tenantId]
    const [row] = await this.run<{ saved: string | null; latest: number | null; pruned: number | null }>(sql, args)
    const pruned = Number(row!.pruned ?? 0)
    return { position: row!.saved == null ? null : Number(row!.saved), latest: Math.max(pruned, Number(row!.latest ?? 0)), pruned }
  }

  async getCursor(k: CursorKey): Promise<string | null> {
    const [row] = await this.run<{ value: string | null }>(
      `SELECT value FROM ${this.s}.cursors WHERE tenant_id = $1 AND network = $2 AND source = $3 AND account = $4`,
      [k.tenantId, k.network, k.source, k.account],
    )
    return row?.value ?? null
  }

  async getNetwork(label: string): Promise<NetworkPin | null> {
    const [row] = await this.run<{ label: string; passphrase: string; pinned_at: Date }>(
      `SELECT label, passphrase, pinned_at FROM ${this.s}.networks WHERE label = $1`,
      [label],
    )
    return row === undefined ? null : { label: row.label, passphrase: row.passphrase, pinnedAt: new Date(row.pinned_at) }
  }

  async findApiKeyByDigest(digest: string): Promise<ApiKeyRow | null> {
    const [row] = await this.run<ApiKeyDbRow>(`SELECT * FROM ${this.s}.api_keys WHERE digest = $1`, [digest])
    return row === undefined ? null : toApiKey(row)
  }

  async listApiKeys(tenantId?: string): Promise<ApiKeyRow[]> {
    const rows =
      tenantId === undefined
        ? await this.run<ApiKeyDbRow>(`SELECT * FROM ${this.s}.api_keys ORDER BY created_at, id`)
        : await this.run<ApiKeyDbRow>(`SELECT * FROM ${this.s}.api_keys WHERE tenant_id = $1 ORDER BY created_at, id`, [tenantId])
    return rows.map(toApiKey)
  }

  async listWatchedAccounts(tenantId: string): Promise<WatchedAccountRow[]> {
    const rows = await this.run<WatchedDbRow>(`SELECT * FROM ${this.s}.watched_accounts WHERE tenant_id = $1 ORDER BY added_at, account`, [tenantId])
    return rows.map(toWatched)
  }

  async listIgnoredDiscoveredAccounts(tenantId: string): Promise<string[]> {
    const rows = await this.run<{ account: string }>(`SELECT account FROM ${this.s}.ignored_discovered_accounts WHERE tenant_id = $1 ORDER BY account`, [tenantId])
    return rows.map((r) => r.account)
  }

  async listDiscoveryRules(tenantId: string): Promise<DiscoveryRule[]> {
    const rows = await this.run<DiscoveryRuleDbRow>(`SELECT * FROM ${this.s}.discovery_rules WHERE tenant_id = $1 ORDER BY sponsor`, [tenantId])
    return rows.map(toDiscoveryRule)
  }

  async getDiscoveryRule(tenantId: string, sponsor: string): Promise<DiscoveryRule | null> {
    const [row] = await this.run<DiscoveryRuleDbRow>(`SELECT * FROM ${this.s}.discovery_rules WHERE tenant_id = $1 AND sponsor = $2`, [tenantId, sponsor])
    return row === undefined ? null : toDiscoveryRule(row)
  }

  async listWalletLimits(q: WalletLimitQuery): Promise<WalletLimit[]> {
    const w = new Where()
      .add((p) => `tenant_id = ${p}`, q.tenantId)
      .add((p) => `account = ${p}`, q.account)
      .add((p) => `asset = ${p}`, q.asset)
    const rows = await this.run<WalletLimitDbRow>(`SELECT * FROM ${this.s}.wallet_limits${w} ORDER BY account, asset`, w.params)
    return rows.map(toWalletLimit)
  }

  async listSyncState(tenantId: string): Promise<SyncStateRow[]> {
    const rows = await this.run<SyncDbRow>(`SELECT * FROM ${this.s}.sync_state WHERE tenant_id = $1 ORDER BY account, source, network`, [tenantId])
    return rows.map(toSyncState)
  }

  async getJournalPeriod(tenantId: string): Promise<JournalPeriod | null> {
    const [row] = await this.run<{
      action: string
      closed_through: Date | null
      note: string | null
      created_at: Date
    }>(
      `SELECT action, closed_through, note, created_at FROM ${this.s}.journal_period_actions
       WHERE tenant_id = $1 ORDER BY seq DESC LIMIT 1`,
      [tenantId],
    )
    if (row === undefined || row.action !== 'close' || row.closed_through === null) return null
    return Object.freeze({
      tenantId,
      through: row.closed_through,
      note: row.note,
      closedAt: row.created_at,
    })
  }

  async listJournalPeriodHistory(tenantId: string): Promise<JournalPeriodAction[]> {
    const rows = await this.run<{
      action: 'close' | 'reopen'
      closed_through: Date | null
      note: string | null
      reason: string | null
      accepted_open: string | null
      blocker_counts: unknown
      created_at: Date
    }>(
      `SELECT action, closed_through, note, reason, accepted_open, blocker_counts, created_at
       FROM ${this.s}.journal_period_actions WHERE tenant_id = $1 ORDER BY seq`,
      [tenantId],
    )
    return rows.map((row) => ({
      tenantId,
      action: row.action,
      through: row.closed_through,
      note: row.note,
      reason: row.reason,
      acceptedOpen: row.accepted_open,
      blockerCounts: periodBlockerCounts(row.blocker_counts),
      at: row.created_at,
    }))
  }

  async listRefundLinks(q: RefundQuery): Promise<RefundLink[]> {
    if (q.movementIds?.length === 0) return []
    const w=new Where().add(p=>`tenant_id = ${p}`,q.tenantId)
      .add(p=>`credit_movement_id = ${p}`,q.creditMovementId)
      .add(p=>`refund_movement_id = ${p}`,q.refundMovementId)
      .add(p=>`(credit_movement_id = ANY(${p}::text[]) OR refund_movement_id = ANY(${p}::text[]))`,q.movementIds===undefined?undefined:[...q.movementIds])
    return (await this.run(`SELECT * FROM ${this.s}.refund_links${w} ORDER BY seq`,w.params)).map(refundLinkFromRow)
  }

  async accrualGetMode(tenantId: string): Promise<boolean> {
    const [row] = await this.run<{ active: boolean }>(
      `SELECT active FROM ${this.s}.accrual_modes WHERE tenant_id = $1`,
      [tenantId],
    )
    return row?.active ?? false
  }

  async accrualSetMode(tenantId: string, active: boolean): Promise<void> {
    await this.run(
      `INSERT INTO ${this.s}.accrual_modes (tenant_id, active) VALUES ($1, $2)
       ON CONFLICT (tenant_id) DO UPDATE SET active = excluded.active`,
      [tenantId, active],
    )
  }

  async getValuation(tenantId: string, movementId: string): Promise<MovementValuation | null> {
    const [row] = await this.run<MovementValuationRow>(
      `SELECT * FROM ${this.s}.movement_valuations WHERE tenant_id = $1 AND movement_id = $2`,
      [tenantId, movementId],
    )
    return row === undefined ? null : toValuation(row)
  }

  async listValuations(q: ValuationQuery): Promise<MovementValuation[]> {
    let sql = `SELECT * FROM ${this.s}.movement_valuations WHERE tenant_id = $1`
    const params: unknown[] = [q.tenantId]
    let idx = 2
    if (q.movementId !== undefined) {
      sql += ` AND movement_id = $${idx++}`
      params.push(q.movementId)
    }
    if (q.reportingAsset !== undefined) {
      sql += ` AND reporting_asset = $${idx++}`
      params.push(q.reportingAsset)
    }
    sql += ' ORDER BY price_timestamp ASC'
    const rows = await this.run<MovementValuationRow>(sql, params)
    return rows.map(toValuation)
  }

  async listApiWrites(q: ApiWriteQuery): Promise<ApiWriteAuditEntry[]> {
    const desc = q.order === 'desc'
    const w = new Where()
      .add((p) => `s.tenant_id = ${p}`, q.tenantId)
      .add(() => `s.phase = 'started'`, true)
      .add((p) => `s.key_id = ${p}`, q.keyId)
      .add((p) => `COALESCE(f.subject_id, s.subject_id) = ${p}`, q.subjectId)
      .add((p) => `s.operation_id = ${p}`, q.operationId)
      .add((p) => `s.occurred_at >= ${p}`, q.from)
      .add((p) => `s.occurred_at < ${p}`, q.to)
      .add((p) => (desc ? `s.seq < ${p}` : `s.seq > ${p}`), q.afterSeq)
    const rows = await this.run<{
      seq: string | number
      request_id: string
      tenant_id: string
      started_at: Date
      finished_at: Date | null
      key_id: string
      key_label: string | null
      method: 'POST' | 'DELETE'
      operation_id: string
      subject_id: string | null
      body_sha256: string | null
      status_code: number | null
      problem_code: string | null
    }>(
      `SELECT s.seq AS seq, s.request_id AS request_id, s.tenant_id AS tenant_id,
              s.occurred_at AS started_at, f.occurred_at AS finished_at,
              s.key_id AS key_id, s.key_label AS key_label, s.method AS method,
              s.operation_id AS operation_id, COALESCE(f.subject_id, s.subject_id) AS subject_id,
              s.body_sha256 AS body_sha256, f.status_code AS status_code, f.problem_code AS problem_code
         FROM ${this.s}.api_writes s
         LEFT JOIN ${this.s}.api_writes f
           ON f.tenant_id = s.tenant_id AND f.request_id = s.request_id AND f.phase = 'finished'
        ${w}
        ORDER BY s.seq${desc ? ' DESC' : ''}${w.limit(q.limit)}`,
      w.params,
    )
    return rows.map((row) =>
      Object.freeze({
        seq: Number(row.seq),
        requestId: row.request_id,
        tenantId: row.tenant_id,
        startedAt: row.started_at,
        finishedAt: row.finished_at,
        keyId: row.key_id,
        keyLabel: row.key_label,
        method: row.method,
        operationId: row.operation_id,
        subjectId: row.subject_id,
        bodySha256: row.body_sha256,
        statusCode: row.status_code,
        problemCode: row.problem_code,
      }),
    )
  }
}

function addPgAmountFilters(
  w: Where,
  q: { readonly amount?: Money; readonly minAmount?: Money; readonly maxAmount?: Money },
): void {
  if (q.amount !== undefined) {
    w.add((p) => `asset = ${p}`, q.amount.asset)
    w.add((p) => `decimals = ${p}`, q.amount.decimals)
    w.add((p) => `amount = ${p}::numeric`, q.amount.raw.toString())
  }
  if (q.minAmount !== undefined) {
    w.add((p) => `asset = ${p}`, q.minAmount.asset)
    w.add((p) => `decimals = ${p}`, q.minAmount.decimals)
    w.add((p) => `amount >= ${p}::numeric`, q.minAmount.raw.toString())
  }
  if (q.maxAmount !== undefined) {
    w.add((p) => `asset = ${p}`, q.maxAmount.asset)
    w.add((p) => `decimals = ${p}`, q.maxAmount.decimals)
    w.add((p) => `amount <= ${p}::numeric`, q.maxAmount.raw.toString())
  }
}

interface ApiKeyDbRow {
  id: string
  tenant_id: string
  label: string
  digest: string
  scopes: string[]
  created_at: Date
  revoked_at: Date | null
  last_used_at: Date | null
  expires_at: Date | null
  rate_per_minute: number | null
  replaced_by: string | null
}
interface WatchedDbRow {
  tenant_id: string
  account: string
  source: 'config' | 'api' | 'discovered'
  added_at: Date
}
interface DiscoveryRuleDbRow {
  id: string
  tenant_id: string
  sponsor: string
  max_accounts: number
  last_run_at: Date | null
  last_count: number | null
  last_error: string | null
  created_at: Date
  updated_at: Date
}
interface WalletLimitDbRow {
  id: string
  tenant_id: string
  account: string
  asset: string
  min_decimals: number | null
  min_amount: string | null
  max_decimals: number | null
  max_amount: string | null
  created_at: Date
  updated_at: Date
}
interface SyncDbRow {
  tenant_id: string
  network: string
  source: string
  account: string
  cursor: string | null
  last_attempt_at: Date
  last_success_at: Date | null
  caught_up: boolean
  last_error: string | null
  last_error_at: Date | null
}

const toApiKey = (r: ApiKeyDbRow): ApiKeyRow => ({
  id: r.id,
  tenantId: r.tenant_id,
  label: r.label,
  digest: r.digest,
  scopes: r.scopes,
  createdAt: r.created_at,
  revokedAt: r.revoked_at,
  lastUsedAt: r.last_used_at,
  expiresAt: r.expires_at ?? null,
  ratePerMinute: r.rate_per_minute ?? null,
  replacedBy: r.replaced_by ?? null,
})
const toWatched = (r: WatchedDbRow): WatchedAccountRow => ({ tenantId: r.tenant_id, account: r.account, source: r.source, addedAt: r.added_at })
const toDiscoveryRule = (r: DiscoveryRuleDbRow): DiscoveryRule =>
  Object.freeze({
    id: r.id,
    tenantId: r.tenant_id,
    sponsor: r.sponsor,
    maxAccounts: Number(r.max_accounts),
    lastRunAt: r.last_run_at,
    lastCount: r.last_count === null ? null : Number(r.last_count),
    lastError: r.last_error,
    createdAt: r.created_at,
    updatedAt: r.updated_at,
  })
const toWalletLimit = (r: WalletLimitDbRow): WalletLimit =>
  Object.freeze({
    id: r.id,
    tenantId: r.tenant_id,
    account: r.account,
    asset: r.asset as AssetId,
    minAmount: r.min_amount === null ? null : Money.fromRaw(BigInt(r.min_amount), parseAsset(r.asset), Number(r.min_decimals)),
    maxAmount: r.max_amount === null ? null : Money.fromRaw(BigInt(r.max_amount), parseAsset(r.asset), Number(r.max_decimals)),
    createdAt: r.created_at,
    updatedAt: r.updated_at,
  })
const toSyncState = (r: SyncDbRow): SyncStateRow => ({
  tenantId: r.tenant_id,
  network: r.network,
  source: r.source,
  account: r.account,
  cursor: r.cursor,
  lastAttemptAt: r.last_attempt_at,
  lastSuccessAt: r.last_success_at,
  caughtUp: r.caught_up,
  lastError: r.last_error,
  lastErrorAt: r.last_error_at,
})

const isUniqueViolation = (err: unknown, constraint: string): boolean =>
  err instanceof Error &&
  (err as { code?: string }).code === '23505' &&
  (err as { constraint?: string }).constraint === constraint

/** Blocker counts arrive as parsed JSON (jsonb): keep non-negative integers only. */
function periodBlockerCounts(raw: unknown): Readonly<Record<string, number>> {
  if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) return {}
  const out: Record<string, number> = {}
  for (const [key, value] of Object.entries(raw as Record<string, unknown>)) {
    if (typeof value === 'number' && Number.isInteger(value) && value >= 0) out[key] = value
  }
  return out
}

class PgTx extends PgReader implements StoreTx {
  private open = true
  private savepoints = 0
  private readonly periodLocks = new Set<string>()
  private readonly direct: Run
  private roleLifted: Promise<void> | undefined

  constructor(
    s: string,
    client: PoolClient,
    private readonly ids: () => string,
    private readonly now: () => Date,
    private readonly pin?: TenantPin,
    private readonly appRole?: string,
  ) {
    super(s, async (sql, params) => {
      // Nothing else may run while keyAdmin() has lifted the app role.
      while (this.roleLifted !== undefined) await this.roleLifted
      return this.direct(sql, params)
    })
    this.direct = async (sql, params) => {
      if (!this.open) throw new TransactionClosedError()
      return (await client.query(sql, params === undefined ? undefined : [...params])).rows
    }
  }

  close(): void {
    this.open = false
  }

  async lockJournalPeriod(tenantId: string): Promise<JournalPeriod | null> {
    if (!this.periodLocks.has(tenantId)) {
      await this.run('SELECT pg_advisory_xact_lock(hashtext($1))', [`nostro:journal-period:${this.s}:${tenantId}`])
      this.periodLocks.add(tenantId)
    }
    return this.getJournalPeriod(tenantId)
  }

  async closeJournalPeriod(
    tenantId: string,
    through: Date,
    note: string | null,
    acceptedOpen?: string | null,
    blockerCounts?: Readonly<Record<string, number>>,
  ): Promise<void> {
    const current = await this.lockJournalPeriod(tenantId)
    checkJournalPeriodClose(tenantId, through, note, current?.through ?? null, acceptedOpen ?? null)
    await this.run(
      `INSERT INTO ${this.s}.journal_period_actions (tenant_id, action, closed_through, note, reason, accepted_open, blocker_counts, created_at)
       VALUES ($1, 'close', $2, $3, NULL, $4, $5::jsonb, $6)`,
      [tenantId, through, note, acceptedOpen ?? null, JSON.stringify(blockerCounts ?? {}), this.now()],
    )
  }

  async reopenJournalPeriod(tenantId: string, reason: string): Promise<void> {
    const period = await this.lockJournalPeriod(tenantId)
    checkJournalPeriodReopen(tenantId, reason, period !== null)
    await this.run(
      `INSERT INTO ${this.s}.journal_period_actions (tenant_id, action, closed_through, note, reason, accepted_open, blocker_counts, created_at)
       VALUES ($1, 'reopen', NULL, NULL, $2, NULL, '{}'::jsonb, $3)`,
      [tenantId, reason, this.now()],
    )
  }

  /**
   * Append to the event log, in this transaction. The per-tenant lock is
   * held until commit, so a later seq cannot commit before an earlier one.
   */
  private async emit(event: NewOutboxEvent | null): Promise<void> {
    if (event === null) return
    await this.emitAll([event])
  }

  /**
   * Append events to the event log in this transaction. Acquires the per-tenant
   * advisory lock once per distinct tenant in deterministic order, then inserts
   * in chunks of up to 1,000 rows so statement count stays flat for batches.
   */
  private async emitAll(events: readonly NewOutboxEvent[]): Promise<void> {
    if (events.length === 0) return
    const tenants = new Set<string>()
    for (const event of events) {
      if (this.pin?.tenant !== undefined && this.pin.tenant !== event.tenantId) {
        throw new Error(`event tenant ${JSON.stringify(event.tenantId)} does not match the pinned tenant`)
      }
      tenants.add(event.tenantId)
    }
    const lockKeys = [...tenants].sort().map((t) => `nostro:events:${this.s}:${t}`)
    await this.run(
      'SELECT pg_advisory_xact_lock(hashtext(k)) FROM unnest($1::text[]) AS k',
      [lockKeys],
    )
    const nowIso = this.now().toISOString()
    for (let i = 0; i < events.length; i += 1_000) {
      const chunk = events.slice(i, i + 1_000).map((event, ordinal) => ({
        ordinal,
        id: this.ids(),
        tenant_id: event.tenantId,
        type: event.type,
        subject_id: event.subjectId,
        payload: JSON.stringify(event.payload),
        created_at: nowIso,
      }))
      await this.run(
        `INSERT INTO ${this.s}.events (id, tenant_id, type, subject_id, payload, created_at)
         SELECT id, tenant_id, type, subject_id, payload, created_at
           FROM jsonb_to_recordset($1::jsonb) AS x(
             ordinal integer, id text, tenant_id text, type text,
             subject_id text, payload text, created_at timestamptz
           )
          ORDER BY ordinal`,
        [JSON.stringify(chunk)],
      )
    }
  }

  private async lockMovement(tenantId: string, id: string): Promise<Movement> {
    const movement = await this.getMovement(tenantId, id)
    if (movement === null) throw new NotFoundError('movement', id)
    return movement
  }

  override async getExpectation(tenantId: string, id: string, lock = false): Promise<Expectation | null> {
    if (!lock) return super.getExpectation(tenantId, id)
    const [row] = await this.run<ExpectationRow>(
      `SELECT * FROM ${this.s}.expectations WHERE tenant_id = $1 AND id = $2 FOR UPDATE`,
      [tenantId, id],
    )
    return row === undefined ? null : toExpectation(row)
  }

  private async lockExpectation(tenantId: string, id: string): Promise<Expectation> {
    const e = await this.getExpectation(tenantId, id, true)
    if (!e) throw new NotFoundError('expectation', id)
    return e
  }

  /** A locking read: the movement is held until the transaction ends. */
  override async getMovement(tenantId: string, id: string): Promise<Movement | null> {
    await this.lockJournalPeriod(tenantId)
    const [row] = await this.run<MovementRow>(
      `SELECT * FROM ${this.s}.movements WHERE tenant_id = $1 AND id = $2 FOR UPDATE`,
      [tenantId, id],
    )
    return row === undefined ? null : toMovement(row)
  }

  /** A locking read: the cursor row is created if absent, then held until the transaction ends. */
  override async getCursor(k: CursorKey): Promise<string | null> {
    const params = [k.tenantId, k.network, k.source, k.account]
    await this.run(
      `INSERT INTO ${this.s}.cursors (tenant_id, network, source, account, value)
       VALUES ($1, $2, $3, $4, NULL) ON CONFLICT DO NOTHING`,
      params,
    )
    const [row] = await this.run<{ value: string | null }>(
      `SELECT value FROM ${this.s}.cursors
       WHERE tenant_id = $1 AND network = $2 AND source = $3 AND account = $4 FOR UPDATE`,
      params,
    )
    return row?.value ?? null
  }

  async setCursor(k: CursorKey, value: string): Promise<void> {
    checkCursorValue(value)
    await this.run(
      `INSERT INTO ${this.s}.cursors (tenant_id, network, source, account, value) VALUES ($1, $2, $3, $4, $5)
       ON CONFLICT (tenant_id, network, source, account) DO UPDATE SET value = EXCLUDED.value`,
      [k.tenantId, k.network, k.source, k.account, value],
    )
  }

  async insertApiKey(input: NewApiKeyRow): Promise<ApiKeyRow> {
    const savepoint = `nostro_${++this.savepoints}`
    await this.run(`SAVEPOINT ${savepoint}`)
    try {
      await this.run(
        `INSERT INTO ${this.s}.api_keys (id, tenant_id, label, digest, scopes, created_at, expires_at, rate_per_minute) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
        [input.id, input.tenantId, input.label, input.digest, JSON.stringify([...input.scopes]), input.createdAt, input.expiresAt ?? null, input.ratePerMinute ?? null],
      )
      await this.run(`RELEASE SAVEPOINT ${savepoint}`)
    } catch (err) {
      await this.run(`ROLLBACK TO SAVEPOINT ${savepoint}`)
      if (isUniqueViolation(err, 'api_keys_digest_unique')) {
        throw new ConstraintError('api_key_digest_unique', 'that key is already stored')
      }
      throw err
    }
    const [row] = await this.run<ApiKeyDbRow>(`SELECT * FROM ${this.s}.api_keys WHERE id = $1`, [input.id])
    return toApiKey(row!)
  }

  /**
   * Run API-key administration that names a key but no tenant as the login
   * role. A transaction pinned to a tenant stays inside that tenant.
   */
  private async keyAdmin<T>(fn: (run: Run) => Promise<T>): Promise<T> {
    if (this.appRole === undefined || this.pin?.tenant !== undefined) return fn(this.run)
    const before = this.roleLifted
    let restored!: () => void
    const mine = new Promise<void>((resolve) => (restored = resolve))
    this.roleLifted = mine
    try {
      await before
      await this.direct('SET LOCAL ROLE NONE')
      return await fn(this.direct)
    } finally {
      // Also after a refusal the caller may catch. If this statement itself
      // fails, the transaction is aborted and runs nothing more.
      await this.direct(`SET LOCAL ROLE ${quoteRole(this.appRole)}`).catch(() => undefined)
      if (this.roleLifted === mine) this.roleLifted = undefined
      restored()
    }
  }

  async revokeApiKey(id: string, at: Date): Promise<ApiKeyRow> {
    return this.keyAdmin(async (run) => {
      const [row] = await run<ApiKeyDbRow>(`SELECT * FROM ${this.s}.api_keys WHERE id = $1 FOR UPDATE`, [id])
      if (row === undefined) throw new NotFoundError('api_key', id)
      if (row.revoked_at === null) {
        await run(`UPDATE ${this.s}.api_keys SET revoked_at = $2 WHERE id = $1`, [id, at])
      }
      const [updated] = await run<ApiKeyDbRow>(`SELECT * FROM ${this.s}.api_keys WHERE id = $1`, [id])
      return toApiKey(updated!)
    })
  }

  async replaceApiKey(id: string, replacedBy: string, expiresAt: Date): Promise<ApiKeyRow> {
    return this.keyAdmin(async (run) => {
      const [row] = await run<ApiKeyDbRow>(`SELECT * FROM ${this.s}.api_keys WHERE id = $1 FOR UPDATE`, [id])
      if (row === undefined) throw new NotFoundError('api_key', id)
      await run(
        `UPDATE ${this.s}.api_keys SET replaced_by = $2, expires_at = LEAST(COALESCE(expires_at, $3), $3) WHERE id = $1`,
        [id, replacedBy, expiresAt],
      )
      const [updated] = await run<ApiKeyDbRow>(`SELECT * FROM ${this.s}.api_keys WHERE id = $1`, [id])
      return toApiKey(updated!)
    })
  }

  async recordApiKeyUse(uses: readonly { readonly id: string; readonly at: Date }[]): Promise<void> {
    await this.keyAdmin(async (run) => {
      for (const { id, at } of uses) {
        await run(`UPDATE ${this.s}.api_keys SET last_used_at = GREATEST(COALESCE(last_used_at, 'epoch'), $2) WHERE id = $1`, [id, at])
      }
    })
  }

  async insertApiWrite(input: NewApiWriteRow): Promise<ApiWriteRow> {
    const [row] = await this.run<{ seq: string | number }>(
      `INSERT INTO ${this.s}.api_writes (
         request_id, phase, tenant_id, occurred_at, key_id, key_label,
         method, operation_id, subject_id, body_sha256, status_code, problem_code
       ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
       RETURNING seq`,
      [
        input.requestId,
        input.phase,
        input.tenantId,
        input.occurredAt,
        input.keyId,
        input.keyLabel,
        input.method,
        input.operationId,
        input.subjectId,
        input.bodySha256,
        input.statusCode,
        input.problemCode,
      ],
    )
    return Object.freeze({
      ...input,
      seq: Number(row!.seq),
      occurredAt: new Date(input.occurredAt.getTime()),
    })
  }

  async addWatchedAccount(row: WatchedAccountRow): Promise<WatchedAccountRow> {
    if (row.source !== 'discovered') {
      await this.run(`DELETE FROM ${this.s}.ignored_discovered_accounts WHERE tenant_id = $1 AND account = $2`, [
        row.tenantId,
        row.account,
      ])
    }
    const [stored] = await this.run<WatchedDbRow>(
      `INSERT INTO ${this.s}.watched_accounts (tenant_id, account, source, added_at) VALUES ($1, $2, $3, $4)
       ON CONFLICT (tenant_id, account) DO UPDATE SET tenant_id = EXCLUDED.tenant_id
       RETURNING *`,
      [row.tenantId, row.account, row.source, row.addedAt],
    )
    return toWatched(stored!)
  }

  async removeWatchedAccount(tenantId: string, account: string): Promise<boolean> {
    const removed = await this.run<{ account: string; source: string }>(
      `DELETE FROM ${this.s}.watched_accounts WHERE tenant_id = $1 AND account = $2 RETURNING account, source`,
      [tenantId, account],
    )
    if (removed.length === 0) return false
    if (removed[0]!.source === 'discovered') {
      await this.run(
        `INSERT INTO ${this.s}.ignored_discovered_accounts (tenant_id, account, removed_at) VALUES ($1, $2, $3)
         ON CONFLICT (tenant_id, account) DO UPDATE SET removed_at = EXCLUDED.removed_at`,
        [tenantId, account, this.now()],
      )
    }
    return true
  }

  async addDiscoveryRule(n: NewDiscoveryRule): Promise<DiscoveryRule> {
    assertValidNewDiscoveryRule(n)
    const now = this.now()
    const [existing] = await this.run<DiscoveryRuleDbRow>(
      `SELECT * FROM ${this.s}.discovery_rules WHERE tenant_id = $1 AND sponsor = $2`,
      [n.tenantId, n.sponsor],
    )
    if (existing !== undefined) {
      const [updated] = await this.run<DiscoveryRuleDbRow>(
        `UPDATE ${this.s}.discovery_rules SET max_accounts = $1, updated_at = $2 WHERE tenant_id = $3 AND sponsor = $4 RETURNING *`,
        [n.maxAccounts ?? Number(existing.max_accounts), now, n.tenantId, n.sponsor],
      )
      return toDiscoveryRule(updated!)
    }
    const [created] = await this.run<DiscoveryRuleDbRow>(
      `INSERT INTO ${this.s}.discovery_rules (id, tenant_id, sponsor, max_accounts, created_at, updated_at)
       VALUES ($1, $2, $3, $4, $5, $6) RETURNING *`,
      [this.ids(), n.tenantId, n.sponsor, n.maxAccounts ?? 1_000, now, now],
    )
    return toDiscoveryRule(created!)
  }

  async removeDiscoveryRule(tenantId: string, sponsor: string): Promise<boolean> {
    const removed = await this.run<{ sponsor: string }>(
      `DELETE FROM ${this.s}.discovery_rules WHERE tenant_id = $1 AND sponsor = $2 RETURNING sponsor`,
      [tenantId, sponsor],
    )
    return removed.length > 0
  }

  async recordDiscoveryRun(
    tenantId: string,
    sponsor: string,
    result: { readonly at: Date; readonly count: number; readonly error: string | null },
  ): Promise<DiscoveryRule | null> {
    const [row] = await this.run<DiscoveryRuleDbRow>(
      `UPDATE ${this.s}.discovery_rules
          SET last_run_at = $1, last_count = $2, last_error = $3, updated_at = $4
        WHERE tenant_id = $5 AND sponsor = $6
        RETURNING *`,
      [result.at, result.count, result.error, this.now(), tenantId, sponsor],
    )
    return row === undefined ? null : toDiscoveryRule(row)
  }

  async setWalletLimit(n: NewWalletLimit): Promise<WalletLimit> {
    assertValidNewWalletLimit(n)
    const now = this.now()
    const [row] = await this.run<WalletLimitDbRow>(
      `INSERT INTO ${this.s}.wallet_limits (id, tenant_id, account, asset, min_decimals, min_amount, max_decimals, max_amount, created_at, updated_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
       ON CONFLICT (tenant_id, account, asset) DO UPDATE SET
         min_decimals = EXCLUDED.min_decimals,
         min_amount = EXCLUDED.min_amount,
         max_decimals = EXCLUDED.max_decimals,
         max_amount = EXCLUDED.max_amount,
         updated_at = EXCLUDED.updated_at
       RETURNING *`,
      [
        this.ids(),
        n.tenantId,
        n.account,
        n.asset,
        n.minAmount?.decimals ?? null,
        n.minAmount?.raw.toString() ?? null,
        n.maxAmount?.decimals ?? null,
        n.maxAmount?.raw.toString() ?? null,
        now,
        now,
      ],
    )
    return toWalletLimit(row!)
  }

  async removeWalletLimit(tenantId: string, account: string, assetId: AssetId): Promise<boolean> {
    const removed = await this.run<{ id: string }>(
      `DELETE FROM ${this.s}.wallet_limits WHERE tenant_id = $1 AND account = $2 AND asset = $3 RETURNING id`,
      [tenantId, account, assetId],
    )
    return removed.length > 0
  }

  async recordSyncState(state: SyncStateRow): Promise<void> {
    await this.run(
      `INSERT INTO ${this.s}.sync_state (tenant_id, network, source, account, cursor, last_attempt_at, last_success_at, caught_up, last_error, last_error_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
       ON CONFLICT (tenant_id, network, source, account) DO UPDATE SET
         cursor = EXCLUDED.cursor, last_attempt_at = EXCLUDED.last_attempt_at, last_success_at = EXCLUDED.last_success_at,
         caught_up = EXCLUDED.caught_up, last_error = EXCLUDED.last_error, last_error_at = EXCLUDED.last_error_at`,
      [
        state.tenantId,
        state.network,
        state.source,
        state.account,
        state.cursor,
        state.lastAttemptAt,
        state.lastSuccessAt,
        state.caughtUp,
        state.lastError,
        state.lastErrorAt,
      ],
    )
  }

  async recordDeliveryAttempt(attempt: NewDeliveryAttempt): Promise<DeliveryAttempt> {
    const [row] = await this.run<DeliveryAttemptRow>(
      `INSERT INTO ${this.s}.webhook_delivery_attempts
         (id, tenant_id, consumer, event_id, event_seq, attempt_at, http_status, error, duration_ms, outcome)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) RETURNING *`,
      [this.ids(), attempt.tenantId, attempt.consumer, attempt.eventId, attempt.eventSeq, attempt.at, attempt.httpStatus, attempt.error, attempt.durationMs, attempt.outcome],
    )
    await this.run(
      `DELETE FROM ${this.s}.webhook_delivery_attempts
         WHERE tenant_id = $1 AND consumer = $2 AND (
           seq < (SELECT seq FROM ${this.s}.webhook_delivery_attempts
                  WHERE tenant_id = $3 AND consumer = $4
                  ORDER BY seq DESC LIMIT 1 OFFSET $5)
           OR attempt_at < $6
         )`,
      [attempt.tenantId, attempt.consumer, attempt.tenantId, attempt.consumer, DELIVERY_ATTEMPT_LIMIT - 1, new Date(attempt.at.getTime() - DELIVERY_ATTEMPT_TTL_MS)],
    )
    return toDeliveryAttempt(row!)
  }

  async setWebhookRetryState(tenantId: string, consumer: string, state: WebhookRetryState): Promise<void> {
    await this.run(
      `INSERT INTO ${this.s}.webhook_retry_states (tenant_id, consumer, consecutive_failures, next_attempt_at, last_failure_reason)
       VALUES ($1, $2, $3, $4, $5)
       ON CONFLICT (tenant_id, consumer) DO UPDATE SET
         consecutive_failures = EXCLUDED.consecutive_failures,
         next_attempt_at = EXCLUDED.next_attempt_at,
         last_failure_reason = EXCLUDED.last_failure_reason`,
      [tenantId, consumer, state.consecutiveFailures, state.nextAttemptAt, state.lastFailureReason ?? null],
    )
  }

  async clearWebhookRetryState(tenantId: string, consumer: string): Promise<void> {
    await this.run(`DELETE FROM ${this.s}.webhook_retry_states WHERE tenant_id = $1 AND consumer = $2`, [tenantId, consumer])
  }

  async parkEvent(tenantId: string, consumer: string, eventSeq: number, reason: string): Promise<ParkedEvent> {
    const [row] = await this.run<ParkedEventRow>(
      `INSERT INTO ${this.s}.webhook_parked_events (id, tenant_id, consumer, event_seq, parked_at, parked_reason, refusal_count)
       VALUES ($1, $2, $3, $4, $5, $6, 1) RETURNING *`,
      [this.ids(), tenantId, consumer, eventSeq, this.now(), reason],
    )
    return toParkedEvent(row!)
  }

  async unparkEvent(tenantId: string, consumer: string, eventSeq: number): Promise<void> {
    await this.run(
      `DELETE FROM ${this.s}.webhook_parked_events WHERE tenant_id = $1 AND consumer = $2 AND event_seq = $3`,
      [tenantId, consumer, eventSeq],
    )
  }

  async clearParkedEventsBeforeSeq(tenantId: string, consumer: string, seq: number): Promise<void> {
    await this.run(
      `DELETE FROM ${this.s}.webhook_parked_events WHERE tenant_id = $1 AND consumer = $2 AND event_seq < $3`,
      [tenantId, consumer, seq],
    )
  }

  async setIdempotencyKey(key: IdempotencyKey): Promise<void> {
    await this.run(
      `INSERT INTO ${this.s}.idempotency_keys (id, tenant_id, fingerprint, status_code, response_body, created_at, expires_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7)
       ON CONFLICT (tenant_id, fingerprint) DO UPDATE SET
         id = EXCLUDED.id, status_code = EXCLUDED.status_code, response_body = EXCLUDED.response_body,
         created_at = EXCLUDED.created_at, expires_at = EXCLUDED.expires_at`,
      [key.id, key.tenantId, key.fingerprint, key.statusCode, key.responseBody, key.createdAt, key.expiresAt],
    )
  }

  /** Expired keys of every tenant; a transaction pinned to a tenant prunes only that tenant's. */
  async pruneIdempotencyKeys(before: Date): Promise<number> {
    return this.keyAdmin(async (run) => {
      const rows = await run<{ id: string }>(`DELETE FROM ${this.s}.idempotency_keys WHERE expires_at <= $1 RETURNING id`, [before])
      return rows.length
    })
  }

  async rewindConsumer(input: RewindInput): Promise<Rewind | null> {
    const key = eventCursorKey(input.tenantId, input.consumer)
    const current = await this.getCursor(key)
    if ((current === null ? 0 : Number(current)) !== input.expectedSeq) return null
    await this.setCursor(key, String(input.toSeq))
    const [row] = await this.run<RewindRow>(
      `INSERT INTO ${this.s}.webhook_rewinds (id, tenant_id, consumer, from_seq, to_seq, actor, at)
       VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING *`,
      [this.ids(), input.tenantId, input.consumer, input.expectedSeq, input.toSeq, input.actor, input.at],
    )
    return toRewind(row!)
  }

  async pruneEventsBefore(tenantId: string, olderThan: Date): Promise<PruneEventsResult> {
    if (!Number.isFinite(olderThan.getTime())) throw new Error('olderThan must be a valid date')
    await this.run('SELECT pg_advisory_xact_lock(hashtext($1))', [`nostro:events:${this.s}:${tenantId}`])
    const [bounds] = await this.run<{ prefix_through: string | number | null; consumer_through: string | number | null }>(
      `SELECT
         coalesce(
           (SELECT min(seq) - 1 FROM ${this.s}.events WHERE tenant_id = $1 AND created_at > $2),
           (SELECT max(seq) FROM ${this.s}.events WHERE tenant_id = $1),
           0
         ) AS prefix_through,
         (SELECT min(value::bigint) FROM ${this.s}.cursors
           WHERE tenant_id = $1 AND network = 'nostro' AND source = 'outbox') AS consumer_through`,
      [tenantId, olderThan],
    )
    const prefixThrough = Number(bounds?.prefix_through ?? 0)
    const safeThrough = Math.min(prefixThrough, bounds?.consumer_through == null ? prefixThrough : Number(bounds.consumer_through))
    await this.run("SELECT set_config('nostro.event_prune', 'on', true)")
    const removed = await this.run<{ seq: string | number }>(
      `DELETE FROM ${this.s}.events
        WHERE tenant_id = $1 AND seq <= $2 AND created_at <= $3
        RETURNING seq`,
      [tenantId, safeThrough, olderThan],
    )
    const lastRemoved = removed.reduce((max, row) => Math.max(max, Number(row.seq)), 0)
    if (lastRemoved > 0) {
      await this.run(
        `INSERT INTO ${this.s}.event_prune_state (tenant_id, pruned_through)
         VALUES ($1, $2)
         ON CONFLICT (tenant_id) DO UPDATE
           SET pruned_through = greatest(${this.s}.event_prune_state.pruned_through, EXCLUDED.pruned_through)`,
        [tenantId, lastRemoved],
      )
    }
    return { deleted: removed.length, prunedThrough: Math.max(await this.getEventsPrunedThrough(tenantId), lastRemoved) }
  }

  async insertEntity(n: NewEntity): Promise<Entity> {
    assertValidNewEntity(n)
    if (await this.getEntity(n.tenantId, n.id) !== null) {
      throw new ConstraintError('entity_duplicate', `entity ${n.id} already exists in this tenant`)
    }
    const record: Entity = Object.freeze({ ...n, createdAt: this.now() })
    try {
      await this.run(
        `INSERT INTO ${this.s}.entities (id, tenant_id, name, created_at) VALUES ($1, $2, $3, $4)`,
        [record.id, record.tenantId, record.name, record.createdAt],
      )
    } catch (err) {
      if (err instanceof Error && 'code' in err && err.code === '23505') {
        throw new ConstraintError('entity_duplicate', `entity ${n.id} already exists in this tenant`)
      }
      throw err
    }
    return record
  }

  async assignAccountEntity(n: NewAccountEntity): Promise<AccountEntity> {
    assertValidNewAccountEntity(n)
    if (await this.getEntity(n.tenantId, n.entityId) === null) {
      throw new ConstraintError('entity_unknown', `entity ${n.entityId} does not exist in this tenant`)
    }
    const record: AccountEntity = Object.freeze({
      ...n,
      createdAt: this.now(),
    })
    await this.run(
      `INSERT INTO ${this.s}.account_entities (tenant_id, network, account, entity_id, created_at)
       VALUES ($1, $2, $3, $4, $5)
       ON CONFLICT (tenant_id, network, account)
       DO UPDATE SET entity_id = excluded.entity_id, created_at = excluded.created_at`,
      [record.tenantId, record.network, record.account, record.entityId, record.createdAt],
    )
    return record
  }

  async linkInternalTransfer(n: NewInternalTransferLink): Promise<InternalTransferLink> {
    assertValidNewInternalTransferLink(n)
    const a = await this.lockMovement(n.tenantId, n.movementIds[0])
    const b = await this.lockMovement(n.tenantId, n.movementIds[1])
    if (a.network !== n.network || b.network !== n.network) {
      throw new ConstraintError('internal_transfer_invalid', 'both movements must be on the transfer network')
    }
    const sameEntity = a.entityId === b.entityId
    if (sameEntity !== n.sameEntity) {
      throw new ConstraintError('internal_transfer_invalid', 'sameEntity disagrees with the linked movements')
    }
    if (
      (
        await this.listInternalTransferLinks({
          tenantId: n.tenantId,
          movementIds: n.movementIds,
        })
      ).length > 0
    ) {
      throw new ConstraintError(
        'internal_transfer_duplicate',
        'a movement is already part of another internal transfer',
      )
    }
    const [movementA, movementB] = [...n.movementIds].sort() as [string, string]
    const record: InternalTransferLink = Object.freeze({
      ...n,
      id: this.ids(),
      movementIds: Object.freeze([movementA, movementB]) as readonly [string, string],
      sameEntity,
      createdAt: this.now(),
    })
    try {
      await this.run(
        `INSERT INTO ${this.s}.internal_transfer_links
           (id, tenant_id, network, tx_hash, movement_a, movement_b, same_entity, created_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
        [
          record.id,
          record.tenantId,
          record.network,
          record.txHash,
          movementA,
          movementB,
          sameEntity,
          record.createdAt,
        ],
      )
    } catch (err) {
      if (err instanceof Error && ('code' in err && err.code === '23505' || err.message.includes('internal transfer'))) {
        throw new ConstraintError('internal_transfer_duplicate', 'a movement is already part of another internal transfer')
      }
      throw err
    }
    return record
  }

  async insertAccountOpening(opening: NewAccountOpening): Promise<AccountOpening> {
    assertValidNewAccountOpening(opening)
    if (await this.getAccountOpening(opening.tenantId, opening.network, opening.account) !== null) {
      throw new ConstraintError('account_opening_duplicate', `${opening.network}:${opening.account} already has an opening`)
    }
    const [movement] = await this.run(
      `SELECT 1 FROM ${this.s}.movements WHERE tenant_id = $1 AND network = $2 AND account = $3 LIMIT 1`,
      [opening.tenantId, opening.network, opening.account],
    )
    if (movement !== undefined) {
      throw new ConstraintError('account_opening_has_movements', `${opening.network}:${opening.account} already has movements`)
    }
    const record: AccountOpening = Object.freeze({
      ...opening,
      id: this.ids(),
      occurredAt: opening.occurredAt ?? this.now(),
      balances: opening.balances,
      note: opening.note ?? null,
      createdAt: this.now(),
    })
    await this.run(
      `INSERT INTO ${this.s}.account_openings
         (id, tenant_id, network, account, ledger, occurred_at, balances_json, note, created_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
      [
        record.id,
        record.tenantId,
        record.network,
        record.account,
        record.ledger,
        record.occurredAt,
        JSON.stringify(record.balances.map(storedOpeningBalance)),
        record.note,
        record.createdAt,
      ],
    )
    return record
  }

  async pinNetwork(pin: { readonly label: string; readonly passphrase: string }): Promise<void> {
    await this.run(`INSERT INTO ${this.s}.networks (label, passphrase, pinned_at) VALUES ($1, $2, now()) ON CONFLICT (label) DO NOTHING`, [pin.label, pin.passphrase])
  }

  async insertMovementSourceRecords(records: readonly MovementSourceRecord[]): Promise<void> {
    for(const r of records){
      const movement=await this.getMovement(r.tenantId,r.movementId)
      if(movement===null||movement.network!==r.network) throw new Error('source record movement is missing or outside its tenant/network')
      const [row]=await this.run<{id:string}>(`INSERT INTO ${this.s}.source_records(tenant_id,network,kind,horizon_id,digest,json,first_seen_at)
        VALUES($1,$2,$3,$4,$5,$6::jsonb,$7) ON CONFLICT(tenant_id,network,kind,horizon_id,digest) DO UPDATE SET digest=EXCLUDED.digest RETURNING id`,
      [r.tenantId,r.network,r.kind,r.id,r.digest,JSON.stringify(r.json),r.firstSeenAt])
      await this.run(`INSERT INTO ${this.s}.movement_source_records(tenant_id,movement_id,source_record_id) VALUES($1,$2,$3) ON CONFLICT DO NOTHING`,[r.tenantId,r.movementId,row!.id])
    }
  }

  async insertMovements(batch: readonly NewMovement[]): Promise<InsertMovementsResult> {
    batch.forEach(assertValidNewMovement)
    if (batch.length === 0) return { inserted: [], duplicates: [], conflicts: [] }

    // Keep only the first input for each dedupe key in the SQL input. Repeated
    // keys in the same batch are classified against the final stored row below,
    // just as the original sequential implementation classified them.
    const unique: { ordinal: number; movement: NewMovement; id: string }[] = []
    const seen = new Set<string>()

    // Batch-resolve account->entity assignments for all distinct (tenantId, network, account) tuples
    const accountKey = (tenantId: string, network: string, account: string) => `${tenantId}\0${network}\0${account}`
    const accountMap = new Map<string, { tenant_id: string; network: string; account: string }>()
    for (const m of batch) {
      if (m.entityId == null) {
        const k = accountKey(m.tenantId, m.network, m.account)
        if (!accountMap.has(k)) accountMap.set(k, { tenant_id: m.tenantId, network: m.network, account: m.account })
      }
    }
    const assignmentByAccount = new Map<string, string>()
    if (accountMap.size > 0) {
      const accountPairs = [...accountMap.values()]
      for (let i = 0; i < accountPairs.length; i += 1_000) {
        const chunk = accountPairs.slice(i, i + 1_000)
        const rows = await this.run<{ tenant_id: string; network: string; account: string; entity_id: string }>(
          `SELECT ae.tenant_id, ae.network, ae.account, ae.entity_id
             FROM ${this.s}.account_entities ae
             JOIN jsonb_to_recordset($1::jsonb) AS x(tenant_id text, network text, account text)
               ON ae.tenant_id = x.tenant_id AND ae.network = x.network AND ae.account = x.account`,
          [JSON.stringify(chunk)],
        )
        for (const r of rows) {
          assignmentByAccount.set(accountKey(r.tenant_id, r.network, r.account), r.entity_id)
        }
      }
    }

    const entityIds: (string | null)[] = batch.map((m) =>
      m.entityId ?? assignmentByAccount.get(accountKey(m.tenantId, m.network, m.account)) ?? null,
    )

    // Batch-verify all non-null entityIds exist in their respective tenants
    const entityKey = (tenantId: string, id: string) => `${tenantId}\0${id}`
    const entityChecks = new Map<string, { tenant_id: string; id: string }>()
    for (let i = 0; i < batch.length; i++) {
      const entityId = entityIds[i]!
      if (entityId !== null) {
        const k = entityKey(batch[i]!.tenantId, entityId)
        if (!entityChecks.has(k)) entityChecks.set(k, { tenant_id: batch[i]!.tenantId, id: entityId })
      }
    }
    if (entityChecks.size > 0) {
      const foundEntities = new Set<string>()
      const checkList = [...entityChecks.values()]
      for (let i = 0; i < checkList.length; i += 1_000) {
        const chunk = checkList.slice(i, i + 1_000)
        const rows = await this.run<{ tenant_id: string; id: string }>(
          `SELECT e.tenant_id, e.id
             FROM ${this.s}.entities e
             JOIN jsonb_to_recordset($1::jsonb) AS x(tenant_id text, id text)
               ON e.tenant_id = x.tenant_id AND e.id = x.id`,
          [JSON.stringify(chunk)],
        )
        for (const r of rows) foundEntities.add(entityKey(r.tenant_id, r.id))
      }
      for (const [k, pair] of entityChecks) {
        if (!foundEntities.has(k)) {
          throw new ConstraintError('entity_unknown', `entity ${pair.id} does not exist in this tenant`)
        }
      }
    }
    const inputRows = batch.map((movement, ordinal) => {
      const key = JSON.stringify([movement.tenantId, movement.network, movement.source, movement.externalId])
      const [memoType, memoValue, memoText] = memoColumns(movement.memo)
      const [originMemoType, originMemoValue, originMemoText] = memoColumns(movement.origin?.memo ?? null)
      const row = {
        ordinal,
        id: this.ids(),
        tenant_id: movement.tenantId,
        network: movement.network,
        source: movement.source,
        external_id: movement.externalId,
        revision: movement.revision ?? 1,
        account: movement.account,
        entity_id: entityIds[ordinal] ?? null,
        direction: movement.direction,
        kind: movement.kind,
        asset: movement.amount.asset,
        decimals: movement.amount.decimals,
        amount: movement.amount.raw.toString(),
        counter_asset: movement.counterAmount?.asset ?? null,
        counter_decimals: movement.counterAmount?.decimals ?? null,
        counter_amount: movement.counterAmount?.raw.toString() ?? null,
        counterparty: movement.counterparty ?? null,
        muxed_id: movement.muxedId == null ? null : movement.muxedId.toString(),
        memo_type: memoType,
        memo_value: memoValue,
        memo_text: memoText === null ? null : memoText.toString('base64'),
        origin_balance_id: movement.origin?.balanceId ?? null,
        origin_creator: movement.origin?.creator ?? null,
        origin_memo_type: originMemoType,
        origin_memo_value: originMemoValue,
        origin_memo_text: originMemoText === null ? null : originMemoText.toString('base64'),
        origin_tx_hash: movement.origin?.txHash ?? null,
        origin_ledger: movement.origin?.ledger ?? null,
        ledger: movement.ledger,
        tx_hash: movement.txHash ?? null,
        operation_id: movement.operationId ?? null,
        occurred_at: movement.occurredAt.toISOString(),
        enrichment: movement.enrichment ?? 'complete',
        disposition: 'pending',
        ignored_reason: null,
        created_at: this.now().toISOString(),
      }
      if (!seen.has(key)) {
        seen.add(key)
        unique.push({ ordinal, movement, id: row.id })
      }
      return { key, row }
    })

    const uniqueOrdinals = new Set(unique.map(({ ordinal }) => ordinal))
    const uniqueRows = inputRows.filter(({ row }) => uniqueOrdinals.has(row.ordinal)).map(({ row }) => row)
    const insertedRows: MovementRow[] = []
    for (let i = 0; i < uniqueRows.length; i += 1_000) {
      const chunk = uniqueRows.slice(i, i + 1_000)
      const rows = await this.run<MovementRow>(
        `INSERT INTO ${this.s}.movements (
           id, tenant_id, network, source, external_id, revision, account, entity_id, direction, kind,
           asset, decimals, amount, counter_asset, counter_decimals, counter_amount, counterparty, muxed_id, memo_type, memo_value, memo_text,
           origin_balance_id, origin_creator, origin_memo_type, origin_memo_value, origin_memo_text,
           origin_tx_hash, origin_ledger,
           ledger, tx_hash, operation_id, occurred_at, enrichment, disposition, ignored_reason, created_at
         )
         SELECT id, tenant_id, network, source, external_id, revision, account, entity_id, direction, kind,
                asset, decimals, amount, counter_asset, counter_decimals, counter_amount, counterparty, muxed_id, memo_type, memo_value,
                CASE WHEN memo_text IS NULL THEN NULL ELSE decode(memo_text, 'base64') END,
                origin_balance_id, origin_creator, origin_memo_type, origin_memo_value,
                CASE WHEN origin_memo_text IS NULL THEN NULL ELSE decode(origin_memo_text, 'base64') END,
                origin_tx_hash, origin_ledger,
                ledger, tx_hash, operation_id, occurred_at, enrichment, disposition, ignored_reason, created_at
           FROM jsonb_to_recordset($1::jsonb) AS x(
             ordinal integer, id text, tenant_id text, network text, source text, external_id text,
             revision integer, account text, entity_id text, direction text, kind text, asset text, decimals integer,
             amount numeric, counter_asset text, counter_decimals integer, counter_amount numeric, counterparty text, muxed_id numeric, memo_type text, memo_value text,
             memo_text text, origin_balance_id text, origin_creator text, origin_memo_type text,
             origin_memo_value text, origin_memo_text text, origin_tx_hash text, origin_ledger bigint,
             ledger bigint, tx_hash text, operation_id text, occurred_at timestamptz,
             enrichment text, disposition text, ignored_reason text, created_at timestamptz
           )
          ORDER BY ordinal
         ON CONFLICT ON CONSTRAINT movements_dedupe DO NOTHING
         RETURNING *`,
        [JSON.stringify(chunk)],
      )
      insertedRows.push(...rows)
    }

    const existingRows: MovementRow[] = []
    for (let i = 0; i < unique.length; i += 1_000) {
      const chunk = unique.slice(i, i + 1_000).map(({ movement }) => ({
        tenant_id: movement.tenantId,
        network: movement.network,
        source: movement.source,
        external_id: movement.externalId,
      }))
      const rows = await this.run<MovementRow>(
        `SELECT m.* FROM ${this.s}.movements m
         JOIN jsonb_to_recordset($1::jsonb) AS x(
           tenant_id text, network text, source text, external_id text
         ) ON m.tenant_id = x.tenant_id AND m.network = x.network
           AND m.source = x.source AND m.external_id = x.external_id`,
        [JSON.stringify(chunk)],
      )
      existingRows.push(...rows)
    }
    const keyOf = (value: Pick<NewMovement, 'tenantId' | 'network' | 'source' | 'externalId'>) =>
      JSON.stringify([value.tenantId, value.network, value.source, value.externalId])
    const storedByKey = new Map(existingRows.map((row) => [keyOf({
      tenantId: row.tenant_id,
      network: row.network,
      source: row.source,
      externalId: row.external_id,
    }), toMovement(row)]))
    const insertedKeys = new Set(insertedRows.map((row) => keyOf({
      tenantId: row.tenant_id,
      network: row.network,
      source: row.source,
      externalId: row.external_id,
    })))
    const inserted: Movement[] = []
    const duplicates: Movement[] = []
    const conflicts: MovementConflict[] = []
    const firstOrdinalByKey = new Map(unique.map(({ movement, ordinal }) => [keyOf(movement), ordinal]))
    for (const [ordinal, movement] of batch.entries()) {
      const key = keyOf(movement)
      const existing = storedByKey.get(key)!
      if (firstOrdinalByKey.get(key) === ordinal && insertedKeys.has(key)) {
        inserted.push(existing)
      } else if (sameFacts(existing, movement)) {
        duplicates.push(existing)
      } else {
        conflicts.push({ existing, incoming: movement })
      }
    }
    await this.emitAll(inserted.map(movementRecorded))
    return { inserted, duplicates, conflicts }
  }

  async upsertTokenRegistration(n: NewTokenRegistration): Promise<TokenRegistration> {
    assertValidNewToken(n)
    const at = this.now().toISOString()
    const [row] = await this.run<TokenRegistrationRow>(
      `INSERT INTO ${this.s}.token_registrations
         (network, asset, canonical_asset, contract_id, decimals, symbol, name, created_at, updated_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $8)
       ON CONFLICT (network, asset) DO UPDATE SET
         contract_id = coalesce(excluded.contract_id, ${this.s}.token_registrations.contract_id),
         symbol = coalesce(excluded.symbol, ${this.s}.token_registrations.symbol),
         name = coalesce(excluded.name, ${this.s}.token_registrations.name),
         updated_at = excluded.updated_at
       RETURNING *`,
      [n.network, n.asset, n.canonicalAsset ?? null, n.contractId ?? null, n.decimals, n.symbol ?? null, n.name ?? null, at],
    )
    return toTokenRegistration(row!)
  }

  async upsertClaimableBalance(
    n: NewClaimableBalance,
    options?: { readonly announce?: boolean },
  ): Promise<ClaimableUpsertResult> {
    assertValidNewClaimableBalance(n)
    const at = this.now().toISOString()
    const existing = await this.getClaimableBalance(n.tenantId, n.network, n.balanceId)
    if (existing !== null && existing.status !== 'waiting') return { record: existing, announced: false }
    const [memoType, memoValue, memoText] = memoColumns(n.memo)
    if (existing === null) {
      const [row] = await this.run<ClaimableBalanceRow>(
        `INSERT INTO ${this.s}.claimable_balances
           (id, tenant_id, network, account, balance_id, asset, decimals, amount, creator,
            memo_type, memo_value, memo_text, tx_hash, ledger, claimable_from, claimable_until,
            conditions, status, created_at, updated_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16,
                 CASE WHEN $17::jsonb IS NULL THEN NULL ELSE $17::jsonb END, $18, $19, $19)
         RETURNING *`,
        [
          this.ids(), n.tenantId, n.network, n.account, n.balanceId, n.amount.asset, n.amount.decimals,
          n.amount.raw.toString(), n.creator ?? null, memoType, memoValue, memoText,
          n.txHash ?? null, n.ledger, n.claimableFrom, n.claimableUntil,
          n.conditions === undefined || n.conditions === null ? null : JSON.stringify(n.conditions),
          n.status ?? 'waiting', at,
        ],
      )
      const record = toClaimableBalance(row!)
      const announced = options?.announce === true && record.status === 'waiting'
      if (announced) await this.emit(claimableBalanceWaiting(record))
      return { record, announced }
    }
    const [row] = await this.run<ClaimableBalanceRow>(
      `UPDATE ${this.s}.claimable_balances SET
         amount = $1, decimals = $2, creator = coalesce($3, creator),
         memo_type = $4, memo_value = $5, memo_text = $6, tx_hash = coalesce($7, tx_hash),
         ledger = coalesce($8, ledger), claimable_from = $9, claimable_until = $10,
         conditions = CASE WHEN $11::jsonb IS NULL THEN NULL ELSE $11::jsonb END, updated_at = $12
       WHERE tenant_id = $13 AND network = $14 AND balance_id = $15
       RETURNING *`,
      [
        n.amount.raw.toString(), n.amount.decimals, n.creator ?? null, memoType, memoValue, memoText,
        n.txHash ?? null, n.ledger, n.claimableFrom, n.claimableUntil,
        n.conditions === undefined || n.conditions === null ? null : JSON.stringify(n.conditions),
        at, n.tenantId, n.network, n.balanceId,
      ],
    )
    return { record: toClaimableBalance(row!), announced: false }
  }

  async setClaimableBalanceStatus(
    tenantId: string,
    network: string,
    balanceId: string,
    status: ClaimableStatus,
  ): Promise<ClaimableBalance> {
    const [row] = await this.run<ClaimableBalanceRow>(
      `UPDATE ${this.s}.claimable_balances SET status = $1, updated_at = $2
       WHERE tenant_id = $3 AND network = $4 AND balance_id = $5
       RETURNING *`,
      [status, this.now().toISOString(), tenantId, network, balanceId],
    )
    if (row === undefined) throw new NotFoundError('claimable_balance', balanceId)
    return toClaimableBalance(row)
  }

  async recordMovementConfirmation(n: NewMovementConfirmation): Promise<MovementConfirmation> {
    assertValidConfirmationStatus(n.status)
    if (await this.getMovement(n.tenantId, n.movementId) === null) {
      throw new NotFoundError('movement', n.movementId)
    }
    const at = (n.checkedAt ?? this.now()).toISOString()
    const [row] = await this.run<MovementConfirmationRow>(
      `INSERT INTO ${this.s}.movement_confirmations
         (tenant_id, movement_id, status, horizon, checked_at, first_attempt_at, attempts, evidence)
       VALUES ($1, $2, $3, $4, $5, $5, 1, CASE WHEN $6::jsonb IS NULL THEN NULL ELSE $6::jsonb END)
       ON CONFLICT (tenant_id, movement_id) DO UPDATE SET
         status = excluded.status,
         horizon = excluded.horizon,
         checked_at = excluded.checked_at,
         attempts = ${this.s}.movement_confirmations.attempts + 1,
         evidence = excluded.evidence
       RETURNING *`,
      [
        n.tenantId, n.movementId, n.status, n.horizon, at,
        n.evidence === undefined || n.evidence === null ? null : JSON.stringify(n.evidence),
      ],
    )
    return toMovementConfirmation(row!)
  }

  async setDisposition(
    tenantId: string,
    movementId: string,
    disposition: Disposition,
    reason?: string,
  ): Promise<Movement> {
    const m = await this.lockMovement(tenantId, movementId)
    const allocations = await this.listAllocations({ tenantId, movementId })
    const exceptions = await this.listExceptions({ tenantId, movementId })
    checkDisposition(m, allocations, exceptions, disposition, reason,refundCoverage(m,await this.listRefundLinks({tenantId,movementIds:[m.id]})))
    const [row] = await this.run<MovementRow>(
      `UPDATE ${this.s}.movements SET disposition = $3, ignored_reason = $4
       WHERE tenant_id = $1 AND id = $2 RETURNING *`,
      [tenantId, movementId, disposition, disposition === 'ignored' ? reason! : null],
    )
    const next = toMovement(row!)
    if (m.disposition !== disposition) await this.emit(movementDecided(next, m.disposition, allocations))
    return next
  }

  async insertSchedule(n: NewSchedule): Promise<Schedule> {
    const [memoType, memoValue, memoText] = memoColumns(n.memo ?? null)
    const now = this.now()
    const [row] = await this.run<ScheduleRow>(
      `INSERT INTO ${this.s}.schedules (
         id, tenant_id, reference_pattern, account, direction, asset, decimals, amount,
         memo_type, memo_value, memo_text, payers, cadence, start_at, end_at, ended_at, created_at, updated_at, due_after_days, expires_after_days
       ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12::jsonb,$13::jsonb,$14,$15,$16,$17,$18,$19,$20)
       RETURNING *`,
      [this.ids(), n.tenantId, n.referencePattern, n.account, n.direction ?? 'credit', n.amount.asset, n.amount.decimals, n.amount.raw.toString(), memoType, memoValue, memoText, JSON.stringify(n.payers ?? []), JSON.stringify(n.cadence), n.startAt, n.endAt ?? null, null, now, now, n.dueAfterDays ?? 0, n.expiresAfterDays ?? null],
    )
    return toSchedule(row!)
  }

  async advanceSchedule(tenantId: string, id: string, through: Date): Promise<boolean> {
    const [row] = await this.run<ScheduleRow>(
      `SELECT * FROM ${this.s}.schedules WHERE tenant_id = $1 AND id = $2 FOR UPDATE`, [tenantId, id],
    )
    if (!row || row.ended_at || (row.generated_through && row.generated_through >= through)) return false
    await this.run(`UPDATE ${this.s}.schedules SET generated_through = $1 WHERE tenant_id = $2 AND id = $3`,
      [through, tenantId, id])
    return true
  }

  async endSchedule(tenantId: string, id: string, endedAt: Date): Promise<Schedule> {
    const [row] = await this.run<ScheduleRow>(
      `UPDATE ${this.s}.schedules SET ended_at = $3, updated_at = $4 WHERE tenant_id = $1 AND id = $2 RETURNING *`,
      [tenantId, id, endedAt, this.now()],
    )
    if (row === undefined) throw new NotFoundError('expectation', id)
    return toSchedule(row)
  }

  async insertExpectations(batch: readonly NewExpectation[]): Promise<Expectation[]> {
    for (let i = 0; i < batch.length; i++) {
      try {
        assertValidNewExpectation(batch[i]!)
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err)
        if (err instanceof ValidationError) throw new ValidationError(`expectation at index ${i}`, msg)
        throw new Error(`expectation at index ${i}: ${msg}`)
      }
    }
    if (batch.length === 0) return []

    // Check duplicate references inside the batch
    const seenRefs = new Set<string>()
    for (let i = 0; i < batch.length; i++) {
      const n = batch[i]!
      const refKey = `${n.tenantId}\0${n.reference}`
      if (seenRefs.has(refKey)) {
        throw new ConstraintError(
          'expectation_reference_unique',
          `expectation at index ${i}: reference ${JSON.stringify(n.reference)} already exists in this tenant`,
        )
      }
      seenRefs.add(refKey)
    }

    // Check existing references in one query per chunk
    const existingRefs = new Set<string>()
    for (let i = 0; i < batch.length; i += 1_000) {
      const chunk = batch.slice(i, i + 1_000).map((n) => ({ tenant_id: n.tenantId, reference: n.reference }))
      const rows = await this.run<{ tenant_id: string; reference: string }>(
        `SELECT e.tenant_id, e.reference
           FROM ${this.s}.expectations e
           JOIN jsonb_to_recordset($1::jsonb) AS x(tenant_id text, reference text)
             ON e.tenant_id = x.tenant_id AND e.reference = x.reference`,
        [JSON.stringify(chunk)],
      )
      for (const r of rows) existingRefs.add(`${r.tenant_id}\0${r.reference}`)
    }
    for (let i = 0; i < batch.length; i++) {
      const n = batch[i]!
      if (existingRefs.has(`${n.tenantId}\0${n.reference}`)) {
        throw new ConstraintError(
          'expectation_reference_unique',
          `expectation at index ${i}: reference ${JSON.stringify(n.reference)} already exists in this tenant`,
        )
      }
    }

    // Resolve muxedId per (tenantId, account) when any item uses muxedId
    const muxedAccounts = new Map<string, { tenantId: string; account: string }>()
    for (const n of batch) {
      if (n.muxedId != null) {
        const k = `${n.tenantId}\0${n.account}`
        if (!muxedAccounts.has(k)) muxedAccounts.set(k, { tenantId: n.tenantId, account: n.account })
      }
    }
    const maxMuxedByAccount = new Map<string, bigint>()
    const usedMuxed = new Set<string>()
    if (muxedAccounts.size > 0) {
      const lockKeys = [...muxedAccounts.values()]
        .map((a) => `nostro:muxed:${this.s}:${a.tenantId}:${a.account}`)
        .sort()
      await this.run('SELECT pg_advisory_xact_lock(hashtext(k)) FROM unnest($1::text[]) AS k', [lockKeys])
      const acctList = [...muxedAccounts.values()].map((a) => ({ tenant_id: a.tenantId, account: a.account }))
      if (batch.some((n) => n.muxedId === 'issue')) {
        const rows = await this.run<{ tenant_id: string; account: string; max: string | null }>(
          `SELECT x.tenant_id, x.account, max(e.muxed_id)::text AS max
             FROM jsonb_to_recordset($1::jsonb) AS x(tenant_id text, account text)
             LEFT JOIN ${this.s}.expectations e
               ON e.tenant_id = x.tenant_id AND e.account = x.account AND e.muxed_id IS NOT NULL
            GROUP BY x.tenant_id, x.account`,
          [JSON.stringify(acctList)],
        )
        for (const r of rows) {
          maxMuxedByAccount.set(`${r.tenant_id}\0${r.account}`, r.max == null ? 0n : BigInt(r.max))
        }
      }
      const explicitMuxed = batch
        .filter((n) => typeof n.muxedId === 'bigint')
        .map((n) => ({ tenant_id: n.tenantId, account: n.account, muxed_id: (n.muxedId as bigint).toString() }))
      if (explicitMuxed.length > 0) {
        const rows = await this.run<{ tenant_id: string; account: string; muxed_id: string }>(
          `SELECT e.tenant_id, e.account, e.muxed_id::text AS muxed_id
             FROM ${this.s}.expectations e
             JOIN jsonb_to_recordset($1::jsonb) AS x(tenant_id text, account text, muxed_id text)
               ON e.tenant_id = x.tenant_id AND e.account = x.account AND e.muxed_id = x.muxed_id::numeric`,
          [JSON.stringify(explicitMuxed)],
        )
        for (const r of rows) usedMuxed.add(`${r.tenant_id}\0${r.account}\0${r.muxed_id}`)
      }
    }

    // Resolve fingerprintSuffix when any item uses fingerprintSuffix
    const fpBuckets = new Map<string, { tenantId: string; account: string; asset: string }>()
    for (const n of batch) {
      if (n.fingerprintSuffix === 'allocate') {
        const k = `${n.tenantId}\0${n.account}\0${n.amount.asset}`
        if (!fpBuckets.has(k)) fpBuckets.set(k, { tenantId: n.tenantId, account: n.account, asset: n.amount.asset })
      }
    }
    const takenFpByBucket = new Map<string, Set<bigint>>()
    const openAmountsByBucket = new Map<string, { decimals: number; raw: bigint }[]>()
    if (fpBuckets.size > 0) {
      const lockKeys = [...fpBuckets.values()]
        .map((b) => `nostro:fingerprint:${this.s}:${b.tenantId}:${b.account}:${b.asset}`)
        .sort()
      await this.run('SELECT pg_advisory_xact_lock(hashtext(k)) FROM unnest($1::text[]) AS k', [lockKeys])
      const bucketList = [...fpBuckets.values()].map((b) => ({ tenant_id: b.tenantId, account: b.account, asset: b.asset }))
      // Open and part-paid invoices hold their suffix, and their amount (or what is left of it)
      // must not be reachable by a new fingerprinted amount (#186).
      const rows = await this.run<{ tenant_id: string; account: string; asset: string; fingerprint_suffix: string | null; decimals: number; outstanding: string }>(
        `SELECT e.tenant_id, e.account, e.asset, e.fingerprint_suffix::text AS fingerprint_suffix, e.decimals,
                (e.amount - CASE WHEN e.status = 'partially_paid'
                   THEN coalesce((SELECT sum(a.amount) FROM ${this.s}.allocations a
                                   WHERE a.tenant_id = e.tenant_id AND a.expectation_id = e.id), 0)
                   ELSE 0 END)::text AS outstanding
           FROM ${this.s}.expectations e
           JOIN jsonb_to_recordset($1::jsonb) AS x(tenant_id text, account text, asset text)
             ON e.tenant_id = x.tenant_id AND e.account = x.account AND e.asset = x.asset
          WHERE e.status IN ('open', 'partially_paid')`,
        [JSON.stringify(bucketList)],
      )
      for (const r of rows) {
        const k = `${r.tenant_id}\0${r.account}\0${r.asset}`
        let set = takenFpByBucket.get(k)
        if (!set) {
          set = new Set()
          takenFpByBucket.set(k, set)
        }
        if (r.fingerprint_suffix != null) set.add(BigInt(r.fingerprint_suffix))
        let amounts = openAmountsByBucket.get(k)
        if (!amounts) {
          amounts = []
          openAmountsByBucket.set(k, amounts)
        }
        amounts.push({ decimals: Number(r.decimals), raw: BigInt(r.outstanding) })
      }
    }

    const now = this.now().toISOString()
    const rowsToInsert = batch.map((n, ordinal) => {
      let muxedId: bigint | null
      if (n.muxedId === 'issue') {
        const ak = `${n.tenantId}\0${n.account}`
        const currentMax = maxMuxedByAccount.get(ak) ?? 0n
        muxedId = issueMuxedId(currentMax)
        maxMuxedByAccount.set(ak, muxedId)
      } else {
        muxedId = n.muxedId ?? null
      }
      if (muxedId !== null) {
        const mk = `${n.tenantId}\0${n.account}\0${muxedId.toString()}`
        if (usedMuxed.has(mk)) {
          throw new ConstraintError(
            'expectation_muxed_id_unique',
            `expectation at index ${ordinal}: muxed id ${muxedId.toString()} is already used on account ${n.account}`,
          )
        }
        usedMuxed.add(mk)
      }

      let fingerprintSuffix: bigint | null = null
      if (n.fingerprintSuffix === 'allocate') {
        const bk = `${n.tenantId}\0${n.account}\0${n.amount.asset}`
        let taken = takenFpByBucket.get(bk)
        if (!taken) {
          taken = new Set()
          takenFpByBucket.set(bk, taken)
        }
        let amounts = openAmountsByBucket.get(bk)
        if (!amounts) {
          amounts = []
          openAmountsByBucket.set(bk, amounts)
        }
        const openAmounts = new Set(amounts.filter((x) => x.decimals === n.amount.decimals).map((x) => x.raw))
        const candidate = pickFingerprintSuffix(n.amount.raw, taken, openAmounts)
        taken.add(candidate)
        fingerprintSuffix = candidate
        // A later item in this batch must not land on this one's amount either.
        amounts.push({ decimals: n.amount.decimals, raw: fingerprintedAmount(n.amount, candidate).raw })
      } else if (n.fingerprintSuffix != null) {
        fingerprintSuffix = n.fingerprintSuffix
      }
      const storedAmount = fingerprintedAmount(n.amount, fingerprintSuffix)

      const [memoType, memoValue, memoText] = memoColumns(n.memo)
      return {
        ordinal,
        id: this.ids(),
        tenant_id: n.tenantId,
        reference: n.reference,
        account: n.account,
        direction: n.direction ?? 'credit',
        asset: storedAmount.asset,
        decimals: storedAmount.decimals,
        amount: storedAmount.raw.toString(),
        muxed_id: muxedId == null ? null : muxedId.toString(),
        memo_type: memoType,
        memo_value: memoValue,
        memo_text: memoText === null ? null : memoText.toString('base64'),
        payers: [...(n.payers ?? [])],
        due_at: n.dueAt == null ? null : n.dueAt.toISOString(),
        expires_at: n.expiresAt == null ? null : n.expiresAt.toISOString(),
        status: 'open',
        metadata: JSON.stringify(n.metadata ?? {}),
        schedule_id: n.scheduleId ?? null,
        schedule_period: n.schedulePeriod ?? null,
        fingerprint_suffix: fingerprintSuffix == null ? null : fingerprintSuffix.toString(),
        created_at: now,
        updated_at: now,
      }
    })

    // The pre-checks above cannot see rows another transaction has not committed yet; the unique
    // indexes catch those. Insert under a savepoint so such a refusal leaves this transaction usable.
    const createdRows: ExpectationRow[] = []
    const savepoint = `nostro_${++this.savepoints}`
    await this.run(`SAVEPOINT ${savepoint}`)
    try {
      for (let i = 0; i < rowsToInsert.length; i += 1_000) {
        const chunk = rowsToInsert.slice(i, i + 1_000)
        const inserted = await this.run<ExpectationRow>(
          `INSERT INTO ${this.s}.expectations (
             id, tenant_id, reference, account, direction, asset, decimals, amount, muxed_id,
             memo_type, memo_value, memo_text, payers, due_at, expires_at, status, metadata, schedule_id, schedule_period,
             fingerprint_suffix, created_at, updated_at
           )
           SELECT id, tenant_id, reference, account, direction, asset, decimals, amount, muxed_id,
                  memo_type, memo_value,
                  CASE WHEN memo_text IS NULL THEN NULL ELSE decode(memo_text, 'base64') END,
                  payers, due_at, expires_at, status, metadata::jsonb, schedule_id, schedule_period, fingerprint_suffix, created_at, updated_at
             FROM jsonb_to_recordset($1::jsonb) AS x(
               ordinal integer, id text, tenant_id text, reference text, account text, direction text,
               asset text, decimals integer, amount numeric, muxed_id numeric,
               memo_type text, memo_value text, memo_text text, payers text[],
               due_at timestamptz, expires_at timestamptz, status text, metadata text, schedule_id text, schedule_period text,
               fingerprint_suffix numeric, created_at timestamptz, updated_at timestamptz
             )
            ORDER BY ordinal
           RETURNING *`,
          [JSON.stringify(chunk)],
        )
        createdRows.push(...inserted)
      }
      await this.run(`RELEASE SAVEPOINT ${savepoint}`)
    } catch (err) {
      await this.run(`ROLLBACK TO SAVEPOINT ${savepoint}`)
      if (isUniqueViolation(err, 'expectations_reference_unique')) {
        const n = batch.length === 1 ? batch[0]! : undefined
        throw new ConstraintError(
          'expectation_reference_unique',
          n === undefined ? 'a reference in this batch already exists in this tenant' : `reference ${JSON.stringify(n.reference)} already exists in this tenant`,
        )
      }
      if (isUniqueViolation(err, 'expectation_muxed_id_unique')) {
        throw new ConstraintError('expectation_muxed_id_unique', 'a muxed id in this batch is already used on its account')
      }
      if (isUniqueViolation(err, 'expectations_fingerprint')) {
        throw new ConstraintError('expectation_fingerprint_unique', 'that amount suffix is already used on this account and asset')
      }
      throw err
    }

    const indexRows: { tenant_id: string; normalized: string; expectation_id: string }[] = []
    for (let i = 0; i < batch.length; i++) {
      const n = batch[i]!
      const id = createdRows[i]!.id
      for (const normalized of expectationReferenceKeys(n.reference, n.memo)) {
        indexRows.push({ tenant_id: n.tenantId, normalized, expectation_id: id })
      }
    }
    for (let i = 0; i < indexRows.length; i += 1_000) {
      const chunk = indexRows.slice(i, i + 1_000)
      await this.run(
        `INSERT INTO ${this.s}.expectation_reference_index (tenant_id, normalized, expectation_id)
         SELECT tenant_id, normalized, expectation_id
           FROM jsonb_to_recordset($1::jsonb) AS x(tenant_id text, normalized text, expectation_id text)
         ON CONFLICT DO NOTHING`,
        [JSON.stringify(chunk)],
      )
    }

    const created = createdRows.map(toExpectation)
    await this.emitAll(created.map(expectationCreated))
    // One mode lookup per tenant keeps the statement count flat for any batch size.
    const accrualTenants = new Map<string, boolean>()
    for (const exp of created) {
      if (!accrualTenants.has(exp.tenantId)) accrualTenants.set(exp.tenantId, await this.accrualGetMode(exp.tenantId))
      if (accrualTenants.get(exp.tenantId) === true) {
        await this.postAccrualExpectation(exp.id, exp.tenantId, exp.direction, exp.amount, exp.reference)
      }
    }
    return created
  }

  async insertExpectation(n: NewExpectation): Promise<Expectation> {
    const [created] = await this.insertExpectations([n])
    return created!
  }

  async cancelExpectation(tenantId: string, id: string, reason: string): Promise<Expectation> {
    const e = await this.lockExpectation(tenantId, id)
    checkCancel(e, reason)
    const [row] = await this.run<ExpectationRow>(
      `UPDATE ${this.s}.expectations SET status = 'cancelled', cancel_reason = $3, updated_at = $4
       WHERE tenant_id = $1 AND id = $2 RETURNING *`,
      [tenantId, id, reason, this.now()],
    )
    const next = toExpectation(row!)
    await this.emit(expectationChanged(next, null))
    await closeExpiry(this, e, next.status)
    if (await this.accrualGetMode(tenantId)) {
      await this.postAccrualExpectation(next.id, tenantId, next.direction, next.amount, next.reference)
    }
    return next
  }

  async amendExpectation(tenantId: string, id: string, changes: ExpectationChanges, reason: string): Promise<Expectation> {
    const e = await this.lockExpectation(tenantId, id)
    const allocations = await this.listAllocations({
      tenantId,
      expectationId: id,
    })
    let muxedIdTaken = false
    if (changes.muxedId !== undefined && changes.muxedId !== e.muxedId && changes.muxedId !== null) {
      await this.run('SELECT pg_advisory_xact_lock(hashtext($1))', [`nostro:muxed:${this.s}:${tenantId}:${e.account}`])
      const rows = await this.run<{ id: string }>(`SELECT id FROM ${this.s}.expectations WHERE tenant_id = $1 AND account = $2 AND muxed_id = $3 AND id <> $4`, [tenantId, e.account, changes.muxedId.toString(), id])
      muxedIdTaken = rows.length > 0
    }
    const next = amendExpectationRecord(e, allocations, changes, reason, this.now(), muxedIdTaken)
    const [memoType, memoValue, memoText] = memoColumns(next.memo)
    const [row] = await this.run<ExpectationRow>(
      `UPDATE ${this.s}.expectations
         SET amount = $3, decimals = $4, asset = $5, muxed_id = $6, memo_type = $7, memo_value = $8, memo_text = $9,
             payers = $10, due_at = $11, expires_at = $12, status = $13, metadata = $14, fingerprint_suffix = $15, updated_at = $16
       WHERE tenant_id = $1 AND id = $2 RETURNING *`,
      [
        tenantId,
        id,
        next.amount.raw.toString(),
        next.amount.decimals,
        next.amount.asset,
        next.muxedId == null ? null : next.muxedId.toString(),
        memoType,
        memoValue,
        memoText,
        [...next.payers],
        next.dueAt,
        next.expiresAt,
        next.status,
        JSON.stringify({ ...next.metadata }),
        next.fingerprintSuffix == null ? null : next.fingerprintSuffix.toString(),
        next.updatedAt,
      ],
    )
    const saved = toExpectation(row!)
    await this.run(`DELETE FROM ${this.s}.expectation_reference_index WHERE expectation_id = $1`, [e.id])
    for (const normalized of expectationReferenceKeys(saved.reference, saved.memo)) {
      await this.run(
        `INSERT INTO ${this.s}.expectation_reference_index (tenant_id, normalized, expectation_id)
         VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`,
        [saved.tenantId, normalized, saved.id],
      )
    }
    await this.emit(expectationAmended(saved, e, reason))
    await closeExpiry(this, e, saved.status, saved.expiresAt)
    if (await this.accrualGetMode(tenantId)) {
      await this.postAccrualExpectation(saved.id, tenantId, saved.direction, saved.amount, saved.reference)
    }
    return saved
  }

  async reverseAllocation(tenantId: string, id: string, reason: string): Promise<Allocation> {
    const { movement, allocation } = await reversalInputs(this, tenantId, id, reason)
    const e = await this.lockExpectation(tenantId, allocation.expectationId)
    const now = this.now()
    await this.run(`UPDATE ${this.s}.allocations SET reversed_at = $1, reversal_reason = $2 WHERE tenant_id = $3 AND id = $4 AND reversed_at IS NULL`, [now, reason, tenantId, id])
    const remaining = await this.listAllocations({ tenantId, expectationId: e.id })
    const status = remaining.length ? 'partially_paid' : 'open'
    await this.run(`UPDATE ${this.s}.expectations SET status = $1, updated_at = $2 WHERE tenant_id = $3 AND id = $4`, [status, now, tenantId, e.id])
    const reversed = { ...allocation, reversedAt: now, reversalReason: reason }
    await this.emit(allocationReversed(reversed, { ...e, status, updatedAt: now }, movement))
    return reversed
  }

  async allocate(n: NewAllocation): Promise<Allocation> {
    assertValidNewAllocation(n)
    // Lock order is always movement, then expectation.
    const m = await this.lockMovement(n.tenantId, n.movementId)
    const e = await this.lockExpectation(n.tenantId, n.expectationId)
    const status = checkAllocation(
      n,
      m,
      e,
      await this.listAllocations({ tenantId: n.tenantId, movementId: m.id }),
      await this.listAllocations({ tenantId: n.tenantId, expectationId: e.id }),
      refundCoverage(
        m,
        await this.listRefundLinks({
          tenantId: n.tenantId,
          movementIds: [m.id],
        }),
      ),
    )
    const now = this.now()
    const [row] = await this.run<AllocationRow>(
       `INSERT INTO ${this.s}.allocations (
          id, tenant_id, movement_id, expectation_id, asset, decimals, amount, strategy, score, decision, created_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10::json, $11) RETURNING *`,
      [
        this.ids(),
        n.tenantId,
        m.id,
        e.id,
        n.amount.asset,
        n.amount.decimals,
        n.amount.raw.toString(),
        n.strategy,
        n.score ?? null,
        n.decision == null ? null : JSON.stringify(n.decision),
        now,
      ],
    )

    const [updated] = await this.run<ExpectationRow>(
      `UPDATE ${this.s}.expectations SET status = $2, updated_at = $3 WHERE id = $1 RETURNING *`,
      [e.id, status, now],
    )
    const allocation = toAllocation(row!)
    if (status !== e.status) await this.emit(expectationChanged(toExpectation(updated!), allocation))
    await closeExpiry(this, e, status)
    return allocation
  }

  async recordDecision(n: NewDecisionSnapshot): Promise<DecisionRecord> {
    const [row] = await this.run<DecisionRow>(
      `INSERT INTO ${this.s}.decisions (tenant_id, movement_id, decided_at, snapshot)
       VALUES ($1, $2, $3, $4::json)
       ON CONFLICT ON CONSTRAINT decisions_unique
       DO UPDATE SET decided_at = excluded.decided_at, snapshot = excluded.snapshot
       RETURNING *`,
      [n.tenantId, n.movementId, n.decidedAt, JSON.stringify(n.snapshot)],
    )
    return toDecisionRecord(row!)
  }

  private async dimensionsFor(tenantId: string, line: NewJournalLine): Promise<Record<string, string> | null> {
    if (line.dimensions != null) return { ...line.dimensions }
    if (line.expectationId == null) return null
    const expectation = await this.getExpectation(tenantId, line.expectationId)
    return expectation === null ? null : { ...expectation.metadata }
  }

  async postJournalEntry(n: NewJournalEntry): Promise<JournalEntry> {
    assertValidNewJournalEntry(n)
    const period = await this.lockJournalPeriod(n.tenantId)
    // Locking the movement serialises posters, so the posting-number check
    // below sees every entry committed before it.
    const movement = n.movementId == null ? null : await this.lockMovement(n.tenantId, n.movementId)
    if (n.reversesEntryId != null) {
      const [target] = await this.listJournalEntries({
        tenantId: n.tenantId,
        entryId: n.reversesEntryId,
      })
      if (target === undefined) throw new NotFoundError('journal_entry', n.reversesEntryId)
      if (target.kind !== 'manual' || target.reversesEntryId !== null)
        throw new ValidationError('reversesEntryId', 'only unreversed manual entries can be reversed')
      if (
        (
          await this.listJournalEntries({
            tenantId: n.tenantId,
            reversesEntryId: n.reversesEntryId,
          })
        ).length > 0
      )
        throw new ConstraintError('journal_already_reversed', `journal entry ${target.id} has already been reversed`)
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
    const expectationIds = [
      ...new Set([
        ...(n.expectationId == null ? [] : [n.expectationId]),
        ...n.lines.flatMap((line) => (line.expectationId == null ? [] : [line.expectationId])),
      ]),
    ]
    if (expectationIds.length > 0) {
      const rows = await this.run<{ id: string }>(
        `SELECT id FROM ${this.s}.expectations WHERE tenant_id = $1 AND id = ANY($2::text[])`,
        [n.tenantId, expectationIds],
      )
      const found = new Set(rows.map((row) => row.id))
      const missing = expectationIds.find((id) => !found.has(id))
      if (missing !== undefined) throw new NotFoundError('expectation', missing)
    }
    const exceptionIds = [...new Set(n.lines.flatMap((line) => line.exceptionId == null ? [] : [line.exceptionId]))]
    if (exceptionIds.length > 0) {
      const rows = await this.run<{ id: string }>(
        `SELECT id FROM ${this.s}.exceptions WHERE tenant_id = $1 AND id = ANY($2::text[])`,
        [n.tenantId, exceptionIds],
      )
      const found = new Set(rows.map((row) => row.id))
      const missing = exceptionIds.find((id) => !found.has(id))
      if (missing !== undefined) throw new NotFoundError('exception', missing)
    }
    const [entry] = await this.run<JournalEntryRow>(
      `INSERT INTO ${this.s}.journal_entries (
         id, tenant_id, movement_id, expectation_id, posting_no, kind, effective_at, posted_at, description, reverses_entry_id
       ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) RETURNING *`,
      [
        this.ids(),
        n.tenantId,
        movement?.id ?? null,
        n.expectationId ?? null,
        n.postingNo ?? null,
        n.kind,
        entryToPost.effectiveAt,
        now,
        n.description,
        n.reversesEntryId ?? null,
      ],
    )
    const lineRows = await Promise.all(
      n.lines.map(async (line, index) => ({
        line_no: index + 1,
        account: line.account,
        entity_id: line.entityId ?? movement?.entityId ?? null,
        role: line.role,
        side: line.side,
        asset: line.amount.asset,
        decimals: line.amount.decimals,
        amount: line.amount.raw.toString(),
        expectation_id: line.expectationId ?? null,
        exception_id: line.exceptionId ?? null,
        dimensions: await this.dimensionsFor(n.tenantId, line),
      })),
    )
    const lines = await this.run<JournalLineRow>(
      `INSERT INTO ${this.s}.journal_lines (
         entry_id, line_no, tenant_id, account, entity_id, role, side, asset, decimals, amount, expectation_id, exception_id, dimensions
       )
       SELECT $1, x.line_no, $2, x.account, x.entity_id, x.role, x.side, x.asset, x.decimals,
              x.amount, x.expectation_id, x.exception_id, x.dimensions
         FROM jsonb_to_recordset($3::jsonb) AS x(
           line_no integer, account text, entity_id text, role text, side text, asset text, decimals integer,
           amount numeric, expectation_id text, exception_id text, dimensions jsonb
         )
        ORDER BY x.line_no
       RETURNING *`,
      [entry!.id, n.tenantId, JSON.stringify(lineRows)],
    )
    lines.sort((a, b) => a.line_no - b.line_no)
    const created = toJournalEntry(entry!, lines)
    await this.emit(journalPosted(created))
    return created
  }

  async openException(n: NewException): Promise<ExceptionRecord> {
    assertValidNewException(n)
    if (n.movementId != null && (await this.getMovement(n.tenantId, n.movementId)) === null) {
      throw new NotFoundError('movement', n.movementId)
    }
    if (n.expectationId != null && (await this.getExpectation(n.tenantId, n.expectationId)) === null) {
      throw new NotFoundError('expectation', n.expectationId)
    }
    const [row] = await this.run<ExceptionRow>(
      `INSERT INTO ${this.s}.exceptions (
         id, tenant_id, code, status, movement_id, expectation_id, account, asset, decimals, amount,
         detail, evidence, opened_at
       ) VALUES ($1, $2, $3, 'open', $4, $5, $6, $7, $8, $9, $10, $11, $12) RETURNING *`,
      [
        this.ids(),
        n.tenantId,
        n.code,
        n.movementId ?? null,
        n.expectationId ?? null,
        n.account ?? null,
        n.amount?.asset ?? null,
        n.amount?.decimals ?? null,
        n.amount == null ? null : n.amount.raw.toString(),
        n.detail,
        JSON.stringify(n.evidence ?? null),
        this.now(),
      ],
    )
    const record = toException(row!)
    await this.emit(exceptionChanged(record))
    return record
  }

  async resolveException(tenantId: string, id: string, resolution: Resolution): Promise<ExceptionRecord> {
    const [current] = await this.run<ExceptionRow>(
      `SELECT * FROM ${this.s}.exceptions WHERE tenant_id = $1 AND id = $2 FOR UPDATE`,
      [tenantId, id],
    )
    if (current === undefined) throw new NotFoundError('exception', id)
    checkResolution(toException(current), resolution)
    const [row] = await this.run<ExceptionRow>(
      `UPDATE ${this.s}.exceptions SET status = $3, resolved_at = $4, resolution_note = $5
       WHERE tenant_id = $1 AND id = $2 RETURNING *`,
      [tenantId, id, resolution.status, this.now(), resolution.note],
    )
    const next = toException(row!)
    await this.emit(exceptionChanged(next))
    return next
  }

  async postAccrualExpectation(expectationId: string, tenantId: string, direction: Direction, amount: Money, reference: string): Promise<void> {
    await postAccrual(this, expectationId, tenantId, direction, amount, reference)
  }

  async linkRefund(tenantId: string, creditMovementId: string, refundMovementId: string): Promise<RefundLink> {
    await this.getMovement(tenantId, creditMovementId)
    const [existing] = await this.listRefundLinks({
      tenantId,
      refundMovementId,
    })
    if (existing) {
      if (existing.creditMovementId !== creditMovementId) throw new ConstraintError('refund_invalid','refund already linked to another credit')
      return existing
    }
    const parts=await refundParts(this,tenantId,creditMovementId,refundMovementId)
    const [row]=await this.run(`INSERT INTO ${this.s}.refund_links(id,tenant_id,credit_movement_id,refund_movement_id,asset,decimals,amount,residual_amount,created_at)
      VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) RETURNING *`,[this.ids(),tenantId,creditMovementId,refundMovementId,parts.amount.asset,parts.amount.decimals,parts.amount.raw.toString(),parts.residualAmount.raw.toString(),this.now()])
    return refundLinkFromRow(row!)
  }

  async insertValuations(batch: readonly NewMovementValuation[]): Promise<void> {
    const now = this.now()
    for (const n of batch) {
      const m = await this.getMovement(n.tenantId, n.movementId)
      if (m === null) throw new NotFoundError('movement', n.movementId)
      await this.run(
        `INSERT INTO ${this.s}.movement_valuations (
           tenant_id, movement_id, reporting_asset, price_n, price_d, price_source, price_timestamp, decimals, value, valued_at
         ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
         ON CONFLICT (tenant_id, movement_id) DO NOTHING`,
        [
          n.tenantId,
          n.movementId,
          n.reportingAsset,
          n.priceNumerator.toString(),
          n.priceDenominator.toString(),
          n.priceSource,
          n.priceTimestamp,
          n.value.decimals,
          n.value.raw.toString(),
          n.valuedAt ?? now,
        ],
      )
    }
  }
}

export class PostgresStore extends PgReader implements MigratableStore, LoadableStore, TenantAdminStore {



  async exportGetMark(tenantId: string, destination: string): Promise<string | null> {
    const [row] = await this.run<{ last_seq: string | null }>(
      `SELECT last_seq FROM ${this.s}.export_batches WHERE tenant_id = $1 AND destination = $2 ORDER BY number DESC LIMIT 1`,
      [tenantId, destination],
    )
    return row?.last_seq == null ? null : String(row.last_seq)
  }

  async exportSetMark(tenantId: string, destination: string, lastSeq: number): Promise<void> {
    const last = (await this.exportListBatches(tenantId, destination)).at(-1)
    await this.exportClaimBatch({
      tenantId, destination, number: last === undefined ? 1 : last.number + 1, format: '',
      firstSeq: (last?.lastSeq ?? 0) + 1, lastSeq, entityId: null, lineCount: 0, totals: {}, checksum: '',
    })
  }

  async exportClaimBatch(batch: NewExportBatch): Promise<ExportBatch | null> {
    // A read outside a transaction runs read-only under row-level security, so this needs one.
    const rows = await this.transaction(batch.tenantId, async (tx) =>
      (tx as unknown as { readonly run: Run }).run<{ created_at: Date }>(
        `INSERT INTO ${this.s}.export_batches
           (tenant_id, destination, number, format, first_seq, last_seq, entity_id, line_count, totals, checksum, created_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
         ON CONFLICT (tenant_id, destination, number) DO NOTHING RETURNING created_at`,
        [batch.tenantId, batch.destination, batch.number, batch.format, batch.firstSeq, batch.lastSeq,
          batch.entityId, batch.lineCount, JSON.stringify(batch.totals), batch.checksum, this.now()],
      ),
    )
    if (rows.length === 0) return null
    const { tenantId: _tenant, ...rest } = batch
    return {
      ...rest,
      totals: { ...batch.totals },
      createdAt: new Date(rows[0]!.created_at),
    }
  }

  async exportListBatches(tenantId: string, destination?: string): Promise<readonly ExportBatch[]> {
    const rows = await this.run<{ destination: string; number: string; format: string; first_seq: string; last_seq: string; entity_id: string | null; line_count: string; totals: string | Record<string, string>; checksum: string; created_at: Date }>(
      `SELECT * FROM ${this.s}.export_batches WHERE tenant_id = $1${destination === undefined ? '' : ' AND destination = $2'} ORDER BY destination, number`,
      destination === undefined ? [tenantId] : [tenantId, destination],
    )
    return rows.map((r) => ({
      destination: r.destination, number: Number(r.number), format: r.format, firstSeq: Number(r.first_seq),
      lastSeq: Number(r.last_seq), entityId: r.entity_id, lineCount: Number(r.line_count),
      totals: typeof r.totals === 'string' ? JSON.parse(r.totals) as Record<string, string> : r.totals,
      checksum: r.checksum, createdAt: new Date(r.created_at),
    }))
  }

  async postAccrualExpectation(expectationId: string, tenantId: string, direction: Direction, amount: Money, reference: string): Promise<void> {
    await this.transaction(tx => tx.postAccrualExpectation(expectationId, tenantId, direction, amount, reference))
  }

  private readonly pool: Pool
  private readonly ownsPool: boolean
  private readonly schema: string
  private readonly ids: () => string
  private readonly now: () => Date
  private readonly rls: PostgresRlsOptions | undefined
  private readonly rlsContext: AsyncLocalStorage<string> | undefined
  private readonly rlsSetting: string
  private versionChecked = false
  /**
   * Set while looking up API keys before any tenant is known: the digest is
   * what decides the tenant, so row-level security cannot scope that read.
   * It runs as the login role, and only when no tenant is in scope.
   */
  private readonly keyLookup: AsyncLocalStorage<true>

  constructor(options: PostgresStoreOptions) {
    if (options.pool === undefined && options.connectionString === undefined) {
      throw new Error('PostgresStore needs a pool or a connectionString.')
    }
    const pool = options.pool ?? new pg.Pool({ connectionString: options.connectionString })
    const schema = options.schema ?? 'nostro'
    const rls = options.rls?.enabled === true ? options.rls : undefined
    const rlsSetting = rls?.tenantSetting ?? RLS_TENANT_SETTING
    if (!/^[a-z_][a-z0-9_.]*$/.test(rlsSetting)) {
      throw new Error(`Invalid tenant setting ${JSON.stringify(rlsSetting)}: use lowercase letters, digits, _ and .`)
    }
    if (rls?.appRole !== undefined) quoteRole(rls.appRole)
    const context = rls === undefined ? undefined : new AsyncLocalStorage<string>()
    const keyLookup = new AsyncLocalStorage<true>()
    super(quoteSchema(schema), async (sql, params) => {
      const args = params === undefined ? undefined : [...params]
      if (rls === undefined) return (await pool.query(sql, args)).rows
      const client = await pool.connect()
      let broken: Error | undefined
      try {
        await client.query('BEGIN READ ONLY')
        const tenant = context!.getStore() ?? ''
        const asLogin = tenant === '' && keyLookup.getStore() === true
        if (rls.appRole !== undefined && !asLogin) await client.query(`SET LOCAL ROLE ${quoteRole(rls.appRole)}`)
        await client.query('SELECT set_config($1, $2, true)', [rlsSetting, tenant])
        const result = await client.query(sql, args)
        await client.query('COMMIT')
        return result.rows
      } catch (err) {
        await client.query('ROLLBACK').catch((rollbackError: unknown) => {
          broken = rollbackError instanceof Error ? rollbackError : new Error(String(rollbackError))
        })
        throw err
      } finally {
        client.release(broken)
      }
    })
    this.pool = pool
    this.ownsPool = options.pool === undefined
    this.schema = schema
    this.ids = options.ids ?? randomUUID
    this.now = options.now ?? (() => new Date())
    this.rls = rls
    this.rlsContext = context
    this.rlsSetting = rlsSetting
    this.keyLookup = keyLookup
    if (rls !== undefined) return tenantReadProxy(this, context!) as PostgresStore
  }

  /**
   * Fill the text-memo index for expectations written before migration 5.
   * Idempotent, so a database rolled back and re-migrated does not double up.
   */
  private async backfillReferenceIndex(client: PoolClient): Promise<void> {
    const { rows } = await client.query<{
      id: string
      tenant_id: string
      reference: string
      memo_type: Memo['type'] | null
      memo_text: Buffer | null
    }>(`SELECT id, tenant_id, reference, memo_type, memo_text FROM ${this.s}.expectations`)
    const insert = `INSERT INTO ${this.s}.expectation_reference_index (tenant_id, normalized, expectation_id)
                    VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`
    for (const row of rows) {
      const memo: Memo | null =
        row.memo_type === 'text'
          ? {
              type: 'text',
              value: (row.memo_text ?? Buffer.alloc(0)).toString('utf8'),
            }
          : null
      for (const normalized of expectationReferenceKeys(row.reference, memo)) {
        await client.query(insert, [row.tenant_id, normalized, row.id])
      }
    }
  }

  /**
   * Create the schema and apply any pending migrations. Safe to call from
   * several processes at once: they serialise on an advisory lock.
   */
  async migrate(): Promise<void> {
    const client = await this.pool.connect()
    try {
      await client.query('BEGIN')
      await client.query('SELECT set_config($1, $2, true)', [RLS_BYPASS_SETTING, 'on'])
      await client.query('SELECT pg_advisory_xact_lock(hashtext($1))', [`nostro:migrate:${this.schema}`])
      await client.query(`CREATE SCHEMA IF NOT EXISTS ${this.s}`)
      await client.query(
        `CREATE TABLE IF NOT EXISTS ${this.s}.migrations (
           version    integer PRIMARY KEY,
           checksum   text,
           applied_at timestamptz NOT NULL DEFAULT now()
         )`,
      )
      await client.query(`ALTER TABLE ${this.s}.migrations ADD COLUMN IF NOT EXISTS checksum text`)
      const { rows: applied } = await client.query<{ version: number; checksum: string | null }>(
        `SELECT version, checksum FROM ${this.s}.migrations ORDER BY version`,
      )
      for (const row of applied) {
        if (row.version > MIGRATIONS.length) {
          throw new SchemaVersionError(row.version, MIGRATIONS.length)
        }
        if (row.checksum === null) {
          await client.query(`UPDATE ${this.s}.migrations SET checksum = $1 WHERE version = $2`, [
            MIGRATION_CHECKSUMS[row.version - 1]!,
            row.version,
          ])
        } else if (!isAcceptedMigrationChecksum(row.version, row.checksum)) {
          throw new SchemaChecksumError(
            row.version,
            MIGRATION_CHECKSUMS[row.version - 1] ?? 'unknown',
            row.checksum,
          )
        }
      }
      const version = applied.length === 0 ? 0 : applied[applied.length - 1]!.version
      for (let v = version + 1; v <= MIGRATIONS.length; v++) {
        await client.query(MIGRATIONS[v - 1]!(this.s))
        await client.query(`INSERT INTO ${this.s}.migrations (version, checksum) VALUES ($1, $2)`, [
          v,
          MIGRATION_CHECKSUMS[v - 1]!,
        ])
      }
      if (version < 5) await this.backfillReferenceIndex(client)
      if (this.rls !== undefined && this.rlsSetting !== RLS_TENANT_SETTING) {
        await client.query(rlsPolicySql(this.s, this.rlsSetting))
      }
      await client.query('COMMIT')
      this.versionChecked = true
    } catch (err) {
      await client.query('ROLLBACK').catch(() => undefined)
      throw err
    } finally {
      client.release()
    }
  }

  /** The highest migration applied to this schema, and the version `migrate()` brings it to. */
  async schemaVersion(): Promise<SchemaVersion> {
    const latest = MIGRATIONS.length
    const [table] = await this.run<{ name: string | null }>('SELECT to_regclass($1)::text AS name', [`${this.s}.migrations`])
    if (table?.name == null) return { current: 0, latest }
    const [row] = await this.run<{ version: number }>(
      `SELECT coalesce(max(version), 0) AS version FROM ${this.s}.migrations`,
    )
    return { current: row!.version, latest }
  }

  /** Compare the live PostgreSQL schema against a fresh migration in a rolled-back transaction. */
  async checkSchema(): Promise<SchemaCheckResult> {
    const client = await this.pool.connect()
    try {
      const actual = await introspectPostgresSchema(client, this.schema, MIGRATIONS.length)
      const tempSchema = `__nostro_check_${randomUUID().replaceAll('-', '').slice(0, 12)}`
      const tempQuoted = quoteSchema(tempSchema)
      await client.query('BEGIN')
      try {
        await client.query('SELECT set_config($1, $2, true)', [RLS_BYPASS_SETTING, 'on'])
        await client.query(`CREATE SCHEMA ${tempQuoted}`)
        await client.query(
          `CREATE TABLE ${tempQuoted}.migrations (
             version    integer PRIMARY KEY,
             checksum   text,
             applied_at timestamptz NOT NULL DEFAULT now()
           )`,
        )
        for (let v = 1; v <= MIGRATIONS.length; v++) {
          await client.query(MIGRATIONS[v - 1]!(tempQuoted))
          await client.query(`INSERT INTO ${tempQuoted}.migrations (version, checksum) VALUES ($1, $2)`, [
            v,
            MIGRATION_CHECKSUMS[v - 1]!,
          ])
        }
        const expected = await introspectPostgresSchema(client, tempSchema, MIGRATIONS.length)
        return compareSchemaManifest(expected, actual)
      } finally {
        await client.query('ROLLBACK').catch(() => undefined)
      }
    } finally {
      client.release()
    }
  }

  async transaction<T>(fn: (tx: StoreTx) => Promise<T>): Promise<T>
  async transaction<T>(tenantId: string, fn: (tx: StoreTx) => Promise<T>): Promise<T>
  async transaction<T>(
    tenantIdOrFn: string | ((tx: StoreTx) => Promise<T>),
    maybeFn?: (tx: StoreTx) => Promise<T>,
  ): Promise<T> {
    const tenantId = typeof tenantIdOrFn === 'string' ? tenantIdOrFn : undefined
    const fn = (typeof tenantIdOrFn === 'string' ? maybeFn : tenantIdOrFn)!
    for (let attempt = 0; ; attempt++) {
      try {
        return await this.transactionOnce(fn, tenantId)
      } catch (error) {
        if ((error as { code?: unknown })?.code !== '40P01' || attempt >= 3) throw error
        // The complete transaction is replayed on a fresh connection. A short
        // stagger prevents two writers from repeatedly colliding in lockstep.
        await new Promise<void>((resolve) => setTimeout(resolve, 10 * (2 ** attempt) + Math.floor(Math.random() * 10)))
      }
    }
  }

  private async transactionOnce<T>(fn: (tx: StoreTx) => Promise<T>, tenantId?: string): Promise<T> {
    if (!this.versionChecked) {
      const { current, latest } = await this.schemaVersion()
      if (current > latest) {
        throw new SchemaVersionError(current, latest)
      }
      if (current === latest) {
        this.versionChecked = true
      }
    }
    const client = await this.pool.connect()
    const pin = this.rls === undefined
      ? undefined
      : new TenantPin(async (id) => {
          await client.query('SELECT set_config($1, $2, true)', [this.rlsSetting, id])
        })
    const raw = new PgTx(this.s, client, this.ids, this.now, pin, this.rls?.appRole)
    const tx = pin === undefined ? raw : tenantTxProxy(raw, pin)
    let broken: Error | undefined
    try {
      await client.query('BEGIN')
      if (this.rls?.appRole !== undefined) await client.query(`SET LOCAL ROLE ${quoteRole(this.rls.appRole)}`)
      await pin?.apply(tenantId)
      const result = await fn(tx)
      raw.close()
      await client.query('COMMIT')
      return result
    } catch (err) {
      raw.close()
      await client.query('ROLLBACK').catch((rollbackError: unknown) => {
        // The connection is unusable; make the pool discard it.
        broken = rollbackError instanceof Error ? rollbackError : new Error(String(rollbackError))
      })
      throw err
    } finally {
      raw.close()
      client.release(broken)
    }
  }

  override async findApiKeyByDigest(digest: string): Promise<ApiKeyRow | null> {
    return this.keyLookup.run(true, () => super.findApiKeyByDigest(digest))
  }

  override async listApiKeys(tenantId?: string): Promise<ApiKeyRow[]> {
    return this.keyLookup.run(true, () => super.listApiKeys(tenantId))
  }

  /** A convenience handle for one tenant: writes pin the tenant, reads need no tenant argument. */
  forTenant(tenantId: string): TenantScopedStore {
    const store: PostgresStore = this
    const read = <T,>(fn: () => Promise<T>): Promise<T> =>
      this.rlsContext === undefined ? fn() : this.rlsContext.run(tenantId, fn)
    return Object.freeze({
      tenantId,
      transaction: <T,>(fn: (tx: StoreTx) => Promise<T>) => store.transaction(tenantId, fn),
      getMovement: (id: string) => store.getMovement(tenantId, id),
      listMovements: (query: Omit<MovementQuery, 'tenantId'>) => store.listMovements({ ...query, tenantId }),
      listEvents: (query: Omit<EventQuery, 'tenantId'>) => store.listEvents({ ...query, tenantId }),
      getCursor: (key: Omit<CursorKey, 'tenantId'>) => store.getCursor({ ...key, tenantId }),
      findApiKeyByDigest: (digest: string) => read(() => store.findApiKeyByDigest(digest)),
      listApiKeys: () => read(() => store.listApiKeys(tenantId)),
    })
  }

  async loadRecords(
    tenantId: string,
    records: AsyncIterable<DumpRecord> | Iterable<DumpRecord>,
  ): Promise<Record<string, number>> {
    return this.transaction(tenantId, async (tx) => {
      const raw = (this.rls === undefined ? tx : undefined) as PgTx | undefined
      const exec = async <R extends QueryResultRow = QueryResultRow>(sql: string, params?: readonly unknown[]): Promise<R[]> => {
        if (raw !== undefined) return (raw as unknown as { run: <T extends QueryResultRow>(s: string, p?: readonly unknown[]) => Promise<T[]> }).run<R>(sql, params)
        // Under RLS proxy, invoke via the underlying tx.run
        return (tx as unknown as { run: <T extends QueryResultRow>(s: string, p?: readonly unknown[]) => Promise<T[]> }).run<R>(sql, params)
      }

      for (const tbl of ['movements', 'expectations', 'exceptions', 'events', 'journal_entries', 'entities', 'watched_accounts', 'cursors']) {
        const hit = await exec(`SELECT 1 FROM ${this.s}.${tbl} WHERE tenant_id = $1 LIMIT 1`, [tenantId])
        if (hit.length > 0) {
          throw new Error(`Tenant ${tenantId} already exists and has records; load refuses non-empty tenants.`)
        }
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
            await exec(`INSERT INTO ${this.s}.entities (id, tenant_id, name, created_at) VALUES ($1, $2, $3, $4)`, [
              rec.data.id, tenantId, rec.data.name, rec.data.createdAt,
            ])
            break
          case 'account_entity':
            await exec(`INSERT INTO ${this.s}.account_entities (tenant_id, network, account, entity_id, created_at) VALUES ($1, $2, $3, $4, $5)`, [
              tenantId, rec.data.network, rec.data.account, rec.data.entityId, rec.data.createdAt,
            ])
            break
          case 'account_opening':
            await exec(`INSERT INTO ${this.s}.account_openings (id, tenant_id, network, account, ledger, occurred_at, balances_json, note, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`, [
              rec.data.id, tenantId, rec.data.network, rec.data.account, rec.data.ledger, rec.data.occurredAt, JSON.stringify(rec.data.balances.map(storedOpeningBalance)), rec.data.note, rec.data.createdAt,
            ])
            break
          case 'watched_account':
            await exec(`INSERT INTO ${this.s}.watched_accounts (tenant_id, account, source, added_at) VALUES ($1, $2, $3, $4)`, [
              tenantId, rec.data.account, rec.data.source, rec.data.addedAt,
            ])
            break
          case 'sync_state':
            await exec(`INSERT INTO ${this.s}.sync_state (tenant_id, network, source, account, cursor, last_attempt_at, last_success_at, caught_up, last_error, last_error_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`, [
              tenantId, rec.data.network, rec.data.source, rec.data.account, rec.data.cursor, rec.data.lastAttemptAt, rec.data.lastSuccessAt, rec.data.caughtUp, rec.data.lastError, rec.data.lastErrorAt,
            ])
            break
          case 'schedule': {
            const [mt, mv, mb] = memoColumns(rec.data.memo)
            await exec(`INSERT INTO ${this.s}.schedules (id, tenant_id, reference_pattern, account, direction, asset, decimals, amount, memo_type, memo_value, memo_text, payers, cadence, start_at, end_at, ended_at, created_at, updated_at, due_after_days, expires_after_days, generated_through) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21)`, [
              rec.data.id, tenantId, rec.data.referencePattern, rec.data.account, rec.data.direction, rec.data.amount.asset, rec.data.amount.decimals, rec.data.amount.raw.toString(), mt, mv, mb, JSON.stringify(rec.data.payers), JSON.stringify(rec.data.cadence), rec.data.startAt, rec.data.endAt, rec.data.endedAt, rec.data.createdAt, rec.data.updatedAt, rec.data.dueAfterDays, rec.data.expiresAfterDays, rec.data.generatedThrough,
            ])
            break
          }
          case 'expectation': {
            const [mt, mv, mb] = memoColumns(rec.data.memo)
            await exec(`INSERT INTO ${this.s}.expectations (id, tenant_id, reference, account, direction, asset, decimals, amount, muxed_id, memo_type, memo_value, memo_text, payers, due_at, expires_at, status, cancel_reason, metadata, fingerprint_suffix, created_at, updated_at, schedule_id, schedule_period) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23)`, [
              rec.data.id, tenantId, rec.data.reference, rec.data.account, rec.data.direction, rec.data.amount.asset, rec.data.amount.decimals, rec.data.amount.raw.toString(), rec.data.muxedId == null ? null : rec.data.muxedId.toString(), mt, mv, mb, [...rec.data.payers], rec.data.dueAt, rec.data.expiresAt, rec.data.status, rec.data.cancelReason, JSON.stringify(rec.data.metadata), rec.data.fingerprintSuffix == null ? null : rec.data.fingerprintSuffix.toString(), rec.data.createdAt, rec.data.updatedAt, rec.data.scheduleId ?? null, rec.data.schedulePeriod ?? null,
            ])
            for (const normalized of expectationReferenceKeys(rec.data.reference, rec.data.memo)) {
              await exec(`INSERT INTO ${this.s}.expectation_reference_index (tenant_id, normalized, expectation_id) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`, [
                tenantId, normalized, rec.data.id,
              ])
            }
            break
          }
          case 'movement': {
            const [mt, mv, mb] = memoColumns(rec.data.memo)
            await exec(`INSERT INTO ${this.s}.movements (id, tenant_id, network, source, external_id, revision, account, entity_id, direction, kind, asset, decimals, amount, counter_asset, counter_decimals, counter_amount, counterparty, muxed_id, memo_type, memo_value, memo_text, ledger, tx_hash, operation_id, occurred_at, enrichment, disposition, ignored_reason, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29)`, [
              rec.data.id, tenantId, rec.data.network, rec.data.source, rec.data.externalId, rec.data.revision, rec.data.account, rec.data.entityId, rec.data.direction, rec.data.kind, rec.data.amount.asset, rec.data.amount.decimals, rec.data.amount.raw.toString(), rec.data.counterAmount?.asset ?? null, rec.data.counterAmount?.decimals ?? null, rec.data.counterAmount?.raw.toString() ?? null, rec.data.counterparty, rec.data.muxedId == null ? null : rec.data.muxedId.toString(), mt, mv, mb, rec.data.ledger, rec.data.txHash, rec.data.operationId, rec.data.occurredAt, rec.data.enrichment, rec.data.disposition, rec.data.ignoredReason, rec.data.createdAt,
            ])
            break
          }
          case 'allocation':
            await exec(`INSERT INTO ${this.s}.allocations (id, tenant_id, movement_id, expectation_id, asset, decimals, amount, strategy, score, decision, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`, [
              rec.data.id, tenantId, rec.data.movementId, rec.data.expectationId, rec.data.amount.asset, rec.data.amount.decimals, rec.data.amount.raw.toString(), rec.data.strategy, rec.data.score, rec.data.decision == null ? null : JSON.stringify(rec.data.decision), rec.data.createdAt,
            ])
            break
          case 'exception':
            await exec(`INSERT INTO ${this.s}.exceptions (id, tenant_id, code, status, movement_id, expectation_id, account, asset, decimals, amount, detail, evidence, opened_at, resolved_at, resolution_note) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)`, [
              rec.data.id, tenantId, rec.data.code, rec.data.status, rec.data.movementId, rec.data.expectationId, rec.data.account, rec.data.amount?.asset ?? null, rec.data.amount?.decimals ?? null, rec.data.amount?.raw.toString() ?? null, rec.data.detail, JSON.stringify(rec.data.evidence), rec.data.openedAt, rec.data.resolvedAt, rec.data.resolutionNote,
            ])
            break
          case 'decision':
            await exec(`INSERT INTO ${this.s}.decisions (tenant_id, movement_id, decided_at, snapshot) VALUES ($1, $2, $3, $4)`, [
              tenantId, rec.data.movementId, rec.data.decidedAt, JSON.stringify(rec.data.snapshot),
            ])
            break
          case 'internal_transfer_link':
            await exec(`INSERT INTO ${this.s}.internal_transfer_links (id, tenant_id, network, tx_hash, movement_a, movement_b, same_entity, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`, [
              rec.data.id, tenantId, rec.data.network, rec.data.txHash, rec.data.movementIds[0], rec.data.movementIds[1], rec.data.sameEntity, rec.data.createdAt,
            ])
            break
          case 'movement_source_record':
            await tx.insertMovementSourceRecords([{ ...rec.data, tenantId }])
            break
          case 'refund_link':
            await exec(`INSERT INTO ${this.s}.refund_links (id, tenant_id, credit_movement_id, refund_movement_id, asset, decimals, amount, residual_amount, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`, [
              rec.data.id, tenantId, rec.data.creditMovementId, rec.data.refundMovementId, rec.data.amount.asset, rec.data.amount.decimals, rec.data.amount.raw.toString(), rec.data.residualAmount.raw.toString(), rec.data.createdAt,
            ])
            break
          case 'movement_valuation':
            await exec(`INSERT INTO ${this.s}.movement_valuations (tenant_id, movement_id, reporting_asset, price_n, price_d, price_source, price_timestamp, decimals, value, valued_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`, [
              tenantId, rec.data.movementId, rec.data.reportingAsset, rec.data.priceNumerator.toString(), rec.data.priceDenominator.toString(), rec.data.priceSource, rec.data.priceTimestamp, rec.data.value.decimals, rec.data.value.raw.toString(), rec.data.valuedAt,
            ])
            break
          case 'journal_period':
            await exec(`INSERT INTO ${this.s}.journal_period_actions (tenant_id, action, closed_through, note, reason, created_at) VALUES ($1, 'close', $2, $3, NULL, $4)`, [
              tenantId, rec.data.through, rec.data.note, rec.data.closedAt,
            ])
            break
          case 'journal_entry': {
            const [row] = await exec<{ seq: number }>(
              `INSERT INTO ${this.s}.journal_entries (id, tenant_id, movement_id, expectation_id, reverses_entry_id, posting_no, kind, effective_at, posted_at, description) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) RETURNING seq::int AS seq`,
              [rec.data.id, tenantId, rec.data.movementId, rec.data.expectationId ?? null, rec.data.reversesEntryId ?? null, rec.data.postingNo, rec.data.kind, rec.data.effectiveAt, rec.data.postedAt, rec.data.description],
            )
            journalSeqMap.set(rec.data.seq, row!.seq)
            for (let idx = 0; idx < rec.data.lines.length; idx++) {
              const line = rec.data.lines[idx]!
              await exec(`INSERT INTO ${this.s}.journal_lines (entry_id, line_no, tenant_id, account, entity_id, role, side, asset, decimals, amount, expectation_id, exception_id, dimensions) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13::jsonb)`, [
                rec.data.id, idx + 1, tenantId, line.account, line.entityId ?? null, line.role, line.side, line.amount.asset, line.amount.decimals, line.amount.raw.toString(), line.expectationId, line.exceptionId,
                line.dimensions == null ? null : JSON.stringify(line.dimensions),
              ])
            }
            break
          }
          case 'export_batch':
            deferredBatches.push(rec.data)
            break
          case 'accrual_mode':
            await exec(`INSERT INTO ${this.s}.accrual_modes (tenant_id, active) VALUES ($1, $2) ON CONFLICT (tenant_id) DO UPDATE SET active = EXCLUDED.active`, [
              tenantId, rec.data.enabled,
            ])
            break
          case 'event': {
            const [row] = await exec<{ seq: number }>(
              `INSERT INTO ${this.s}.events (id, tenant_id, type, subject_id, payload, created_at) VALUES ($1, $2, $3, $4, $5, $6) RETURNING seq::int AS seq`,
              [rec.data.id, tenantId, rec.data.type, rec.data.subjectId, JSON.stringify(rec.data.payload), rec.data.createdAt],
            )
            eventSeqMap.set(rec.data.seq, row!.seq)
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
            await exec(`INSERT INTO ${this.s}.webhook_retry_states (tenant_id, consumer, consecutive_failures, next_attempt_at, last_failure_reason) VALUES ($1, $2, $3, $4, $5)`, [
              tenantId, rec.data.consumer, rec.data.consecutiveFailures, rec.data.nextAttemptAt, rec.data.lastFailureReason ?? null,
            ])
            break
          case 'parked_event':
            deferredParked.push(rec.data)
            break
        }
      }

      const mapEventSeq = eventSeqMapper(eventSeqMap)

      if (deferredPruneThrough !== null) {
        await exec(`INSERT INTO ${this.s}.event_prune_state (tenant_id, pruned_through) VALUES ($1, $2) ON CONFLICT (tenant_id) DO UPDATE SET pruned_through = EXCLUDED.pruned_through`, [
          tenantId, mapEventSeq(deferredPruneThrough),
        ])
      }
      for (const c of deferredCursors) {
        const val = isOutboxCursor(c) ? String(mapEventSeq(Number(c.value))) : c.value
        await exec(`INSERT INTO ${this.s}.cursors (tenant_id, network, source, account, value) VALUES ($1, $2, $3, $4, $5) ON CONFLICT (tenant_id, network, source, account) DO UPDATE SET value = EXCLUDED.value`, [
          tenantId, c.network, c.source, c.account, val,
        ])
      }
      for (const a of oldestFirst(deferredAttempts)) {
        await exec(`INSERT INTO ${this.s}.webhook_delivery_attempts (id, tenant_id, consumer, event_id, event_seq, attempt_at, http_status, error, duration_ms, outcome) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`, [
          a.id, tenantId, a.consumer, a.eventId, mapEventSeq(a.eventSeq), a.at, a.httpStatus, a.error, a.durationMs, a.outcome,
        ])
      }
      for (const r of oldestFirst(deferredRewinds)) {
        await exec(`INSERT INTO ${this.s}.webhook_rewinds (id, tenant_id, consumer, from_seq, to_seq, actor, at) VALUES ($1, $2, $3, $4, $5, $6, $7)`, [
          r.id, tenantId, r.consumer, mapEventSeq(r.fromSeq), mapEventSeq(r.toSeq), r.actor, r.at,
        ])
      }
      for (const p of deferredParked) {
        await exec(`INSERT INTO ${this.s}.webhook_parked_events (id, tenant_id, consumer, event_seq, parked_at, parked_reason, refusal_count) VALUES ($1, $2, $3, $4, $5, $6, $7)`, [
          p.id, tenantId, p.consumer, mapEventSeq(p.eventSeq), p.parkedAt, p.parkedReason, p.refusalCount,
        ])
      }
      for (const b of deferredBatches) {
        await exec(`INSERT INTO ${this.s}.export_batches (tenant_id, destination, number, format, first_seq, last_seq, entity_id, line_count, totals, checksum, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`, [
          tenantId, b.destination, b.number, b.format, journalSeqMap.get(b.firstSeq) ?? b.firstSeq, journalSeqMap.get(b.lastSeq) ?? b.lastSeq, b.entityId, b.lineCount, JSON.stringify(b.totals), b.checksum, b.createdAt,
        ])
      }

      await verifyLoadedMovements(tx, tenantId)
      return counts
    })
  }

  async listTenants(): Promise<TenantSummary[]> {
    const s = this.s
    const rows = await this.keyLookup.run(true, () =>
      this.run<{
        tenant_id: string
        movements: string | number
        journal_entries: string | number
        open_exceptions: string | number
        first_at: Date | string | null
        last_at: Date | string | null
      }>(`
        SELECT
          tenant_id,
          SUM(movements) AS movements,
          SUM(journal_entries) AS journal_entries,
          SUM(open_exceptions) AS open_exceptions,
          MIN(first_at) AS first_at,
          MAX(last_at) AS last_at
        FROM (
          SELECT tenant_id, COUNT(*)::bigint AS movements, 0::bigint AS journal_entries, 0::bigint AS open_exceptions, MIN(created_at) AS first_at, MAX(created_at) AS last_at FROM ${s}.movements GROUP BY tenant_id
          UNION ALL SELECT tenant_id, 0::bigint, COUNT(*)::bigint, 0::bigint, MIN(posted_at), MAX(posted_at) FROM ${s}.journal_entries GROUP BY tenant_id
          UNION ALL SELECT tenant_id, 0::bigint, 0::bigint, SUM(CASE WHEN status = 'open' THEN 1 ELSE 0 END)::bigint, MIN(opened_at), MAX(COALESCE(resolved_at, opened_at)) FROM ${s}.exceptions GROUP BY tenant_id
          UNION ALL SELECT tenant_id, 0::bigint, 0::bigint, 0::bigint, MIN(created_at), MAX(updated_at) FROM ${s}.expectations GROUP BY tenant_id
          UNION ALL SELECT tenant_id, 0::bigint, 0::bigint, 0::bigint, MIN(created_at), MAX(created_at) FROM ${s}.allocations GROUP BY tenant_id
          UNION ALL SELECT tenant_id, 0::bigint, 0::bigint, 0::bigint, MIN(decided_at), MAX(decided_at) FROM ${s}.decisions GROUP BY tenant_id
          UNION ALL SELECT tenant_id, 0::bigint, 0::bigint, 0::bigint, MIN(created_at), MAX(created_at) FROM ${s}.events GROUP BY tenant_id
          UNION ALL SELECT tenant_id, 0::bigint, 0::bigint, 0::bigint, MIN(created_at), MAX(updated_at) FROM ${s}.schedules GROUP BY tenant_id
          UNION ALL SELECT tenant_id, 0::bigint, 0::bigint, 0::bigint, MIN(created_at), MAX(created_at) FROM ${s}.journal_period_actions GROUP BY tenant_id
          UNION ALL SELECT tenant_id, 0::bigint, 0::bigint, 0::bigint, MIN(created_at), MAX(created_at) FROM ${s}.refund_links GROUP BY tenant_id
          UNION ALL SELECT tenant_id, 0::bigint, 0::bigint, 0::bigint, MIN(created_at), MAX(created_at) FROM ${s}.internal_transfer_links GROUP BY tenant_id
          UNION ALL SELECT tenant_id, 0::bigint, 0::bigint, 0::bigint, MIN(valued_at), MAX(valued_at) FROM ${s}.movement_valuations GROUP BY tenant_id
          UNION ALL SELECT tenant_id, 0::bigint, 0::bigint, 0::bigint, MIN(created_at), MAX(created_at) FROM ${s}.account_openings GROUP BY tenant_id
          UNION ALL SELECT tenant_id, 0::bigint, 0::bigint, 0::bigint, MIN(created_at), MAX(created_at) FROM ${s}.entities GROUP BY tenant_id
          UNION ALL SELECT tenant_id, 0::bigint, 0::bigint, 0::bigint, MIN(created_at), MAX(created_at) FROM ${s}.account_entities GROUP BY tenant_id
          UNION ALL SELECT tenant_id, 0::bigint, 0::bigint, 0::bigint, MIN(created_at), MAX(created_at) FROM ${s}.api_keys GROUP BY tenant_id
          UNION ALL SELECT tenant_id, 0::bigint, 0::bigint, 0::bigint, MIN(added_at), MAX(added_at) FROM ${s}.watched_accounts GROUP BY tenant_id
          UNION ALL SELECT tenant_id, 0::bigint, 0::bigint, 0::bigint, MIN(last_attempt_at), MAX(last_attempt_at) FROM ${s}.sync_state GROUP BY tenant_id
          UNION ALL SELECT tenant_id, 0::bigint, 0::bigint, 0::bigint, MIN(attempt_at), MAX(attempt_at) FROM ${s}.webhook_delivery_attempts GROUP BY tenant_id
          UNION ALL SELECT tenant_id, 0::bigint, 0::bigint, 0::bigint, MIN(at), MAX(at) FROM ${s}.webhook_rewinds GROUP BY tenant_id
          UNION ALL SELECT tenant_id, 0::bigint, 0::bigint, 0::bigint, MIN(created_at), MAX(created_at) FROM ${s}.export_batches GROUP BY tenant_id
          UNION ALL SELECT tenant_id, 0::bigint, 0::bigint, 0::bigint, MIN(last_exported_at), MAX(last_exported_at) FROM ${s}.exports GROUP BY tenant_id
          UNION ALL SELECT DISTINCT tenant_id, 0::bigint, 0::bigint, 0::bigint, NULL::timestamptz, NULL::timestamptz FROM ${s}.cursors
          UNION ALL SELECT DISTINCT tenant_id, 0::bigint, 0::bigint, 0::bigint, NULL::timestamptz, NULL::timestamptz FROM ${s}.expectation_reference_index
          UNION ALL SELECT DISTINCT tenant_id, 0::bigint, 0::bigint, 0::bigint, NULL::timestamptz, NULL::timestamptz FROM ${s}.accrual_modes
          UNION ALL SELECT DISTINCT tenant_id, 0::bigint, 0::bigint, 0::bigint, NULL::timestamptz, NULL::timestamptz FROM ${s}.event_prune_state
        ) t
        GROUP BY tenant_id
        ORDER BY tenant_id
      `),
    )
    const toDateOrNull = (v: Date | string | null): Date | null => (v === null ? null : v instanceof Date ? v : new Date(v))
    return rows.map((r) => ({
      tenantId: r.tenant_id,
      movements: Number(r.movements),
      journalEntries: Number(r.journal_entries),
      openExceptions: Number(r.open_exceptions),
      firstActivity: toDateOrNull(r.first_at),
      lastActivity: toDateOrNull(r.last_at),
    }))
  }

  async removeTenant(input: RemoveTenantInput): Promise<TenantRemovalRecord> {
    validateRemoveTenantInput(input)
    const { tenantId, actor, reason, dryRun } = input
    const client = await this.pool.connect()
    let broken: Error | undefined
    try {
      await client.query(dryRun ? 'BEGIN READ ONLY' : 'BEGIN')
      if (this.rls !== undefined) {
        await client.query('SELECT set_config($1, $2, true)', [this.rlsSetting, tenantId])
      }
      if (!dryRun) {
        // Take the same per-tenant advisory locks other writers use so this
        // tenant cannot race its own removal while other tenants write freely.
        await client.query('SELECT pg_advisory_xact_lock(hashtext($1))', [`nostro:events:${this.s}:${tenantId}`])
        await client.query('SELECT pg_advisory_xact_lock(hashtext($1))', [`nostro:journal-period:${this.s}:${tenantId}`])
      }

      const watchedRows = (
        await client.query<{ account: string }>(
          `SELECT account FROM ${this.s}.watched_accounts WHERE tenant_id = $1 ORDER BY account`,
          [tenantId],
        )
      ).rows
      const activeKeyRows = (
        await client.query<{ id: string; label: string }>(
          `SELECT id, label FROM ${this.s}.api_keys WHERE tenant_id = $1 AND revoked_at IS NULL ORDER BY id`,
          [tenantId],
        )
      ).rows
      const blockers = {
        watchedAccounts: watchedRows.map((r) => r.account),
        activeApiKeys: activeKeyRows.map((r) => ({ id: r.id, label: r.label })),
      }

      const counts: Record<string, number> = {}
      if (dryRun) {
        for (const table of TENANT_DELETE_ORDER) {
          const { rows } = await client.query<{ n: string | number }>(
            `SELECT COUNT(*)::bigint AS n FROM ${this.s}.${table} WHERE tenant_id = $1`,
            [tenantId],
          )
          counts[table] = Number(rows[0]!.n)
        }
        await client.query('COMMIT')
        return {
          id: this.ids(),
          tenantId,
          removedAt: this.now(),
          actor,
          reason,
          counts,
          blockers,
        }
      }

      assertNoRemovalBlockers(tenantId, blockers)

      await client.query("SELECT set_config('nostro.tenant_removal', $1, true)", [tenantId])
      for (const table of TENANT_DELETE_ORDER) {
        const result = await client.query(`DELETE FROM ${this.s}.${table} WHERE tenant_id = $1`, [tenantId])
        counts[table] = result.rowCount ?? 0
      }

      const id = this.ids()
      const removedAt = this.now()
      await client.query(
        `INSERT INTO ${this.s}.tenant_removals (id, removed_tenant_id, removed_at, actor, reason, row_counts)
         VALUES ($1, $2, $3, $4, $5, $6::jsonb)`,
        [id, tenantId, removedAt, actor, reason, JSON.stringify(counts)],
      )
      await client.query('COMMIT')
      return { id, tenantId, removedAt, actor, reason, counts }
    } catch (err) {
      await client.query('ROLLBACK').catch((rollbackError: unknown) => {
        broken = rollbackError instanceof Error ? rollbackError : new Error(String(rollbackError))
      })
      throw err
    } finally {
      client.release(broken)
    }
  }

  async close(): Promise<void> {
    if (this.ownsPool) await this.pool.end()
  }
}

const normalizePgSql = (schema: string, sql: string): string =>
  sql.replaceAll(`"${schema}".`, '').replaceAll(`${schema}.`, '').replace(/\s+/g, ' ').trim()

/** Introspect a PostgreSQL schema into a canonical SchemaManifest. */
export async function introspectPostgresSchema(
  client: PoolClient,
  schema: string,
  version = MIGRATIONS.length,
): Promise<SchemaManifest> {
  const { rows: tableRows } = await client.query<{ table_name: string }>(
    `SELECT table_name FROM information_schema.tables
      WHERE table_schema = $1 AND table_type = 'BASE TABLE'
      ORDER BY table_name`,
    [schema],
  )
  const { rows: colRows } = await client.query<{
    table_name: string
    column_name: string
    data_type: string
    udt_name: string
    is_nullable: string
  }>(
    `SELECT table_name, column_name, data_type, udt_name, is_nullable
       FROM information_schema.columns
      WHERE table_schema = $1
      ORDER BY table_name, ordinal_position`,
    [schema],
  )
  const { rows: idxRows } = await client.query<{
    tablename: string
    indexname: string
    indexdef: string
  }>(
    `SELECT tablename, indexname, indexdef
       FROM pg_indexes
      WHERE schemaname = $1
      ORDER BY tablename, indexname`,
    [schema],
  )
  const { rows: conRows } = await client.query<{
    table_name: string
    conname: string
    condef: string
  }>(
    `SELECT c.relname AS table_name, con.conname, pg_get_constraintdef(con.oid) AS condef
       FROM pg_constraint con
       JOIN pg_class c ON c.oid = con.conrelid
       JOIN pg_namespace n ON n.oid = c.relnamespace
      WHERE n.nspname = $1
      ORDER BY c.relname, con.conname`,
    [schema],
  )
  const { rows: trgRows } = await client.query<{
    table_name: string
    tgname: string
    tgdef: string
  }>(
    `SELECT c.relname AS table_name, t.tgname, pg_get_triggerdef(t.oid) AS tgdef
       FROM pg_trigger t
       JOIN pg_class c ON c.oid = t.tgrelid
       JOIN pg_namespace n ON n.oid = c.relnamespace
      WHERE n.nspname = $1 AND NOT t.tgisinternal
      ORDER BY c.relname, t.tgname`,
    [schema],
  )

  const tables: Record<string, SchemaTableManifest> = {}
  for (const { table_name: name } of tableRows) {
    const columns: Record<string, { type: string; nullable: boolean }> = {}
    for (const c of colRows) {
      if (c.table_name !== name) continue
      columns[c.column_name] = { type: c.data_type === 'USER-DEFINED' ? c.udt_name : c.data_type, nullable: c.is_nullable === 'YES' }
    }
    const indexes: Record<string, string> = {}
    for (const i of idxRows) {
      if (i.tablename !== name) continue
      indexes[i.indexname] = normalizePgSql(schema, i.indexdef)
    }
    const constraints: Record<string, string> = {}
    for (const con of conRows) {
      if (con.table_name !== name) continue
      constraints[con.conname] = normalizePgSql(schema, con.condef)
    }
    const triggers: Record<string, string> = {}
    for (const trg of trgRows) {
      if (trg.table_name !== name) continue
      triggers[trg.tgname] = normalizePgSql(schema, trg.tgdef)
    }
    tables[name] = { columns, indexes, constraints, triggers }
  }
  return { version, tables }
}
