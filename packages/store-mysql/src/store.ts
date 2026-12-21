import { randomUUID } from 'node:crypto'
import mysql from 'mysql2/promise'
import type { Pool, PoolConnection } from 'mysql2/promise'
import type { ResultSetHeader, RowDataPacket } from 'mysql2'
import { EventHistoryPrunedError, sourceRecordKey, parseAsset } from '@nostro-labs/nostro'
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
  AssetId,
  ClaimableBalance,
  ClaimableBalanceQuery,
  ClaimableStatus,
  ClaimableUpsertResult,
  SumAllocationsQuery,
  CursorKey,
  DecisionQuery,
  DecisionRecord,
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
  MovementConfirmation,
  MovementConfirmationQuery,
  MovementConflict,
  MovementQuery,
  DiscoveryRule,
  NewDiscoveryRule,
  WalletLimit,
  NewWalletLimit,
  WalletLimitQuery,
  NewAccountEntity,
  NewAccountOpening,
  NewAllocation,
  NewClaimableBalance,
  NewDecisionSnapshot,
  NewEntity,
  NewInternalTransferLink,
  NewException,
  NewExpectation,
  NewJournalEntry,
  NewJournalLine,
  NewMovement,
  NewMovementConfirmation,
  NewDeliveryAttempt,
  NewOutboxEvent,
  NewSchedule,
  NewTokenRegistration,
  OutboxEvent,
  Rewind,
  WebhookRetryState,
  ParkedEvent,
  IdempotencyKey,
  RewindInput,
  RewindQuery,
  PruneEventsResult,
  RefundLink,
  Schedule,
  ScheduleQuery,
  RefundQuery,
  Resolution,
  SchemaVersion,
  StoreReader,
  StoreTx,
  TokenQuery,
  TokenRegistration,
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
  assertValidConfirmationStatus,
  ValidationError,
  assertValidNewAccountEntity,
  assertValidNewAccountOpening,
  assertValidNewAllocation,
  assertValidNewClaimableBalance,
  assertValidNewEntity,
  assertValidNewInternalTransferLink,
  assertValidNewException,
  assertValidNewExpectation,
  assertValidNewJournalEntry,
  assertValidNewMovement,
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
  ClaimableBalanceRow,
  DecisionRow,
  EntityRow,
  InternalTransferLinkRow,
  DeliveryAttemptRow,
  EventRow,
  ExceptionRow,
  ExpectationRow,
  JournalEntryRow,
  JournalLineRow,
  MovementConfirmationRow,
  MovementRow,
  MovementValuationRow,
  RewindRow,
  ScheduleRow,
  TokenRegistrationRow,
} from './rows.js'
import { flag, memoColumns, storedOpeningBalance, toAccountEntity, toAccountOpening, toAllocation, toClaimableBalance, toDecisionRecord, toDeliveryAttempt, toEntity, toEvent, toException, toExpectation, toInternalTransferLink, toJournalEntry, toMovement, toMovementConfirmation, toRewind, toSchedule, toTokenRegistration, toValuation } from './rows.js'
import { MIGRATIONS, MIGRATION_CHECKSUMS, isAcceptedMigrationChecksum, quoteSchema } from './schema.js'

export interface MysqlStoreOptions {
  readonly pool?: Pool
  readonly connectionString?: string
  readonly database?: string
  readonly ids?: () => string
  readonly now?: () => Date
}

type Run = <R>(sql: string, params?: readonly unknown[]) => Promise<R[]>
type Exec = (sql: string, params?: readonly unknown[]) => Promise<ResultSetHeader>

const TIME = 'DATETIME(6)'
const ENGINE = ' ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin ROW_FORMAT=DYNAMIC'

interface ParsedUrl {
  readonly config: Record<string, unknown>
  readonly database: string
}

const CONNECTION_FLAGS = {
  charset: 'utf8mb4',
  timezone: 'Z',
  supportBigNumbers: true,
  bigNumberStrings: true,
  decimalNumbers: false,
  multipleStatements: false,
}

function parseConnectionString(url: string): ParsedUrl {
  let parsed: URL
  try {
    parsed = new URL(url)
  } catch {
    throw new Error(`Invalid MySQL connection string ${JSON.stringify(url)}.`)
  }
  const database = decodeURIComponent(parsed.pathname.replace(/^\//, ''))
  const config: Record<string, unknown> = {
    ...CONNECTION_FLAGS,
    host: parsed.hostname,
    port: parsed.port === '' ? 3306 : Number(parsed.port),
    user: decodeURIComponent(parsed.username),
    password: decodeURIComponent(parsed.password),
  }
  for (const [key, value] of parsed.searchParams) {
    config[key] = key === 'ssl' ? value !== 'false' && value !== '0' : value
  }
  return { config, database }
}

class Where {
  readonly params: unknown[] = []
  private readonly clauses: string[] = []

  add(sql: (p: string) => string, value: unknown): this {
    if (value !== undefined) {
      this.params.push(value)
      this.clauses.push(sql('?'))
    }
    return this
  }

  raw(sql: string): this {
    this.clauses.push(sql)
    return this
  }

  in(sql: (p: string) => string, values: readonly unknown[] | undefined): this {
    if (values === undefined) return this
    if (values.length === 0) {
      this.clauses.push('1 = 0')
      return this
    }
    this.params.push([...values])
    this.clauses.push(sql('?'))
    return this
  }

  pair(sql: (a: string, b: string) => string, values: readonly unknown[] | undefined): this {
    if (values === undefined) return this
    if (values.length === 0) {
      this.clauses.push('1 = 0')
      return this
    }
    this.params.push([...values], [...values])
    this.clauses.push(sql('?', '?'))
    return this
  }

  limit(n: number | undefined): string {
    if (n === undefined) return ''
    this.params.push(n)
    return ' LIMIT ?'
  }

  toString(): string {
    return this.clauses.length === 0 ? '' : ` WHERE ${this.clauses.join(' AND ')}`
  }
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

const MAX_MYSQL_BATCH_ROWS = 1_000
const MAX_MYSQL_BATCH_BYTES = 2 * 1024 * 1024

function estimateRowBytes(row: readonly unknown[]): number {
  let bytes = 32
  for (const v of row) {
    if (typeof v === 'string') bytes += Buffer.byteLength(v, 'utf8') + 4
    else if (Buffer.isBuffer(v)) bytes += v.length + 4
    else bytes += 16
  }
  return bytes
}

function chunkMysqlRows<R extends readonly unknown[]>(rows: readonly R[]): R[][] {
  const chunks: R[][] = []
  let current: R[] = []
  let currentBytes = 0
  for (const row of rows) {
    const rowBytes = estimateRowBytes(row)
    if (current.length > 0 && (current.length >= MAX_MYSQL_BATCH_ROWS || currentBytes + rowBytes > MAX_MYSQL_BATCH_BYTES)) {
      chunks.push(current)
      current = []
      currentBytes = 0
    }
    current.push(row)
    currentBytes += rowBytes
  }
  if (current.length > 0) chunks.push(current)
  return chunks
}

function valuesSql(rows: readonly (readonly unknown[])[]): { sql: string; params: unknown[] } {
  const width = rows[0]?.length ?? 0
  const params = rows.flatMap((row) => [...row])
  return {
    sql: rows.map(() => `(${new Array<string>(width).fill('?').join(', ')})`).join(', '),
    params,
  }
}

function tupleIn(rows: readonly (readonly unknown[])[]): {
  sql: string
  params: unknown[]
} {
  const width = rows[0]?.length ?? 0
  return {
    sql: rows.map(() => `(${new Array<string>(width).fill('?').join(', ')})`).join(', '),
    params: rows.flatMap((row) => [...row]),
  }
}

class MysqlReader implements StoreReader {
  constructor(
    protected readonly s: string,
    protected readonly run: Run,
    protected readonly exec: Exec,
  ) {}

  async getMovement(tenantId: string, id: string): Promise<Movement | null> {
    const [row] = await this.run<MovementRow>(
      `SELECT * FROM ${this.s}.movements WHERE tenant_id = ? AND id = ?`,
      [tenantId, id],
    )
    return row === undefined ? null : toMovement(row)
  }

  async listMovementSourceRecords(tenantId: string, movementId: string): Promise<SourceRecord[]> {
    const rows=await this.run<{tenant_id:string;network:string;kind:SourceRecord['kind'];horizon_id:string;digest:string;json:Json|string;first_seen_at:Date}>(
      `SELECT sr.* FROM ${this.s}.source_records sr JOIN ${this.s}.movement_source_records msr ON msr.source_record_id=sr.id
       WHERE msr.tenant_id=? AND msr.movement_id=? ORDER BY sr.id`,[tenantId,movementId])
    return rows.map(r=>({tenantId:r.tenant_id,network:r.network,kind:r.kind,id:r.horizon_id,digest:r.digest,
      json:typeof r.json==='string'?JSON.parse(r.json) as Json:r.json,firstSeenAt:new Date(r.first_seen_at)}))
  }

  async listMovements(q: MovementQuery): Promise<Movement[]> {
    const order = movementOrder(q)
    if (q.ids?.length === 0) return []
    const desc = order === 'desc'
    const w = new Where()
      .add((p) => `tenant_id = ${p}`, q.tenantId)
      .in((p) => `id IN (${p})`, q.ids)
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
    if (q.memo !== undefined) {
      // Id, hash and return memos are in memo_value; a text memo's bytes are in memo_text.
      w.params.push(q.memo, Buffer.from(q.memo, 'utf8'))
      w.raw('(memo_value = ? OR memo_text = ?)')
    }
    addMysqlAmountFilters(w, q)
    const orderBy = order === 'newest' ? 'ledger DESC, seq DESC' : `seq${desc ? ' DESC' : ''}`
    const sql = `SELECT * FROM ${this.s}.movements${w} ORDER BY ${orderBy}${w.limit(q.limit)}`
    return (await this.run<MovementRow>(sql, w.params)).map(toMovement)
  }

  async findMovementByOriginBalance(tenantId: string, network: string, balanceId: string): Promise<Movement | null> {
    const [row] = await this.run<MovementRow>(
      `SELECT * FROM ${this.s}.movements
        WHERE tenant_id = ? AND network = ? AND origin_balance_id = ? AND direction = 'credit'
        ORDER BY seq LIMIT 1`,
      [tenantId, network, balanceId],
    )
    return row === undefined ? null : toMovement(row)
  }

  async getTokenRegistration(network: string, asset: AssetId): Promise<TokenRegistration | null> {
    const [row] = await this.run<TokenRegistrationRow>(
      `SELECT * FROM ${this.s}.token_registrations WHERE network = ? AND asset = ?`,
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
      `SELECT * FROM ${this.s}.claimable_balances WHERE tenant_id = ? AND network = ? AND balance_id = ?`,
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
      .in((p) => `status IN (${p})`, q.status)
      .add((p) => `seq > ${p}`, q.afterSeq)
    const sql = `SELECT * FROM ${this.s}.claimable_balances${w} ORDER BY seq${w.limit(q.limit)}`
    return (await this.run<ClaimableBalanceRow>(sql, w.params)).map(toClaimableBalance)
  }

  async getMovementConfirmation(tenantId: string, movementId: string): Promise<MovementConfirmation | null> {
    const [row] = await this.run<MovementConfirmationRow>(
      `SELECT * FROM ${this.s}.movement_confirmations WHERE tenant_id = ? AND movement_id = ?`,
      [tenantId, movementId],
    )
    return row === undefined ? null : toMovementConfirmation(row)
  }

  async listMovementConfirmations(q: MovementConfirmationQuery): Promise<MovementConfirmation[]> {
    if (q.movementIds?.length === 0) return []
    const w = new Where()
      .add((p) => `c.tenant_id = ${p}`, q.tenantId)
      .in((p) => `c.movement_id IN (${p})`, q.movementIds)
      .in((p) => `c.status IN (${p})`, q.status)
      .add((p) => `c.first_attempt_at < ${p}`, q.firstAttemptBefore)
      .add((p) => `m.network = ${p}`, q.network)
    const join = q.network === undefined ? '' : ` JOIN ${this.s}.movements m ON m.id = c.movement_id`
    const sql = `SELECT c.* FROM ${this.s}.movement_confirmations c${join}${w} ORDER BY c.first_attempt_at, c.movement_id${w.limit(q.limit)}`
    return (await this.run<MovementConfirmationRow>(sql, w.params)).map(toMovementConfirmation)
  }

  async getExpectation(tenantId: string, id: string): Promise<Expectation | null> {
    const [row] = await this.run<ExpectationRow>(
      `SELECT * FROM ${this.s}.expectations WHERE tenant_id = ? AND id = ?`,
      [tenantId, id],
    )
    return row === undefined ? null : toExpectation(row)
  }

  async getExpectationByReference(tenantId: string, reference: string): Promise<Expectation | null> {
    const [row] = await this.run<ExpectationRow>(
      `SELECT * FROM ${this.s}.expectations WHERE tenant_id = ? AND reference = ?`,
      [tenantId, reference],
    )
    return row === undefined ? null : toExpectation(row)
  }

  async getExpectationsByNormalizedReference(tenantId: string, normalized: string): Promise<Expectation[]> {
    if (normalized === '') return []
    const rows = await this.run<ExpectationRow>(
      `SELECT e.* FROM ${this.s}.expectation_reference_index k
         JOIN ${this.s}.expectations e ON e.id = k.expectation_id
        WHERE k.tenant_id = ? AND k.normalized = ?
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
      .in((p) => `id IN (${p})`, q.ids)
      .add((p) => `account = ${p}`, q.account)
      .add((p) => `asset = ${p}`, q.asset)
      .add((p) => `direction = ${p}`, q.direction)
      .add((p) => `due_at >= ${p}`, q.dueFrom)
      .add((p) => `due_at < ${p}`, q.dueTo)
      .add((p) => `status IN ('open', 'partially_paid') AND due_at IS NOT NULL AND due_at < ${p}`, q.overdueBefore)
      .in((p) => `status IN (${p})`, q.status)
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
    if (q.referencePrefix !== undefined) {
      w.add((p) => `LEFT(reference, ${q.referencePrefix!.length}) = ${p}`, q.referencePrefix)
    }
    addMysqlAmountFilters(w, q)
    const sql = `SELECT * FROM ${this.s}.expectations${w} ORDER BY seq${desc ? ' DESC' : ''}${w.limit(q.limit)}`
    return (await this.run<ExpectationRow>(sql, w.params)).map(toExpectation)
  }

  async listAllocations(q: AllocationQuery): Promise<Allocation[]> {
    if (q.movementIds?.length === 0 || q.expectationIds?.length === 0) return []
    const w = new Where()
      .add((p) => `tenant_id = ${p}`, q.tenantId)
      .add((p) => `id = ${p}`, q.id)
      .add((p) => `movement_id = ${p}`, q.movementId)
      .add((p) => `expectation_id = ${p}`, q.expectationId)
      .in((p) => `movement_id IN (${p})`, q.movementIds)
      .in((p) => `expectation_id IN (${p})`, q.expectationIds)
    return (await this.run<AllocationRow>(`SELECT * FROM ${this.s}.allocations${w}${q.includeReversed ? '' : ' AND reversed_at IS NULL'} ORDER BY seq`, w.params)).map(
      toAllocation,
    )
  }

  async sumAllocations(q: SumAllocationsQuery): Promise<Map<string, bigint>> {
    const totals = new Map<string, bigint>()
    if (q.expectationIds.length === 0) return totals
    for (let i = 0; i < q.expectationIds.length; i += MAX_MYSQL_BATCH_ROWS) {
      const chunk = q.expectationIds.slice(i, i + MAX_MYSQL_BATCH_ROWS)
      const rows = await this.run<{ expectation_id: string; total: string }>(
        `SELECT expectation_id, CAST(SUM(amount) AS CHAR) AS total
           FROM ${this.s}.allocations
          WHERE tenant_id = ? AND expectation_id IN (?)
          GROUP BY expectation_id`,
        [q.tenantId, chunk],
      )
      for (const r of rows) {
        totals.set(r.expectation_id, BigInt(r.total))
      }
    }
    return totals
  }

  async getSchedule(tenantId: string, id: string): Promise<Schedule | null> {
    const [row] = await this.run<ScheduleRow>(
      `SELECT * FROM ${this.s}.schedules WHERE tenant_id = ? AND id = ?`,
      [tenantId, id],
    )
    return row === undefined ? null : toSchedule(row)
  }

  async listSchedules(query: ScheduleQuery): Promise<Schedule[]> {
    const w = new Where().add((p) => `tenant_id = ${p}`, query.tenantId)
    if (query.activeOnly) w.raw('ended_at IS NULL')
    const sql = `SELECT * FROM ${this.s}.schedules${w} ORDER BY start_at, id${w.limit(query.limit ?? 100)}`
    return (await this.run<ScheduleRow>(sql, w.params)).map(toSchedule)
  }

  async getDecision(tenantId: string, movementId: string): Promise<DecisionRecord | null> {
    const [row] = await this.run<DecisionRow>(
      `SELECT * FROM ${this.s}.decisions WHERE tenant_id = ? AND movement_id = ?`,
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
      `SELECT * FROM ${this.s}.exceptions WHERE tenant_id = ? AND id = ?`,
      [tenantId, id],
    )
    return row === undefined ? null : toException(row)
  }

  async listExceptions(q: ExceptionQuery): Promise<ExceptionRecord[]> {
    if (q.ids?.length === 0 || q.movementIds?.length === 0 || q.expectationIds?.length === 0) return []
    const desc = q.order === 'desc'
    const w = new Where()
      .add((p) => `tenant_id = ${p}`, q.tenantId)
      .in((p) => `id IN (${p})`, q.ids)
      .add((p) => `status = ${p}`, q.status)
      .add((p) => `code = ${p}`, q.code)
      .add((p) => `movement_id = ${p}`, q.movementId)
      .in((p) => `movement_id IN (${p})`, q.movementIds)
      .add((p) => `expectation_id = ${p}`, q.expectationId)
      .in((p) => `expectation_id IN (${p})`, q.expectationIds)
      .add((p) => (desc ? `seq < ${p}` : `seq > ${p}`), q.afterSeq)
    const sql = `SELECT * FROM ${this.s}.exceptions${w} ORDER BY seq${desc ? ' DESC' : ''}${w.limit(q.limit)}`
    return (await this.run<ExceptionRow>(sql, w.params)).map(toException)
  }

  async getEntity(tenantId: string, id: string): Promise<Entity | null> {
    const [row] = await this.run<EntityRow>(
      `SELECT * FROM ${this.s}.entities WHERE tenant_id = ? AND id = ?`,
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
      `SELECT * FROM ${this.s}.account_entities WHERE tenant_id = ? AND network = ? AND account = ?`,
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
      `SELECT * FROM ${this.s}.internal_transfer_links WHERE tenant_id = ? AND id = ?`,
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
      .pair((a, b) => `(movement_a IN (${a}) OR movement_b IN (${b}))`, q.movementIds)
    const rows = await this.run<InternalTransferLinkRow>(
      `SELECT * FROM ${this.s}.internal_transfer_links${w} ORDER BY created_at, id${w.limit(q.limit)}`,
      w.params,
    )
    return rows.map(toInternalTransferLink)
  }

  async getAccountOpening(tenantId: string, network: string, account: string): Promise<AccountOpening | null> {
    const [row] = await this.run<AccountOpeningRow>(
      `SELECT * FROM ${this.s}.account_openings WHERE tenant_id = ? AND network = ? AND account = ?`,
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
      .in((p) => `movement_id IN (${p})`, q.movementIds)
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
      `SELECT * FROM ${this.s}.journal_lines WHERE entry_id IN (?) ORDER BY entry_id, line_no`,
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
      `SELECT COALESCE(pruned_through, 0) AS seq FROM ${this.s}.event_prune_state WHERE tenant_id = ?`,
      [tenantId],
    )
    return Number(row?.seq ?? 0)
  }

  async getLatestEventSeq(tenantId: string): Promise<number> {
    const [row] = await this.run<{ seq: string | number | null }>(
      `SELECT MAX(seq) AS seq FROM ${this.s}.events WHERE tenant_id = ?`,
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
         WHERE tenant_id = ? AND network = 'nostro' AND source = 'outbox' AND value IS NOT NULL
       UNION
       SELECT DISTINCT consumer AS account FROM ${this.s}.webhook_delivery_attempts WHERE tenant_id = ?
       UNION
       SELECT DISTINCT consumer AS account FROM ${this.s}.webhook_rewinds WHERE tenant_id = ?
       UNION
       SELECT consumer AS account FROM ${this.s}.webhook_retry_states WHERE tenant_id = ?
       UNION
       SELECT DISTINCT consumer AS account FROM ${this.s}.webhook_parked_events WHERE tenant_id = ?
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
      `SELECT * FROM ${this.s}.webhook_retry_states WHERE tenant_id = ? AND consumer = ?`,
      [tenantId, consumer],
    )
    return row === undefined ? null : toWebhookRetryState(row)
  }

  async getParkedEvents(tenantId: string, consumer: string): Promise<ParkedEvent[]> {
    const rows = await this.run<ParkedEventRow>(
      `SELECT * FROM ${this.s}.webhook_parked_events WHERE tenant_id = ? AND consumer = ? ORDER BY event_seq, id`,
      [tenantId, consumer],
    )
    return rows.map(toParkedEvent)
  }

  async getIdempotencyKey(tenantId: string, fingerprint: string): Promise<IdempotencyKey | null> {
    const [row] = await this.run<IdempotencyKeyRow>(
      `SELECT * FROM ${this.s}.idempotency_keys WHERE tenant_id = ? AND fingerprint = ?`,
      [tenantId, fingerprint],
    )
    return row === undefined ? null : toIdempotencyKey(row)
  }

  async rematchWindow(k: CursorKey) {
    const sql = `SELECT
      (SELECT value FROM ${this.s}.cursors WHERE tenant_id = ? AND network = ? AND source = ? AND account = ?) AS saved,
      (SELECT MAX(seq) FROM ${this.s}.events WHERE tenant_id = ? AND type IN ('expectation.created','expectation.amended')) AS latest,
      (SELECT pruned_through FROM ${this.s}.event_prune_state WHERE tenant_id = ?) AS pruned`
    const args = [k.tenantId, k.network, k.source, k.account, k.tenantId, k.tenantId]
    const [row] = await this.run<{ saved: string | null; latest: number | null; pruned: number | null }>(sql, args)
    const pruned = Number(row!.pruned ?? 0)
    return { position: row!.saved == null ? null : Number(row!.saved), latest: Math.max(pruned, Number(row!.latest ?? 0)), pruned }
  }

  async getCursor(k: CursorKey): Promise<string | null> {
    const [row] = await this.run<{ value: string | null }>(
      `SELECT value FROM ${this.s}.cursors WHERE tenant_id = ? AND network = ? AND source = ? AND account = ?`,
      [k.tenantId, k.network, k.source, k.account],
    )
    return row?.value ?? null
  }

  async getNetwork(label: string): Promise<NetworkPin | null> {
    const [row] = await this.run<{ label: string; passphrase: string; pinned_at: Date }>(
      `SELECT label, passphrase, pinned_at FROM ${this.s}.networks WHERE label = ?`,
      [label],
    )
    return row === undefined ? null : { label: row.label, passphrase: row.passphrase, pinnedAt: new Date(row.pinned_at) }
  }

  async findApiKeyByDigest(digest: string): Promise<ApiKeyRow | null> {
    const [row] = await this.run<ApiKeyDbRow>(`SELECT * FROM ${this.s}.api_keys WHERE digest = ?`, [digest])
    return row === undefined ? null : toApiKey(row)
  }

  async listApiKeys(tenantId?: string): Promise<ApiKeyRow[]> {
    const rows =
      tenantId === undefined
        ? await this.run<ApiKeyDbRow>(`SELECT * FROM ${this.s}.api_keys ORDER BY created_at, id`)
        : await this.run<ApiKeyDbRow>(`SELECT * FROM ${this.s}.api_keys WHERE tenant_id = ? ORDER BY created_at, id`, [tenantId])
    return rows.map(toApiKey)
  }

  async listWatchedAccounts(tenantId: string): Promise<WatchedAccountRow[]> {
    const rows = await this.run<WatchedDbRow>(`SELECT * FROM ${this.s}.watched_accounts WHERE tenant_id = ? ORDER BY added_at, account`, [tenantId])
    return rows.map(toWatched)
  }

  async listIgnoredDiscoveredAccounts(tenantId: string): Promise<string[]> {
    const rows = await this.run<{ account: string }>(`SELECT account FROM ${this.s}.ignored_discovered_accounts WHERE tenant_id = ? ORDER BY account`, [tenantId])
    return rows.map((r) => r.account)
  }

  async listDiscoveryRules(tenantId: string): Promise<DiscoveryRule[]> {
    const rows = await this.run<DiscoveryRuleDbRow>(`SELECT * FROM ${this.s}.discovery_rules WHERE tenant_id = ? ORDER BY sponsor`, [tenantId])
    return rows.map(toDiscoveryRule)
  }

  async getDiscoveryRule(tenantId: string, sponsor: string): Promise<DiscoveryRule | null> {
    const [row] = await this.run<DiscoveryRuleDbRow>(`SELECT * FROM ${this.s}.discovery_rules WHERE tenant_id = ? AND sponsor = ?`, [tenantId, sponsor])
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
    const rows = await this.run<SyncDbRow>(`SELECT * FROM ${this.s}.sync_state WHERE tenant_id = ? ORDER BY account, source, network`, [tenantId])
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
        WHERE tenant_id = ? ORDER BY seq DESC LIMIT 1`,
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
      blocker_counts: string | null
      created_at: Date
    }>(
      `SELECT action, closed_through, note, reason, accepted_open, blocker_counts, created_at
         FROM ${this.s}.journal_period_actions WHERE tenant_id = ? ORDER BY seq`,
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
    const w = new Where()
      .add((p) => `tenant_id = ${p}`, q.tenantId)
      .add((p) => `credit_movement_id = ${p}`, q.creditMovementId)
      .add((p) => `refund_movement_id = ${p}`, q.refundMovementId)
      .pair((a, b) => `(credit_movement_id IN (${a}) OR refund_movement_id IN (${b}))`, q.movementIds)
    return (await this.run<Record<string, unknown>>(`SELECT * FROM ${this.s}.refund_links${w} ORDER BY seq`, w.params)).map(refundLinkFromRow)
  }

  async accrualGetMode(tenantId: string): Promise<boolean> {
    const [row] = await this.run<{ active: number }>(
      `SELECT active FROM ${this.s}.accrual_modes WHERE tenant_id = ?`,
      [tenantId],
    )
    return flag(row?.active)
  }

  async accrualSetMode(tenantId: string, active: boolean): Promise<void> {
    await this.run(
      `INSERT INTO ${this.s}.accrual_modes (tenant_id, active) VALUES (?, ?)
       ON DUPLICATE KEY UPDATE active = VALUES(active)`,
      [tenantId, active ? 1 : 0],
    )
  }

  async getValuation(tenantId: string, movementId: string): Promise<MovementValuation | null> {
    const [row] = await this.run<MovementValuationRow>(
      `SELECT * FROM ${this.s}.movement_valuations WHERE tenant_id = ? AND movement_id = ?`,
      [tenantId, movementId],
    )
    return row === undefined ? null : toValuation(row)
  }

  async listValuations(q: ValuationQuery): Promise<MovementValuation[]> {
    let sql = `SELECT * FROM ${this.s}.movement_valuations WHERE tenant_id = ?`
    const params: unknown[] = [q.tenantId]
    if (q.movementId !== undefined) {
      sql += ` AND movement_id = ?`
      params.push(q.movementId)
    }
    if (q.reportingAsset !== undefined) {
      sql += ` AND reporting_asset = ?`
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
      seq: number | string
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

function addMysqlAmountFilters(
  w: Where,
  q: { readonly amount?: Money; readonly minAmount?: Money; readonly maxAmount?: Money },
): void {
  if (q.amount !== undefined) {
    w.add((p) => `asset = ${p}`, q.amount.asset)
    w.add((p) => `decimals = ${p}`, q.amount.decimals)
    w.add((p) => `amount = CAST(${p} AS DECIMAL(40, 0))`, q.amount.raw.toString())
  }
  if (q.minAmount !== undefined) {
    w.add((p) => `asset = ${p}`, q.minAmount.asset)
    w.add((p) => `decimals = ${p}`, q.minAmount.decimals)
    w.add((p) => `amount >= CAST(${p} AS DECIMAL(40, 0))`, q.minAmount.raw.toString())
  }
  if (q.maxAmount !== undefined) {
    w.add((p) => `asset = ${p}`, q.maxAmount.asset)
    w.add((p) => `decimals = ${p}`, q.maxAmount.decimals)
    w.add((p) => `amount <= CAST(${p} AS DECIMAL(40, 0))`, q.maxAmount.raw.toString())
  }
}

interface ApiKeyDbRow {
  id: string
  tenant_id: string
  label: string
  digest: string
  scopes: string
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
  caught_up: number
  last_error: string | null
  last_error_at: Date | null
}

const toApiKey = (r: ApiKeyDbRow): ApiKeyRow => ({
  id: r.id,
  tenantId: r.tenant_id,
  label: r.label,
  digest: r.digest,
  scopes: Object.freeze(JSON.parse(r.scopes) as string[]),
  createdAt: r.created_at,
  revokedAt: r.revoked_at,
  lastUsedAt: r.last_used_at,
  expiresAt: r.expires_at ?? null,
  ratePerMinute: r.rate_per_minute === null || r.rate_per_minute === undefined ? null : Number(r.rate_per_minute),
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

/** Blocker counts are stored as JSON text: keep non-negative integers only. */
function periodBlockerCounts(raw: unknown): Readonly<Record<string, number>> {
  if (typeof raw !== 'string' || raw.trim() === '') return {}
  try {
    const parsed = JSON.parse(raw) as unknown
    if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) return {}
    const out: Record<string, number> = {}
    for (const [key, value] of Object.entries(parsed as Record<string, unknown>)) {
      if (typeof value === 'number' && Number.isInteger(value) && value >= 0) out[key] = value
    }
    return out
  } catch { return {} }
}

const toSyncState = (r: SyncDbRow): SyncStateRow => ({
  tenantId: r.tenant_id,
  network: r.network,
  source: r.source,
  account: r.account,
  cursor: r.cursor,
  lastAttemptAt: r.last_attempt_at,
  lastSuccessAt: r.last_success_at,
  caughtUp: flag(r.caught_up),
  lastError: r.last_error,
  lastErrorAt: r.last_error_at,
})

const errorInfo = (err: unknown): { errno: number | undefined; code: string | undefined; message: string } => {
  const e = err as { errno?: number; code?: string; message?: string }
  return { errno: e.errno, code: e.code, message: e.message ?? String(err) }
}

const isUniqueViolation = (err: unknown, constraint: string): boolean => {
  const info = errorInfo(err)
  return info.errno === 1062 && info.message.includes(constraint)
}

const isDeadlock = (err: unknown): boolean => {
  const info = errorInfo(err)
  return info.errno === 1213 || info.code === 'ER_LOCK_DEADLOCK'
}

class MysqlTx extends MysqlReader implements StoreTx {
  private open = true
  private savepoints = 0
  private readonly periodLocks = new Set<string>()
  private readonly tenantLocks = new Set<string>()

  constructor(
    s: string,
    conn: PoolConnection,
    private readonly ids: () => string,
    private readonly now: () => Date,
  ) {
    super(
      s,
      async (sql, params) => {
        if (!this.open) throw new TransactionClosedError()
        const [result] = await conn.query(sql, params === undefined ? undefined : [...params])
        return Array.isArray(result) ? result as never : []
      },
      async (sql, params) => {
        if (!this.open) throw new TransactionClosedError()
        const [result] = await conn.query(sql, params === undefined ? undefined : [...params])
        return result as ResultSetHeader
      },
    )
  }

  close(): void {
    this.open = false
  }

  private async lockTenant(key: string): Promise<void> {
    if (this.tenantLocks.has(key)) return
    await this.run(`INSERT IGNORE INTO ${this.s}.event_locks (lock_key) VALUES (?)`, [key])
    await this.run(`SELECT lock_key FROM ${this.s}.event_locks WHERE lock_key = ? FOR UPDATE`, [key])
    this.tenantLocks.add(key)
  }

  async lockJournalPeriod(tenantId: string): Promise<JournalPeriod | null> {
    if (!this.periodLocks.has(tenantId)) {
      await this.lockTenant(`nostro:journal-period:${this.s}:${tenantId}`)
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
       VALUES (?, 'close', ?, ?, NULL, ?, ?, ?)`,
      [tenantId, through, note, acceptedOpen ?? null, JSON.stringify(blockerCounts ?? {}), this.now()],
    )
  }

  async reopenJournalPeriod(tenantId: string, reason: string): Promise<void> {
    const period = await this.lockJournalPeriod(tenantId)
    checkJournalPeriodReopen(tenantId, reason, period !== null)
    await this.run(
      `INSERT INTO ${this.s}.journal_period_actions (tenant_id, action, closed_through, note, reason, accepted_open, blocker_counts, created_at)
       VALUES (?, 'reopen', NULL, NULL, ?, NULL, '{}', ?)`,
      [tenantId, reason, this.now()],
    )
  }

  private async emit(event: NewOutboxEvent | null): Promise<void> {
    if (event === null) return
    await this.emitAll([event])
  }

  private async emitAll(events: readonly NewOutboxEvent[]): Promise<void> {
    if (events.length === 0) return
    const tenants = [...new Set(events.map((e) => e.tenantId))].sort()
    for (const tenantId of tenants) {
      await this.lockTenant(`nostro:events:${this.s}:${tenantId}`)
    }
    const now = this.now()
    const rows = events.map((event) => [
      this.ids(),
      event.tenantId,
      event.type,
      event.subjectId,
      JSON.stringify(event.payload),
      now,
    ])
    for (const chunk of chunkMysqlRows(rows)) {
      const insert = valuesSql(chunk)
      await this.run(
        `INSERT INTO ${this.s}.events (id, tenant_id, type, subject_id, payload, created_at) VALUES ${insert.sql}`,
        insert.params,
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
      `SELECT * FROM ${this.s}.expectations WHERE tenant_id = ? AND id = ? FOR UPDATE`,
      [tenantId, id],
    )
    return row === undefined ? null : toExpectation(row)
  }

  private async lockExpectation(tenantId: string, id: string): Promise<Expectation> {
    const e = await this.getExpectation(tenantId, id, true)
    if (!e) throw new NotFoundError('expectation', id)
    return e
  }

  override async getMovement(tenantId: string, id: string): Promise<Movement | null> {
    await this.lockJournalPeriod(tenantId)
    const [row] = await this.run<MovementRow>(
      `SELECT * FROM ${this.s}.movements WHERE tenant_id = ? AND id = ? FOR UPDATE`,
      [tenantId, id],
    )
    return row === undefined ? null : toMovement(row)
  }

  override async getCursor(k: CursorKey): Promise<string | null> {
    const params = [k.tenantId, k.network, k.source, k.account]
    await this.run(
      `INSERT IGNORE INTO ${this.s}.cursors (tenant_id, network, source, account, value)
       VALUES (?, ?, ?, ?, NULL)`,
      params,
    )
    const [row] = await this.run<{ value: string | null }>(
      `SELECT value FROM ${this.s}.cursors
        WHERE tenant_id = ? AND network = ? AND source = ? AND account = ? FOR UPDATE`,
      params,
    )
    return row?.value ?? null
  }

  async setCursor(k: CursorKey, value: string): Promise<void> {
    checkCursorValue(value)
    await this.run(
      `INSERT INTO ${this.s}.cursors (tenant_id, network, source, account, value) VALUES (?, ?, ?, ?, ?)
       ON DUPLICATE KEY UPDATE value = VALUES(value)`,
      [k.tenantId, k.network, k.source, k.account, value],
    )
  }

  async insertApiKey(input: NewApiKeyRow): Promise<ApiKeyRow> {
    const savepoint = `nostro_${++this.savepoints}`
    await this.run(`SAVEPOINT ${savepoint}`)
    try {
      await this.run(
        `INSERT INTO ${this.s}.api_keys (id, tenant_id, label, digest, scopes, created_at, expires_at, rate_per_minute) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
        [input.id, input.tenantId, input.label, input.digest, JSON.stringify([...input.scopes]), input.createdAt, input.expiresAt ?? null, input.ratePerMinute ?? null],
      )
      await this.run(`RELEASE SAVEPOINT ${savepoint}`)
    } catch (err) {
      await this.run(`ROLLBACK TO SAVEPOINT ${savepoint}`)
      await this.run(`RELEASE SAVEPOINT ${savepoint}`)
      if (isUniqueViolation(err, 'api_keys_digest_unique')) {
        throw new ConstraintError('api_key_digest_unique', 'that key is already stored')
      }
      throw err
    }
    const [row] = await this.run<ApiKeyDbRow>(`SELECT * FROM ${this.s}.api_keys WHERE id = ?`, [input.id])
    return toApiKey(row!)
  }

  async revokeApiKey(id: string, at: Date): Promise<ApiKeyRow> {
    const [row] = await this.run<ApiKeyDbRow>(`SELECT * FROM ${this.s}.api_keys WHERE id = ? FOR UPDATE`, [id])
    if (row === undefined) throw new NotFoundError('api_key', id)
    if (row.revoked_at === null) {
      await this.run(`UPDATE ${this.s}.api_keys SET revoked_at = ? WHERE id = ?`, [at, id])
    }
    const [updated] = await this.run<ApiKeyDbRow>(`SELECT * FROM ${this.s}.api_keys WHERE id = ?`, [id])
    return toApiKey(updated!)
  }

  async replaceApiKey(id: string, replacedBy: string, expiresAt: Date): Promise<ApiKeyRow> {
    const [row] = await this.run<ApiKeyDbRow>(`SELECT * FROM ${this.s}.api_keys WHERE id = ? FOR UPDATE`, [id])
    if (row === undefined) throw new NotFoundError('api_key', id)
    await this.run(`UPDATE ${this.s}.api_keys SET replaced_by = ?, expires_at = LEAST(COALESCE(expires_at, ?), ?) WHERE id = ?`, [
      replacedBy,
      expiresAt,
      expiresAt,
      id,
    ])
    const [updated] = await this.run<ApiKeyDbRow>(`SELECT * FROM ${this.s}.api_keys WHERE id = ?`, [id])
    return toApiKey(updated!)
  }

  async recordApiKeyUse(uses: readonly { readonly id: string; readonly at: Date }[]): Promise<void> {
    for (const { id, at } of uses) {
      await this.run(
        `UPDATE ${this.s}.api_keys SET last_used_at = GREATEST(COALESCE(last_used_at, '1970-01-01 00:00:00.000000'), ?) WHERE id = ?`,
        [at, id],
      )
    }
  }

  async insertApiWrite(input: NewApiWriteRow): Promise<ApiWriteRow> {
    const result = await this.exec(
      `INSERT INTO ${this.s}.api_writes (
         request_id, phase, tenant_id, occurred_at, key_id, key_label,
         method, operation_id, subject_id, body_sha256, status_code, problem_code
       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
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
      seq: Number(result.insertId),
      occurredAt: new Date(input.occurredAt.getTime()),
    })
  }

  async addWatchedAccount(row: WatchedAccountRow): Promise<WatchedAccountRow> {
    if (row.source !== 'discovered') {
      await this.exec(`DELETE FROM ${this.s}.ignored_discovered_accounts WHERE tenant_id = ? AND account = ?`, [
        row.tenantId,
        row.account,
      ])
    }
    await this.run(
      `INSERT INTO ${this.s}.watched_accounts (tenant_id, account, source, added_at) VALUES (?, ?, ?, ?)
       ON DUPLICATE KEY UPDATE tenant_id = tenant_id`,
      [row.tenantId, row.account, row.source, row.addedAt],
    )
    const [stored] = await this.run<WatchedDbRow>(
      `SELECT * FROM ${this.s}.watched_accounts WHERE tenant_id = ? AND account = ?`,
      [row.tenantId, row.account],
    )
    return toWatched(stored!)
  }

  async removeWatchedAccount(tenantId: string, account: string): Promise<boolean> {
    const [existing] = await this.run<{ source: string }>(
      `SELECT source FROM ${this.s}.watched_accounts WHERE tenant_id = ? AND account = ?`,
      [tenantId, account],
    )
    if (existing === undefined) return false
    const result = await this.exec(
      `DELETE FROM ${this.s}.watched_accounts WHERE tenant_id = ? AND account = ?`,
      [tenantId, account],
    )
    if (result.affectedRows > 0 && existing.source === 'discovered') {
      await this.exec(
        `INSERT INTO ${this.s}.ignored_discovered_accounts (tenant_id, account, removed_at) VALUES (?, ?, ?)
         ON DUPLICATE KEY UPDATE removed_at = VALUES(removed_at)`,
        [tenantId, account, this.now()],
      )
    }
    return result.affectedRows > 0
  }

  async addDiscoveryRule(n: NewDiscoveryRule): Promise<DiscoveryRule> {
    assertValidNewDiscoveryRule(n)
    const now = this.now()
    const [existing] = await this.run<DiscoveryRuleDbRow>(
      `SELECT * FROM ${this.s}.discovery_rules WHERE tenant_id = ? AND sponsor = ?`,
      [n.tenantId, n.sponsor],
    )
    if (existing !== undefined) {
      await this.exec(
        `UPDATE ${this.s}.discovery_rules SET max_accounts = ?, updated_at = ? WHERE tenant_id = ? AND sponsor = ?`,
        [n.maxAccounts ?? Number(existing.max_accounts), now, n.tenantId, n.sponsor],
      )
    } else {
      await this.exec(
        `INSERT INTO ${this.s}.discovery_rules (id, tenant_id, sponsor, max_accounts, created_at, updated_at)
         VALUES (?, ?, ?, ?, ?, ?)`,
        [this.ids(), n.tenantId, n.sponsor, n.maxAccounts ?? 1_000, now, now],
      )
    }
    const [stored] = await this.run<DiscoveryRuleDbRow>(
      `SELECT * FROM ${this.s}.discovery_rules WHERE tenant_id = ? AND sponsor = ?`,
      [n.tenantId, n.sponsor],
    )
    return toDiscoveryRule(stored!)
  }

  async removeDiscoveryRule(tenantId: string, sponsor: string): Promise<boolean> {
    const result = await this.exec(
      `DELETE FROM ${this.s}.discovery_rules WHERE tenant_id = ? AND sponsor = ?`,
      [tenantId, sponsor],
    )
    return result.affectedRows > 0
  }

  async recordDiscoveryRun(
    tenantId: string,
    sponsor: string,
    result: { readonly at: Date; readonly count: number; readonly error: string | null },
  ): Promise<DiscoveryRule | null> {
    const res = await this.exec(
      `UPDATE ${this.s}.discovery_rules
          SET last_run_at = ?, last_count = ?, last_error = ?, updated_at = ?
        WHERE tenant_id = ? AND sponsor = ?`,
      [result.at, result.count, result.error, this.now(), tenantId, sponsor],
    )
    if (res.affectedRows === 0) return null
    const [row] = await this.run<DiscoveryRuleDbRow>(
      `SELECT * FROM ${this.s}.discovery_rules WHERE tenant_id = ? AND sponsor = ?`,
      [tenantId, sponsor],
    )
    return row === undefined ? null : toDiscoveryRule(row)
  }

  async setWalletLimit(n: NewWalletLimit): Promise<WalletLimit> {
    assertValidNewWalletLimit(n)
    const now = this.now()
    await this.exec(
      `INSERT INTO ${this.s}.wallet_limits (id, tenant_id, account, asset, min_decimals, min_amount, max_decimals, max_amount, created_at, updated_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
       ON DUPLICATE KEY UPDATE
         min_decimals = VALUES(min_decimals),
         min_amount = VALUES(min_amount),
         max_decimals = VALUES(max_decimals),
         max_amount = VALUES(max_amount),
         updated_at = VALUES(updated_at)`,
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
    const [row] = await this.run<WalletLimitDbRow>(
      `SELECT * FROM ${this.s}.wallet_limits WHERE tenant_id = ? AND account = ? AND asset = ?`,
      [n.tenantId, n.account, n.asset],
    )
    return toWalletLimit(row!)
  }

  async removeWalletLimit(tenantId: string, account: string, assetId: AssetId): Promise<boolean> {
    const result = await this.exec(
      `DELETE FROM ${this.s}.wallet_limits WHERE tenant_id = ? AND account = ? AND asset = ?`,
      [tenantId, account, assetId],
    )
    return result.affectedRows > 0
  }

  async recordSyncState(state: SyncStateRow): Promise<void> {
    await this.run(
       `INSERT INTO ${this.s}.sync_state (tenant_id, network, source, account, \`cursor\`, last_attempt_at, last_success_at, caught_up, last_error, last_error_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON DUPLICATE KEY UPDATE
          \`cursor\` = VALUES(\`cursor\`), last_attempt_at = VALUES(last_attempt_at), last_success_at = VALUES(last_success_at),
         caught_up = VALUES(caught_up), last_error = VALUES(last_error), last_error_at = VALUES(last_error_at)`,
      [
        state.tenantId,
        state.network,
        state.source,
        state.account,
        state.cursor,
        state.lastAttemptAt,
        state.lastSuccessAt,
        state.caughtUp ? 1 : 0,
        state.lastError,
        state.lastErrorAt,
      ],
    )
  }

  async recordDeliveryAttempt(attempt: NewDeliveryAttempt): Promise<DeliveryAttempt> {
    const id = this.ids()
    await this.run(
      `INSERT INTO ${this.s}.webhook_delivery_attempts
         (id, tenant_id, consumer, event_id, event_seq, attempt_at, http_status, error, duration_ms, outcome)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      [id, attempt.tenantId, attempt.consumer, attempt.eventId, attempt.eventSeq, attempt.at, attempt.httpStatus, attempt.error, attempt.durationMs, attempt.outcome],
    )
    const [boundary] = await this.run<{ seq: string }>(
      `SELECT seq FROM ${this.s}.webhook_delivery_attempts
        WHERE tenant_id = ? AND consumer = ? ORDER BY seq DESC LIMIT 1 OFFSET ?`,
      [attempt.tenantId, attempt.consumer, DELIVERY_ATTEMPT_LIMIT - 1],
    )
    const cutoff = new Date(attempt.at.getTime() - DELIVERY_ATTEMPT_TTL_MS)
    if (boundary === undefined) {
      await this.exec(
        `DELETE FROM ${this.s}.webhook_delivery_attempts WHERE tenant_id = ? AND consumer = ? AND attempt_at < ?`,
        [attempt.tenantId, attempt.consumer, cutoff],
      )
    } else {
      await this.exec(
        `DELETE FROM ${this.s}.webhook_delivery_attempts
          WHERE tenant_id = ? AND consumer = ? AND (seq < ? OR attempt_at < ?)`,
        [attempt.tenantId, attempt.consumer, boundary.seq, cutoff],
      )
    }
    const [row] = await this.run<DeliveryAttemptRow>(
      `SELECT * FROM ${this.s}.webhook_delivery_attempts WHERE id = ?`, [id],
    )
    return toDeliveryAttempt(row!)
  }

  async setWebhookRetryState(tenantId: string, consumer: string, state: WebhookRetryState): Promise<void> {
    await this.run(
      `INSERT INTO ${this.s}.webhook_retry_states (tenant_id, consumer, consecutive_failures, next_attempt_at, last_failure_reason)
       VALUES (?, ?, ?, ?, ?)
       ON DUPLICATE KEY UPDATE
         consecutive_failures = VALUES(consecutive_failures),
         next_attempt_at = VALUES(next_attempt_at),
         last_failure_reason = VALUES(last_failure_reason)`,
      [tenantId, consumer, state.consecutiveFailures, state.nextAttemptAt, state.lastFailureReason ?? null],
    )
  }

  async clearWebhookRetryState(tenantId: string, consumer: string): Promise<void> {
    await this.run(`DELETE FROM ${this.s}.webhook_retry_states WHERE tenant_id = ? AND consumer = ?`, [tenantId, consumer])
  }

  async parkEvent(tenantId: string, consumer: string, eventSeq: number, reason: string): Promise<ParkedEvent> {
    const id = this.ids()
    await this.run(
      `INSERT INTO ${this.s}.webhook_parked_events (id, tenant_id, consumer, event_seq, parked_at, parked_reason, refusal_count)
       VALUES (?, ?, ?, ?, ?, ?, 1)`,
      [id, tenantId, consumer, eventSeq, this.now(), reason],
    )
    const [row] = await this.run<ParkedEventRow>(`SELECT * FROM ${this.s}.webhook_parked_events WHERE id = ?`, [id])
    return toParkedEvent(row!)
  }

  async unparkEvent(tenantId: string, consumer: string, eventSeq: number): Promise<void> {
    await this.run(
      `DELETE FROM ${this.s}.webhook_parked_events WHERE tenant_id = ? AND consumer = ? AND event_seq = ?`,
      [tenantId, consumer, eventSeq],
    )
  }

  async clearParkedEventsBeforeSeq(tenantId: string, consumer: string, seq: number): Promise<void> {
    await this.run(
      `DELETE FROM ${this.s}.webhook_parked_events WHERE tenant_id = ? AND consumer = ? AND event_seq < ?`,
      [tenantId, consumer, seq],
    )
  }

  async setIdempotencyKey(key: IdempotencyKey): Promise<void> {
    await this.run(
      `INSERT INTO ${this.s}.idempotency_keys (id, tenant_id, fingerprint, status_code, response_body, created_at, expires_at)
       VALUES (?, ?, ?, ?, ?, ?, ?)
       ON DUPLICATE KEY UPDATE
         id = VALUES(id), status_code = VALUES(status_code), response_body = VALUES(response_body),
         created_at = VALUES(created_at), expires_at = VALUES(expires_at)`,
      [key.id, key.tenantId, key.fingerprint, key.statusCode, key.responseBody, key.createdAt, key.expiresAt],
    )
  }

  async pruneIdempotencyKeys(before: Date): Promise<number> {
    const result = await this.exec(`DELETE FROM ${this.s}.idempotency_keys WHERE expires_at <= ?`, [before])
    return result.affectedRows
  }

  async rewindConsumer(input: RewindInput): Promise<Rewind | null> {
    const key = eventCursorKey(input.tenantId, input.consumer)
    const current = await this.getCursor(key)
    if ((current === null ? 0 : Number(current)) !== input.expectedSeq) return null
    await this.setCursor(key, String(input.toSeq))
    const id = this.ids()
    await this.run(
      `INSERT INTO ${this.s}.webhook_rewinds (id, tenant_id, consumer, from_seq, to_seq, actor, at)
       VALUES (?, ?, ?, ?, ?, ?, ?)`,
      [id, input.tenantId, input.consumer, input.expectedSeq, input.toSeq, input.actor, input.at],
    )
    const [row] = await this.run<RewindRow>(`SELECT * FROM ${this.s}.webhook_rewinds WHERE id = ?`, [id])
    return toRewind(row!)
  }

  async pruneEventsBefore(tenantId: string, olderThan: Date): Promise<PruneEventsResult> {
    if (!Number.isFinite(olderThan.getTime())) throw new Error('olderThan must be a valid date')
    await this.lockTenant(`nostro:events:${this.s}:${tenantId}`)
    const [bounds] = await this.run<{ prefix_through: string | number | null; consumer_through: string | number | null }>(
      `SELECT
         COALESCE(
           (SELECT MIN(seq) - 1 FROM ${this.s}.events WHERE tenant_id = ? AND created_at > ?),
           (SELECT MAX(seq) FROM ${this.s}.events WHERE tenant_id = ?),
           0
         ) AS prefix_through,
         (SELECT MIN(CAST(value AS UNSIGNED)) FROM ${this.s}.cursors
           WHERE tenant_id = ? AND network = 'nostro' AND source = 'outbox') AS consumer_through`,
      [tenantId, olderThan, tenantId, tenantId],
    )
    const prefixThrough = Number(bounds?.prefix_through ?? 0)
    const safeThrough = Math.min(prefixThrough, bounds?.consumer_through == null ? prefixThrough : Number(bounds.consumer_through))
    let removed: ResultSetHeader
    let last: { seq: string | number } | undefined
    await this.run("SET @nostro_event_prune = 'on'")
    try {
      const rows = await this.run<{ seq: string | number }>(
        `SELECT COALESCE(MAX(seq), 0) AS seq FROM ${this.s}.events
          WHERE tenant_id = ? AND seq <= ? AND created_at <= ?`,
        [tenantId, safeThrough, olderThan],
      )
      last = rows[0]
      removed = await this.exec(
        `DELETE FROM ${this.s}.events WHERE tenant_id = ? AND seq <= ? AND created_at <= ?`,
        [tenantId, safeThrough, olderThan],
      )
    } finally {
      await this.run("SET @nostro_event_prune = 'off'").catch(() => undefined)
    }
    const lastRemoved = Number(last?.seq ?? 0)
    if (lastRemoved > 0) {
      await this.run(
        `INSERT INTO ${this.s}.event_prune_state (tenant_id, pruned_through) VALUES (?, ?)
         ON DUPLICATE KEY UPDATE pruned_through = GREATEST(pruned_through, VALUES(pruned_through))`,
        [tenantId, lastRemoved],
      )
    }
    return { deleted: removed.affectedRows, prunedThrough: Math.max(await this.getEventsPrunedThrough(tenantId), lastRemoved) }
  }

  async insertEntity(n: NewEntity): Promise<Entity> {
    assertValidNewEntity(n)
    if (await this.getEntity(n.tenantId, n.id) !== null) {
      throw new ConstraintError('entity_duplicate', `entity ${n.id} already exists in this tenant`)
    }
    const record: Entity = Object.freeze({ ...n, createdAt: this.now() })
    try {
      await this.run(
        `INSERT INTO ${this.s}.entities (id, tenant_id, name, created_at) VALUES (?, ?, ?, ?)`,
        [record.id, record.tenantId, record.name, record.createdAt],
      )
    } catch (err) {
      if (errorInfo(err).errno === 1062) {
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
       VALUES (?, ?, ?, ?, ?)
       ON DUPLICATE KEY UPDATE entity_id = VALUES(entity_id), created_at = VALUES(created_at)`,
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
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
        [record.id, record.tenantId, record.network, record.txHash, movementA, movementB, sameEntity ? 1 : 0, record.createdAt],
      )
    } catch (err) {
      const info = errorInfo(err)
      if (info.errno === 1062 || info.message.includes('already part of another internal transfer')) {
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
      `SELECT 1 FROM ${this.s}.movements WHERE tenant_id = ? AND network = ? AND account = ? LIMIT 1`,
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
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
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
    await this.exec(`INSERT IGNORE INTO ${this.s}.networks (label, passphrase, pinned_at) VALUES (?, ?, ?)`, [pin.label, pin.passphrase, new Date()])
  }

  async insertMovementSourceRecords(records: readonly MovementSourceRecord[]): Promise<void> {
    for(const r of records){
      const movement=await this.getMovement(r.tenantId,r.movementId)
      if(movement===null||movement.network!==r.network) throw new Error('source record movement is missing or outside its tenant/network')
      await this.exec(`INSERT INTO ${this.s}.source_records(tenant_id,network,kind,horizon_id,digest,record_key,json,first_seen_at)
        VALUES(?,?,?,?,?,?,CAST(? AS JSON),?) ON DUPLICATE KEY UPDATE id=LAST_INSERT_ID(id)`,
      [r.tenantId,r.network,r.kind,r.id,r.digest,sourceRecordKey(r.tenantId,r.network,r.kind,r.id,r.digest),JSON.stringify(r.json),r.firstSeenAt])
      const [row]=await this.run<{id:string}>(`SELECT id FROM ${this.s}.source_records WHERE record_key=?`,
        [sourceRecordKey(r.tenantId,r.network,r.kind,r.id,r.digest)])
      await this.exec(`INSERT IGNORE INTO ${this.s}.movement_source_records(tenant_id,movement_id,source_record_id) VALUES(?,?,?)`,[r.tenantId,r.movementId,row!.id])
    }
  }

  async insertMovements(batch: readonly NewMovement[]): Promise<InsertMovementsResult> {
    batch.forEach(assertValidNewMovement)
    if (batch.length === 0) return { inserted: [], duplicates: [], conflicts: [] }

    const unique: { ordinal: number; movement: NewMovement; id: string }[] = []
    const seen = new Set<string>()

    // Batch-resolve account->entity assignments for all distinct (tenantId, network, account) tuples
    const accountKey = (tenantId: string, network: string, account: string) => `${tenantId}\0${network}\0${account}`
    const accountTuples = new Map<string, [string, string, string]>()
    for (const m of batch) {
      if (m.entityId == null) {
        const k = accountKey(m.tenantId, m.network, m.account)
        if (!accountTuples.has(k)) accountTuples.set(k, [m.tenantId, m.network, m.account])
      }
    }
    const assignmentByAccount = new Map<string, string>()
    if (accountTuples.size > 0) {
      const tupleList = [...accountTuples.values()]
      for (let i = 0; i < tupleList.length; i += MAX_MYSQL_BATCH_ROWS) {
        const chunk = tupleList.slice(i, i + MAX_MYSQL_BATCH_ROWS)
        const tuples = tupleIn(chunk)
        const rows = await this.run<{ tenant_id: string; network: string; account: string; entity_id: string }>(
          `SELECT tenant_id, network, account, entity_id FROM ${this.s}.account_entities
            WHERE (tenant_id, network, account) IN (${tuples.sql})`,
          tuples.params,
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
    const entityChecks = new Map<string, [string, string]>()
    for (let i = 0; i < batch.length; i++) {
      const entityId = entityIds[i]!
      if (entityId !== null) {
        const k = entityKey(batch[i]!.tenantId, entityId)
        if (!entityChecks.has(k)) entityChecks.set(k, [batch[i]!.tenantId, entityId])
      }
    }
    if (entityChecks.size > 0) {
      const foundEntities = new Set<string>()
      const checkList = [...entityChecks.values()]
      for (let i = 0; i < checkList.length; i += MAX_MYSQL_BATCH_ROWS) {
        const chunk = checkList.slice(i, i + MAX_MYSQL_BATCH_ROWS)
        const tuples = tupleIn(chunk)
        const rows = await this.run<{ tenant_id: string; id: string }>(
          `SELECT tenant_id, id FROM ${this.s}.entities WHERE (tenant_id, id) IN (${tuples.sql})`,
          tuples.params,
        )
        for (const r of rows) foundEntities.add(entityKey(r.tenant_id, r.id))
      }
      for (const [k, pair] of entityChecks) {
        if (!foundEntities.has(k)) {
          throw new ConstraintError('entity_unknown', `entity ${pair[1]} does not exist in this tenant`)
        }
      }
    }
    const inputRows = batch.map((movement, ordinal) => {
      const key = JSON.stringify([movement.tenantId, movement.network, movement.source, movement.externalId])
      const [memoType, memoValue, memoText] = memoColumns(movement.memo)
      const [originMemoType, originMemoValue, originMemoText] = memoColumns(movement.origin?.memo ?? null)
      const id = this.ids()
      const row = [
        id,
        movement.tenantId,
        movement.network,
        movement.source,
        movement.externalId,
        movement.revision ?? 1,
        movement.account,
        entityIds[ordinal] ?? null,
        movement.direction,
        movement.kind,
        movement.amount.asset,
        movement.amount.decimals,
        movement.amount.raw.toString(),
        movement.counterAmount?.asset ?? null,
        movement.counterAmount?.decimals ?? null,
        movement.counterAmount?.raw.toString() ?? null,
        movement.counterparty ?? null,
        movement.muxedId == null ? null : movement.muxedId.toString(),
        memoType,
        memoValue,
        memoText,
        movement.origin?.balanceId ?? null,
        movement.origin?.creator ?? null,
        originMemoType,
        originMemoValue,
        originMemoText,
        movement.origin?.txHash ?? null,
        movement.origin?.ledger ?? null,
        movement.ledger,
        movement.txHash ?? null,
        movement.operationId ?? null,
        movement.occurredAt,
        movement.enrichment ?? 'complete',
        'pending',
        null,
        this.now(),
      ]
      if (!seen.has(key)) {
        seen.add(key)
        unique.push({ ordinal, movement, id })
      }
      return { key, row, ordinal }
    })

    const uniqueOrdinals = new Set(unique.map(({ ordinal }) => ordinal))
    const uniqueRows = inputRows.filter(({ ordinal }) => uniqueOrdinals.has(ordinal)).map(({ row }) => row)
    for (const chunk of chunkMysqlRows(uniqueRows)) {
      const insert = valuesSql(chunk)
      await this.run(
        `INSERT INTO ${this.s}.movements (
           id, tenant_id, network, source, external_id, revision, account, entity_id, direction, kind,
           asset, decimals, amount, counter_asset, counter_decimals, counter_amount, counterparty, muxed_id, memo_type, memo_value, memo_text,
           origin_balance_id, origin_creator, origin_memo_type, origin_memo_value, origin_memo_text,
           origin_tx_hash, origin_ledger,
           ledger, tx_hash, operation_id, occurred_at, enrichment, disposition, ignored_reason, created_at
         ) VALUES ${insert.sql}
         ON DUPLICATE KEY UPDATE id = id`,
        insert.params,
      )
    }

    const keys = unique.map(({ movement }) => [movement.tenantId, movement.network, movement.source, movement.externalId])
    const existingRows: MovementRow[] = []
    for (let i = 0; i < keys.length; i += MAX_MYSQL_BATCH_ROWS) {
      const chunk = keys.slice(i, i + MAX_MYSQL_BATCH_ROWS)
      if (chunk.length === 0) continue
      const tuples = tupleIn(chunk)
      existingRows.push(...await this.run<MovementRow>(
        `SELECT * FROM ${this.s}.movements
          WHERE (tenant_id, network, source, external_id) IN (${tuples.sql})`,
        tuples.params,
      ))
    }
    const keyOf = (value: Pick<NewMovement, 'tenantId' | 'network' | 'source' | 'externalId'>) =>
      JSON.stringify([value.tenantId, value.network, value.source, value.externalId])
    const storedByKey = new Map(existingRows.map((row) => [keyOf({
      tenantId: row.tenant_id,
      network: row.network,
      source: row.source,
      externalId: row.external_id,
    }), toMovement(row)]))
    const insertedKeys = new Set(unique.filter(({ id }) => existingRows.some((row) => row.id === id)).map(({ movement }) => keyOf(movement)))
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
    const at = this.now()
    await this.run(
      `INSERT INTO ${this.s}.token_registrations
         (network, asset, canonical_asset, contract_id, decimals, symbol, name, created_at, updated_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
       ON DUPLICATE KEY UPDATE
         contract_id = COALESCE(VALUES(contract_id), contract_id),
         symbol = COALESCE(VALUES(symbol), symbol),
         name = COALESCE(VALUES(name), name),
         updated_at = VALUES(updated_at)`,
      [n.network, n.asset, n.canonicalAsset ?? null, n.contractId ?? null, n.decimals, n.symbol ?? null, n.name ?? null, at, at],
    )
    const [row] = await this.run<TokenRegistrationRow>(
      `SELECT * FROM ${this.s}.token_registrations WHERE network = ? AND asset = ?`,
      [n.network, n.asset],
    )
    return toTokenRegistration(row!)
  }

  async upsertClaimableBalance(
    n: NewClaimableBalance,
    options?: { readonly announce?: boolean },
  ): Promise<ClaimableUpsertResult> {
    assertValidNewClaimableBalance(n)
    const at = this.now()
    const existing = await this.getClaimableBalance(n.tenantId, n.network, n.balanceId)
    if (existing !== null && existing.status !== 'waiting') {
      return { record: existing, announced: false }
    }
    const [memoType, memoValue, memoText] = memoColumns(n.memo)
    const conditionsJson = n.conditions === undefined || n.conditions === null ? null : JSON.stringify(n.conditions)
    if (existing === null) {
      const id = this.ids()
      await this.run(
        `INSERT INTO ${this.s}.claimable_balances
           (id, tenant_id, network, account, balance_id, asset, decimals, amount, creator,
            memo_type, memo_value, memo_text, tx_hash, ledger, claimable_from, claimable_until,
            conditions, status, created_at, updated_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        [
          id, n.tenantId, n.network, n.account, n.balanceId, n.amount.asset, n.amount.decimals,
          n.amount.raw.toString(), n.creator ?? null, memoType, memoValue, memoText,
          n.txHash ?? null, n.ledger ?? null, n.claimableFrom ?? null, n.claimableUntil ?? null,
          conditionsJson, n.status ?? 'waiting', at, at,
        ],
      )
      const [row] = await this.run<ClaimableBalanceRow>(
        `SELECT * FROM ${this.s}.claimable_balances WHERE id = ?`,
        [id],
      )
      const record = toClaimableBalance(row!)
      const announced = options?.announce === true && record.status === 'waiting'
      if (announced) await this.emit(claimableBalanceWaiting(record))
      return { record, announced }
    }
    await this.run(
      `UPDATE ${this.s}.claimable_balances SET
         amount = ?, decimals = ?, creator = COALESCE(?, creator),
         memo_type = ?, memo_value = ?, memo_text = ?, tx_hash = COALESCE(?, tx_hash),
         ledger = COALESCE(?, ledger), claimable_from = ?, claimable_until = ?,
         conditions = ?, updated_at = ?
       WHERE tenant_id = ? AND network = ? AND balance_id = ?`,
      [
        n.amount.raw.toString(), n.amount.decimals, n.creator ?? null, memoType, memoValue, memoText,
        n.txHash ?? null, n.ledger ?? null, n.claimableFrom ?? null, n.claimableUntil ?? null,
        conditionsJson, at, n.tenantId, n.network, n.balanceId,
      ],
    )
    const [row] = await this.run<ClaimableBalanceRow>(
      `SELECT * FROM ${this.s}.claimable_balances WHERE tenant_id = ? AND network = ? AND balance_id = ?`,
      [n.tenantId, n.network, n.balanceId],
    )
    return { record: toClaimableBalance(row!), announced: false }
  }

  async setClaimableBalanceStatus(
    tenantId: string,
    network: string,
    balanceId: string,
    status: ClaimableStatus,
  ): Promise<ClaimableBalance> {
    const result = await this.exec(
      `UPDATE ${this.s}.claimable_balances SET status = ?, updated_at = ?
       WHERE tenant_id = ? AND network = ? AND balance_id = ?`,
      [status, this.now(), tenantId, network, balanceId],
    )
    if (result.affectedRows === 0) throw new NotFoundError('claimable_balance', balanceId)
    const [row] = await this.run<ClaimableBalanceRow>(
      `SELECT * FROM ${this.s}.claimable_balances WHERE tenant_id = ? AND network = ? AND balance_id = ?`,
      [tenantId, network, balanceId],
    )
    return toClaimableBalance(row!)
  }

  async recordMovementConfirmation(n: NewMovementConfirmation): Promise<MovementConfirmation> {
    assertValidConfirmationStatus(n.status)
    if (await this.getMovement(n.tenantId, n.movementId) === null) {
      throw new NotFoundError('movement', n.movementId)
    }
    const at = n.checkedAt ?? this.now()
    const evidenceJson = n.evidence === undefined || n.evidence === null ? null : JSON.stringify(n.evidence)
    await this.run(
      `INSERT INTO ${this.s}.movement_confirmations
         (tenant_id, movement_id, status, horizon, checked_at, first_attempt_at, attempts, evidence)
       VALUES (?, ?, ?, ?, ?, ?, 1, ?)
       ON DUPLICATE KEY UPDATE
         status = VALUES(status),
         horizon = VALUES(horizon),
         checked_at = VALUES(checked_at),
         attempts = attempts + 1,
         evidence = VALUES(evidence)`,
      [n.tenantId, n.movementId, n.status, n.horizon, at, at, evidenceJson],
    )
    const [row] = await this.run<MovementConfirmationRow>(
      `SELECT * FROM ${this.s}.movement_confirmations WHERE tenant_id = ? AND movement_id = ?`,
      [n.tenantId, n.movementId],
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
    checkDisposition(m, allocations, exceptions, disposition, reason, refundCoverage(m, await this.listRefundLinks({ tenantId, movementIds: [m.id] })))
    await this.run(
      `UPDATE ${this.s}.movements SET disposition = ?, ignored_reason = ?
        WHERE tenant_id = ? AND id = ?`,
      [disposition, disposition === 'ignored' ? reason! : null, tenantId, movementId],
    )
    const [row] = await this.run<MovementRow>(`SELECT * FROM ${this.s}.movements WHERE id = ?`, [movementId])
    const next = toMovement(row!)
    if (m.disposition !== disposition) await this.emit(movementDecided(next, m.disposition, allocations))
    return next
  }

  async insertSchedule(n: NewSchedule): Promise<Schedule> {
    const [memoType, memoValue, memoText] = memoColumns(n.memo ?? null)
    const now = this.now()
    const id = this.ids()
    await this.run(
      `INSERT INTO ${this.s}.schedules (
         id, tenant_id, reference_pattern, account, direction, asset, decimals, amount,
         memo_type, memo_value, memo_text, payers, cadence, start_at, end_at, ended_at, created_at, updated_at, due_after_days, expires_after_days
       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      [id, n.tenantId, n.referencePattern, n.account, n.direction ?? 'credit', n.amount.asset, n.amount.decimals, n.amount.raw.toString(), memoType, memoValue, memoText, JSON.stringify(n.payers ?? []), JSON.stringify(n.cadence), n.startAt, n.endAt ?? null, null, now, now, n.dueAfterDays ?? 0, n.expiresAfterDays ?? null],
    )
    const [row] = await this.run<ScheduleRow>(`SELECT * FROM ${this.s}.schedules WHERE id = ?`, [id])
    return toSchedule(row!)
  }

  async advanceSchedule(tenantId: string, id: string, through: Date): Promise<boolean> {
    const [row] = await this.run<ScheduleRow>(
      `SELECT * FROM ${this.s}.schedules WHERE tenant_id = ? AND id = ? FOR UPDATE`, [tenantId, id],
    )
    if (!row || row.ended_at || (row.generated_through && row.generated_through >= through)) return false
    await this.run(`UPDATE ${this.s}.schedules SET generated_through = ? WHERE tenant_id = ? AND id = ?`,
      [through, tenantId, id])
    return true
  }

  async endSchedule(tenantId: string, id: string, endedAt: Date): Promise<Schedule> {
    const result = await this.exec(
      `UPDATE ${this.s}.schedules SET ended_at = ?, updated_at = ? WHERE tenant_id = ? AND id = ?`,
      [endedAt, this.now(), tenantId, id],
    )
    if (result.affectedRows === 0) throw new NotFoundError('expectation', id)
    const [row] = await this.run<ScheduleRow>(`SELECT * FROM ${this.s}.schedules WHERE tenant_id = ? AND id = ?`, [tenantId, id])
    return toSchedule(row!)
  }

  async recordDecision(n: NewDecisionSnapshot): Promise<DecisionRecord> {
    await this.run(
      `INSERT INTO ${this.s}.decisions (tenant_id, movement_id, decided_at, snapshot)
       VALUES (?, ?, ?, ?)
       ON DUPLICATE KEY UPDATE decided_at = VALUES(decided_at), snapshot = VALUES(snapshot)`,
      [n.tenantId, n.movementId, n.decidedAt, JSON.stringify(n.snapshot)],
    )
    const [row] = await this.run<DecisionRow>(
      `SELECT * FROM ${this.s}.decisions WHERE tenant_id = ? AND movement_id = ?`,
      [n.tenantId, n.movementId],
    )
    return toDecisionRecord(row!)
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

    const existingRefs = new Set<string>()
    for (let i = 0; i < batch.length; i += MAX_MYSQL_BATCH_ROWS) {
      const chunk = batch.slice(i, i + MAX_MYSQL_BATCH_ROWS).map((n) => [n.tenantId, n.reference])
      const tuples = tupleIn(chunk)
      const rows = await this.run<{ tenant_id: string; reference: string }>(
        `SELECT tenant_id, reference FROM ${this.s}.expectations WHERE (tenant_id, reference) IN (${tuples.sql})`,
        tuples.params,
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
      const sortedAccounts = [...muxedAccounts.values()].sort((a, b) =>
        `${a.tenantId}\0${a.account}`.localeCompare(`${b.tenantId}\0${b.account}`),
      )
      for (const a of sortedAccounts) {
        await this.lockTenant(`nostro:muxed:${this.s}:${a.tenantId}:${a.account}`)
      }
      if (batch.some((n) => n.muxedId === 'issue')) {
        const tuples = tupleIn(sortedAccounts.map((a) => [a.tenantId, a.account]))
        const rows = await this.run<{ tenant_id: string; account: string; max: string | null }>(
          `SELECT tenant_id, account, CAST(MAX(muxed_id) AS CHAR) AS max
             FROM ${this.s}.expectations
            WHERE (tenant_id, account) IN (${tuples.sql}) AND muxed_id IS NOT NULL
            GROUP BY tenant_id, account`,
          tuples.params,
        )
        for (const r of rows) {
          maxMuxedByAccount.set(`${r.tenant_id}\0${r.account}`, r.max == null ? 0n : BigInt(r.max))
        }
      }
      const explicitMuxed = batch
        .filter((n) => typeof n.muxedId === 'bigint')
        .map((n) => [n.tenantId, n.account, (n.muxedId as bigint).toString()])
      if (explicitMuxed.length > 0) {
        const tuples = tupleIn(explicitMuxed)
        const rows = await this.run<{ tenant_id: string; account: string; muxed_id: string }>(
          `SELECT tenant_id, account, CAST(muxed_id AS CHAR) AS muxed_id
             FROM ${this.s}.expectations
            WHERE (tenant_id, account, muxed_id) IN (${tuples.sql})`,
          tuples.params,
        )
        for (const r of rows) usedMuxed.add(`${r.tenant_id}\0${r.account}\0${r.muxed_id}`)
      }
    }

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
      const sortedBuckets = [...fpBuckets.values()].sort((a, b) =>
        `${a.tenantId}\0${a.account}\0${a.asset}`.localeCompare(`${b.tenantId}\0${b.account}\0${b.asset}`),
      )
      for (const b of sortedBuckets) {
        await this.lockTenant(`nostro:fingerprint:${this.s}:${b.tenantId}:${b.account}:${b.asset}`)
      }
      const tuples = tupleIn(sortedBuckets.map((b) => [b.tenantId, b.account, b.asset]))
      // Open and part-paid invoices hold their suffix, and their amount (or what is left of it)
      // must not be reachable by a new fingerprinted amount (#186).
      const rows = await this.run<{ tenant_id: string; account: string; asset: string; fingerprint_suffix: string | null; decimals: number; outstanding: string }>(
        `SELECT e.tenant_id, e.account, e.asset, CAST(e.fingerprint_suffix AS CHAR) AS fingerprint_suffix, e.decimals,
                CAST(e.amount - CASE WHEN e.status = 'partially_paid'
                   THEN COALESCE((SELECT SUM(a.amount) FROM ${this.s}.allocations a
                                   WHERE a.tenant_id = e.tenant_id AND a.expectation_id = e.id), 0)
                   ELSE 0 END AS CHAR) AS outstanding
           FROM ${this.s}.expectations e
          WHERE (e.tenant_id, e.account, e.asset) IN (${tuples.sql})
            AND e.status IN ('open', 'partially_paid')`,
        tuples.params,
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
        amounts.push({ decimals: Number(r.decimals), raw: BigInt(String(r.outstanding).split('.')[0]!) })
      }
    }

    const now = this.now()
    const ids: string[] = []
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
      const id = this.ids()
      ids.push(id)
      return [
        id,
        n.tenantId,
        n.reference,
        n.account,
        n.direction ?? 'credit',
        storedAmount.asset,
        storedAmount.decimals,
        storedAmount.raw.toString(),
        muxedId == null ? null : muxedId.toString(),
        memoType,
        memoValue,
        memoText,
        JSON.stringify([...(n.payers ?? [])]),
        n.dueAt ?? null,
        n.expiresAt ?? null,
        'open',
        JSON.stringify(n.metadata ?? {}),
        n.scheduleId ?? null,
        n.schedulePeriod ?? null,
        fingerprintSuffix == null ? null : fingerprintSuffix.toString(),
        now,
        now,
      ] as const
    })

    for (const chunk of chunkMysqlRows(rowsToInsert)) {
      const insert = valuesSql(chunk)
      try {
        await this.run(
          `INSERT INTO ${this.s}.expectations (
             id, tenant_id, reference, account, direction, asset, decimals, amount, muxed_id,
             memo_type, memo_value, memo_text, payers, due_at, expires_at, status, metadata, schedule_id, schedule_period,
             fingerprint_suffix, created_at, updated_at
           ) VALUES ${insert.sql}`,
          insert.params,
        )
      } catch (err) {
        if (isUniqueViolation(err, 'expectations_fingerprint')) {
          throw new ConstraintError('expectation_fingerprint_unique', 'that amount suffix is already used on this account and asset')
        }
        throw err
      }
    }

    const indexRows: [string, string, string][] = []
    for (let i = 0; i < batch.length; i++) {
      const n = batch[i]!
      const id = ids[i]!
      for (const normalized of expectationReferenceKeys(n.reference, n.memo)) {
        indexRows.push([n.tenantId, normalized, id])
      }
    }
    for (const chunk of chunkMysqlRows(indexRows)) {
      const insert = valuesSql(chunk)
      await this.run(
        `INSERT IGNORE INTO ${this.s}.expectation_reference_index (tenant_id, normalized, expectation_id)
         VALUES ${insert.sql}`,
        insert.params,
      )
    }

    const createdRows: ExpectationRow[] = []
    for (let i = 0; i < ids.length; i += MAX_MYSQL_BATCH_ROWS) {
      const chunk = ids.slice(i, i + MAX_MYSQL_BATCH_ROWS)
      createdRows.push(...await this.run<ExpectationRow>(
        `SELECT * FROM ${this.s}.expectations WHERE id IN (?) ORDER BY seq`,
        [chunk],
      ))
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
    await this.run(
      `UPDATE ${this.s}.expectations SET status = 'cancelled', cancel_reason = ?, updated_at = ?
        WHERE tenant_id = ? AND id = ?`,
      [reason, this.now(), tenantId, id],
    )
    const [row] = await this.run<ExpectationRow>(`SELECT * FROM ${this.s}.expectations WHERE id = ?`, [id])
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
      await this.lockTenant(`nostro:muxed:${this.s}:${tenantId}:${e.account}`)
      const rows = await this.run<{ id: string }>(`SELECT id FROM ${this.s}.expectations WHERE tenant_id = ? AND account = ? AND muxed_id = ? AND id <> ?`, [tenantId, e.account, changes.muxedId.toString(), id])
      muxedIdTaken = rows.length > 0
    }
    const next = amendExpectationRecord(e, allocations, changes, reason, this.now(), muxedIdTaken)
    const [memoType, memoValue, memoText] = memoColumns(next.memo)
    try {
      await this.run(
        `UPDATE ${this.s}.expectations
            SET amount = ?, decimals = ?, asset = ?, muxed_id = ?, memo_type = ?, memo_value = ?, memo_text = ?,
                payers = ?, due_at = ?, expires_at = ?, status = ?, metadata = ?, fingerprint_suffix = ?, updated_at = ?
          WHERE tenant_id = ? AND id = ?`,
        [
          next.amount.raw.toString(),
          next.amount.decimals,
          next.amount.asset,
          next.muxedId == null ? null : next.muxedId.toString(),
          memoType,
          memoValue,
          memoText,
          JSON.stringify([...next.payers]),
          next.dueAt,
          next.expiresAt,
          next.status,
          JSON.stringify({ ...next.metadata }),
          next.fingerprintSuffix == null ? null : next.fingerprintSuffix.toString(),
          next.updatedAt,
          tenantId,
          id,
        ],
      )
    } catch (err) {
      if (isUniqueViolation(err, 'expectations_fingerprint')) {
        throw new ConstraintError('expectation_fingerprint_unique', 'that amount suffix is already used on this account and asset')
      }
      throw err
    }
    const [row] = await this.run<ExpectationRow>(`SELECT * FROM ${this.s}.expectations WHERE id = ?`, [id])
    const saved = toExpectation(row!)
    await this.run(`DELETE FROM ${this.s}.expectation_reference_index WHERE expectation_id = ?`, [e.id])
    for (const normalized of expectationReferenceKeys(saved.reference, saved.memo)) {
      await this.run(
        `INSERT IGNORE INTO ${this.s}.expectation_reference_index (tenant_id, normalized, expectation_id)
         VALUES (?, ?, ?)`,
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
    await this.run(`UPDATE ${this.s}.allocations SET reversed_at = ?, reversal_reason = ? WHERE tenant_id = ? AND id = ? AND reversed_at IS NULL`, [now, reason, tenantId, id])
    const remaining = await this.listAllocations({ tenantId, expectationId: e.id })
    const status = remaining.length ? 'partially_paid' : 'open'
    await this.run(`UPDATE ${this.s}.expectations SET status = ?, updated_at = ? WHERE tenant_id = ? AND id = ?`, [status, now, tenantId, e.id])
    const reversed = { ...allocation, reversedAt: now, reversalReason: reason }
    await this.emit(allocationReversed(reversed, { ...e, status, updatedAt: now }, movement))
    return reversed
  }

  async allocate(n: NewAllocation): Promise<Allocation> {
    assertValidNewAllocation(n)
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
    const id = this.ids()
    await this.run(
      `INSERT INTO ${this.s}.allocations (
         id, tenant_id, movement_id, expectation_id, asset, decimals, amount, strategy, score, decision, created_at
       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      [id, n.tenantId, m.id, e.id, n.amount.asset, n.amount.decimals, n.amount.raw.toString(), n.strategy, n.score ?? null, n.decision == null ? null : JSON.stringify(n.decision), now],
    )
    await this.run(
      `UPDATE ${this.s}.expectations SET status = ?, updated_at = ? WHERE id = ?`,
      [status, now, e.id],
    )
    const [row] = await this.run<AllocationRow>(`SELECT * FROM ${this.s}.allocations WHERE id = ?`, [id])
    const allocation = toAllocation(row!)
    if (status !== e.status) {
      const [updated] = await this.run<ExpectationRow>(`SELECT * FROM ${this.s}.expectations WHERE id = ?`, [e.id])
      await this.emit(expectationChanged(toExpectation(updated!), allocation))
    }
    await closeExpiry(this, e, status)
    return allocation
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
        `SELECT id FROM ${this.s}.expectations WHERE tenant_id = ? AND id IN (?)`,
        [n.tenantId, expectationIds],
      )
      const found = new Set(rows.map((row) => row.id))
      const missing = expectationIds.find((id) => !found.has(id))
      if (missing !== undefined) throw new NotFoundError('expectation', missing)
    }
    const exceptionIds = [...new Set(n.lines.flatMap((line) => line.exceptionId == null ? [] : [line.exceptionId]))]
    if (exceptionIds.length > 0) {
      const rows = await this.run<{ id: string }>(
        `SELECT id FROM ${this.s}.exceptions WHERE tenant_id = ? AND id IN (?)`,
        [n.tenantId, exceptionIds],
      )
      const found = new Set(rows.map((row) => row.id))
      const missing = exceptionIds.find((id) => !found.has(id))
      if (missing !== undefined) throw new NotFoundError('exception', missing)
    }
    const entryId = this.ids()
    await this.run(
      `INSERT INTO ${this.s}.journal_entries (
         id, tenant_id, movement_id, expectation_id, posting_no, kind, effective_at, posted_at, description, reverses_entry_id
       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      [
        entryId,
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
      n.lines.map(async (line, index) => [
        entryId,
        n.tenantId,
        index + 1,
        line.account,
        line.entityId ?? movement?.entityId ?? null,
        line.role,
        line.side,
        line.amount.asset,
        line.amount.decimals,
        line.amount.raw.toString(),
        line.expectationId ?? null,
        line.exceptionId ?? null,
        JSON.stringify(await this.dimensionsFor(n.tenantId, line)),
      ]),
    )
    const linesInsert = valuesSql(lineRows)
    await this.run(
      `INSERT INTO ${this.s}.journal_lines (
         entry_id, tenant_id, line_no, account, entity_id, role, side, asset, decimals, amount, expectation_id, exception_id, dimensions
        ) VALUES ${linesInsert.sql}`,
      linesInsert.params,
    )
    const [entry] = await this.run<JournalEntryRow>(`SELECT * FROM ${this.s}.journal_entries WHERE id = ?`, [entryId])
    const lines = await this.run<JournalLineRow>(
      `SELECT * FROM ${this.s}.journal_lines WHERE entry_id = ? ORDER BY line_no`, [entryId],
    )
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
    const id = this.ids()
    await this.run(
      `INSERT INTO ${this.s}.exceptions (
         id, tenant_id, code, status, movement_id, expectation_id, account, asset, decimals, amount,
         detail, evidence, opened_at
       ) VALUES (?, ?, ?, 'open', ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      [
        id,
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
    const [row] = await this.run<ExceptionRow>(`SELECT * FROM ${this.s}.exceptions WHERE id = ?`, [id])
    const record = toException(row!)
    await this.emit(exceptionChanged(record))
    return record
  }

  async resolveException(tenantId: string, id: string, resolution: Resolution): Promise<ExceptionRecord> {
    const [current] = await this.run<ExceptionRow>(
      `SELECT * FROM ${this.s}.exceptions WHERE tenant_id = ? AND id = ? FOR UPDATE`,
      [tenantId, id],
    )
    if (current === undefined) throw new NotFoundError('exception', id)
    checkResolution(toException(current), resolution)
    await this.run(
      `UPDATE ${this.s}.exceptions SET status = ?, resolved_at = ?, resolution_note = ?
        WHERE tenant_id = ? AND id = ?`,
      [resolution.status, this.now(), resolution.note, tenantId, id],
    )
    const [row] = await this.run<ExceptionRow>(`SELECT * FROM ${this.s}.exceptions WHERE id = ?`, [id])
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
      if (existing.creditMovementId !== creditMovementId) throw new ConstraintError('refund_invalid', 'refund already linked to another credit')
      return existing
    }
    const parts = await refundParts(this, tenantId, creditMovementId, refundMovementId)
    const id = this.ids()
    await this.run(
      `INSERT INTO ${this.s}.refund_links (id, tenant_id, credit_movement_id, refund_movement_id, asset, decimals, amount, residual_amount, created_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      [id, tenantId, creditMovementId, refundMovementId, parts.amount.asset, parts.amount.decimals, parts.amount.raw.toString(), parts.residualAmount.raw.toString(), this.now()],
    )
    const [row] = await this.run<Record<string, unknown>>(`SELECT * FROM ${this.s}.refund_links WHERE id = ?`, [id])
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
         ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
         ON DUPLICATE KEY UPDATE movement_id = movement_id`,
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

export class MysqlStore extends MysqlReader implements MigratableStore, LoadableStore, TenantAdminStore {
  private readonly pool: Pool
  private readonly ownsPool: boolean
  private readonly database: string
  private readonly ids: () => string
  private readonly now: () => Date
  private versionChecked = false

  constructor(options: MysqlStoreOptions) {
    if (options.pool === undefined && options.connectionString === undefined) {
      throw new Error('MysqlStore needs a pool or a connectionString.')
    }
    const parsed = options.connectionString === undefined ? undefined : parseConnectionString(options.connectionString)
    const database = options.database ?? parsed?.database ?? 'nostro'
    const schema = quoteSchema(database)
    const pool = options.pool ?? mysql.createPool(parsed!.config as Parameters<typeof mysql.createPool>[0])
    super(
      schema,
      async (sql, params) => {
        const [result] = await pool.query(sql, params === undefined ? undefined : [...params])
        return Array.isArray(result) ? result as never : []
      },
      async (sql, params) => {
        const [result] = await pool.query(sql, params === undefined ? undefined : [...params])
        return result as ResultSetHeader
      },
    )
    this.pool = pool
    this.ownsPool = options.pool === undefined
    this.database = database
    this.ids = options.ids ?? randomUUID
    this.now = options.now ?? (() => new Date())
  }




  async exportGetMark(tenantId: string, destination: string): Promise<string | null> {
    const [row] = await this.run<{ last_seq: string | number | null }>(
      `SELECT last_seq FROM ${this.s}.export_batches WHERE tenant_id = ? AND destination = ? ORDER BY number DESC LIMIT 1`,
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
    const now = this.now()
    // The primary key on (tenant, destination, number) is the compare-and-set.
    const result = await this.exec(
      `INSERT IGNORE INTO ${this.s}.export_batches
         (tenant_id, destination, number, format, first_seq, last_seq, entity_id, line_count, totals, checksum, created_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      [batch.tenantId, batch.destination, batch.number, batch.format, batch.firstSeq, batch.lastSeq,
        batch.entityId, batch.lineCount, JSON.stringify(batch.totals), batch.checksum, now],
    )
    if (result.affectedRows === 0) return null
    const { tenantId: _tenant, ...rest } = batch
    return { ...rest, totals: { ...batch.totals }, createdAt: now }
  }

  async exportListBatches(tenantId: string, destination?: string): Promise<readonly ExportBatch[]> {
    const rows = await this.run<{ destination: string; number: number; format: string; first_seq: number | string; last_seq: number | string; entity_id: string | null; line_count: number; totals: string; checksum: string; created_at: Date }>(
      `SELECT * FROM ${this.s}.export_batches WHERE tenant_id = ?${destination === undefined ? '' : ' AND destination = ?'} ORDER BY destination, number`,
      destination === undefined ? [tenantId] : [tenantId, destination],
    )
    return rows.map((r) => ({
      destination: r.destination, number: Number(r.number), format: r.format, firstSeq: Number(r.first_seq),
      lastSeq: Number(r.last_seq), entityId: r.entity_id, lineCount: Number(r.line_count),
      totals: JSON.parse(r.totals) as Record<string, string>, checksum: r.checksum, createdAt: new Date(r.created_at),
    }))
  }

  async postAccrualExpectation(expectationId: string, tenantId: string, direction: Direction, amount: Money, reference: string): Promise<void> {
    await this.transaction((tx) => tx.postAccrualExpectation(expectationId, tenantId, direction, amount, reference))
  }

  private async backfillReferenceIndex(conn: PoolConnection): Promise<void> {
    const [rows] = await conn.query<RowDataPacket[]>(
      `SELECT id, tenant_id, reference, memo_type, memo_text FROM ${this.s}.expectations`,
    )
    const insert = `INSERT IGNORE INTO ${this.s}.expectation_reference_index (tenant_id, normalized, expectation_id)
                    VALUES (?, ?, ?)`
    for (const row of rows) {
      const memo: Memo | null =
        row.memo_type === 'text'
          ? {
              type: 'text',
              value: (row.memo_text as Buffer | null)?.toString('utf8') ?? '',
            }
          : null
      for (const normalized of expectationReferenceKeys(row.reference as string, memo)) {
        await conn.query(insert, [row.tenant_id, normalized, row.id])
      }
    }
  }

  private async assertSupported(conn: PoolConnection): Promise<void> {
    const [rows] = await conn.query<RowDataPacket[]>('SELECT VERSION() AS version')
    const version = String(rows[0]?.version ?? '')
    if (/mariadb/i.test(version)) {
      throw new Error(`MySQL 8.0.16+ is required; MariaDB (${version}) is not supported.`)
    }
    const match = /^(\d+)\.(\d+)\.(\d+)/.exec(version)
    const parts = match === null ? [0, 0, 0] : [Number(match[1]), Number(match[2]), Number(match[3])]
    const [major, minor, patch] = parts
    if (major === undefined || minor === undefined || patch === undefined ||
        major < 8 || (major === 8 && (minor < 0 || (minor === 0 && patch < 16)))) {
      throw new Error(`MySQL 8.0.16+ is required; found ${version || 'an unknown version'}.`)
    }
  }

  async migrate(): Promise<void> {
    const conn = await this.pool.getConnection()
    const lock = `nostro:migrate:${this.database}`
    let locked = false
    try {
      await this.assertSupported(conn)
      const [lockRows] = await conn.query<RowDataPacket[]>('SELECT GET_LOCK(?, 60) AS acquired', [lock])
      if (Number(lockRows[0]?.acquired) !== 1) throw new Error(`Could not acquire the migration lock for ${this.database}.`)
      locked = true
      await conn.query(`CREATE DATABASE IF NOT EXISTS ${this.s} CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin`)
      await conn.query(`USE ${this.s}`)
      await conn.query(
        `CREATE TABLE IF NOT EXISTS ${this.s}.migrations (
           version    INT NOT NULL PRIMARY KEY,
           checksum   VARCHAR(64),
           applied_at ${TIME} NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
         )${ENGINE}`,
      )
      const [colRows] = await conn.query<RowDataPacket[]>(
        `SELECT COUNT(*) AS n FROM information_schema.COLUMNS
          WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'migrations' AND COLUMN_NAME = 'checksum'`,
        [this.database],
      )
      if (Number(colRows[0]?.n ?? 0) === 0) {
        await conn.query(`ALTER TABLE ${this.s}.migrations ADD COLUMN checksum VARCHAR(64)`)
      }
      const [applied] = await conn.query<RowDataPacket[]>(
        `SELECT version, checksum FROM ${this.s}.migrations ORDER BY version`,
      )
      for (const row of applied) {
        const v = Number(row.version)
        if (v > MIGRATIONS.length) {
          throw new SchemaVersionError(v, MIGRATIONS.length)
        }
        const checksum = row.checksum as string | null
        if (checksum === null) {
          await conn.query(`UPDATE ${this.s}.migrations SET checksum = ? WHERE version = ?`, [
            MIGRATION_CHECKSUMS[v - 1]!,
            v,
          ])
        } else if (!isAcceptedMigrationChecksum(v, checksum)) {
          throw new SchemaChecksumError(v, MIGRATION_CHECKSUMS[v - 1] ?? 'unknown', checksum)
        }
      }
      const version = applied.length === 0 ? 0 : Number(applied[applied.length - 1]!.version)
      for (let v = version + 1; v <= MIGRATIONS.length; v++) {
        for (const statement of MIGRATIONS[v - 1]!(this.s)) await conn.query(statement)
        await conn.query(`INSERT INTO ${this.s}.migrations (version, checksum) VALUES (?, ?)`, [
          v,
          MIGRATION_CHECKSUMS[v - 1]!,
        ])
      }
      if (version < 5) await this.backfillReferenceIndex(conn)
      this.versionChecked = true
    } finally {
      if (locked) await conn.query('SELECT RELEASE_LOCK(?)', [lock]).catch(() => undefined)
      conn.release()
    }
  }

  async schemaVersion(): Promise<SchemaVersion> {
    const latest = MIGRATIONS.length
    const [tables] = await this.run<{ n: number }>(
      `SELECT COUNT(*) AS n FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'migrations'`,
      [this.database],
    )
    if (Number(tables?.n ?? 0) === 0) return { current: 0, latest }
    const [row] = await this.run<{ version: number }>(
      `SELECT COALESCE(MAX(version), 0) AS version FROM ${this.s}.migrations`,
    )
    return { current: Number(row?.version ?? 0), latest }
  }

  async checkSchema(): Promise<SchemaCheckResult> {
    const conn = await this.pool.getConnection()
    const tempDb = `__nostro_check_${randomUUID().replaceAll('-', '').slice(0, 12)}`
    const tempQuoted = quoteSchema(tempDb)
    try {
      const actual = await introspectMysqlSchema(conn, this.database, MIGRATIONS.length)
      await conn.query(`CREATE DATABASE ${tempQuoted} CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin`)
      try {
        await conn.query(`USE ${tempQuoted}`)
        await conn.query(
          `CREATE TABLE ${tempQuoted}.migrations (
             version    INT NOT NULL PRIMARY KEY,
             checksum   VARCHAR(64),
             applied_at ${TIME} NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
           )${ENGINE}`,
        )
        for (let v = 1; v <= MIGRATIONS.length; v++) {
          for (const statement of MIGRATIONS[v - 1]!(tempQuoted)) await conn.query(statement)
          await conn.query(`INSERT INTO ${tempQuoted}.migrations (version, checksum) VALUES (?, ?)`, [
            v,
            MIGRATION_CHECKSUMS[v - 1]!,
          ])
        }
        const expected = await introspectMysqlSchema(conn, tempDb, MIGRATIONS.length)
        return compareSchemaManifest(expected, actual)
      } finally {
        await conn.query(`USE ${this.s}`).catch(() => undefined)
        await conn.query(`DROP DATABASE IF EXISTS ${tempQuoted}`).catch(() => undefined)
      }
    } finally {
      conn.release()
    }
  }

  async transaction<T>(fn: (tx: StoreTx) => Promise<T>): Promise<T> {
    for (let attempt = 0; ; attempt++) {
      try {
        return await this.transactionOnce(fn)
      } catch (error) {
        if (!isDeadlock(error) || attempt >= 3) throw error
        await new Promise<void>((resolve) => setTimeout(resolve, 10 * (2 ** attempt) + Math.floor(Math.random() * 10)))
      }
    }
  }

  private async transactionOnce<T>(fn: (tx: StoreTx) => Promise<T>): Promise<T> {
    if (!this.versionChecked) {
      const { current, latest } = await this.schemaVersion()
      if (current > latest) {
        throw new SchemaVersionError(current, latest)
      }
      if (current === latest) {
        this.versionChecked = true
      }
    }
    const conn = await this.pool.getConnection()
    const tx = new MysqlTx(this.s, conn, this.ids, this.now)
    let broken: Error | undefined
    try {
      await conn.query('SET TRANSACTION ISOLATION LEVEL READ COMMITTED')
      await conn.query('START TRANSACTION')
      const result = await fn(tx)
      tx.close()
      await conn.query('COMMIT')
      return result
    } catch (err) {
      tx.close()
      await conn.query('ROLLBACK').catch((rollbackError: unknown) => {
        broken = rollbackError instanceof Error ? rollbackError : new Error(String(rollbackError))
      })
      throw err
    } finally {
      tx.close()
      if (broken === undefined) conn.release()
      else conn.destroy()
    }
  }

  async loadRecords(
    tenantId: string,
    records: AsyncIterable<DumpRecord> | Iterable<DumpRecord>,
  ): Promise<Record<string, number>> {
    return this.transaction(async (tx) => {
      const exec = <R = RowDataPacket>(sql: string, params?: readonly unknown[]): Promise<R[]> =>
        (tx as unknown as { run: <T>(s: string, p?: readonly unknown[]) => Promise<T[]> }).run<R>(sql, params)

      for (const tbl of ['movements', 'expectations', 'exceptions', 'events', 'journal_entries', 'entities', 'watched_accounts', 'cursors']) {
        const hit = await exec(`SELECT 1 FROM ${this.s}.${tbl} WHERE tenant_id = ? LIMIT 1`, [tenantId])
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
            await exec(`INSERT INTO ${this.s}.entities (id, tenant_id, name, created_at) VALUES (?, ?, ?, ?)`, [
              rec.data.id, tenantId, rec.data.name, rec.data.createdAt,
            ])
            break
          case 'account_entity':
            await exec(`INSERT INTO ${this.s}.account_entities (tenant_id, network, account, entity_id, created_at) VALUES (?, ?, ?, ?, ?)`, [
              tenantId, rec.data.network, rec.data.account, rec.data.entityId, rec.data.createdAt,
            ])
            break
          case 'account_opening':
            await exec(`INSERT INTO ${this.s}.account_openings (id, tenant_id, network, account, ledger, occurred_at, balances_json, note, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`, [
              rec.data.id, tenantId, rec.data.network, rec.data.account, rec.data.ledger, rec.data.occurredAt, JSON.stringify(rec.data.balances.map(storedOpeningBalance)), rec.data.note, rec.data.createdAt,
            ])
            break
          case 'watched_account':
            await exec(`INSERT INTO ${this.s}.watched_accounts (tenant_id, account, source, added_at) VALUES (?, ?, ?, ?)`, [
              tenantId, rec.data.account, rec.data.source, rec.data.addedAt,
            ])
            break
          case 'sync_state':
            await exec(`INSERT INTO ${this.s}.sync_state (tenant_id, network, source, account, \`cursor\`, last_attempt_at, last_success_at, caught_up, last_error, last_error_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, [
              tenantId, rec.data.network, rec.data.source, rec.data.account, rec.data.cursor, rec.data.lastAttemptAt, rec.data.lastSuccessAt, rec.data.caughtUp ? 1 : 0, rec.data.lastError, rec.data.lastErrorAt,
            ])
            break
          case 'schedule': {
            const [mt, mv, mb] = memoColumns(rec.data.memo)
            await exec(`INSERT INTO ${this.s}.schedules (id, tenant_id, reference_pattern, account, direction, asset, decimals, amount, memo_type, memo_value, memo_text, payers, cadence, start_at, end_at, ended_at, created_at, updated_at, due_after_days, expires_after_days, generated_through) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, [
              rec.data.id, tenantId, rec.data.referencePattern, rec.data.account, rec.data.direction, rec.data.amount.asset, rec.data.amount.decimals, rec.data.amount.raw.toString(), mt, mv, mb, JSON.stringify(rec.data.payers), JSON.stringify(rec.data.cadence), rec.data.startAt, rec.data.endAt, rec.data.endedAt, rec.data.createdAt, rec.data.updatedAt, rec.data.dueAfterDays, rec.data.expiresAfterDays, rec.data.generatedThrough,
            ])
            break
          }
          case 'expectation': {
            const [mt, mv, mb] = memoColumns(rec.data.memo)
            await exec(`INSERT INTO ${this.s}.expectations (id, tenant_id, reference, account, direction, asset, decimals, amount, muxed_id, memo_type, memo_value, memo_text, payers, due_at, expires_at, status, cancel_reason, metadata, fingerprint_suffix, created_at, updated_at, schedule_id, schedule_period) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, [
              rec.data.id, tenantId, rec.data.reference, rec.data.account, rec.data.direction, rec.data.amount.asset, rec.data.amount.decimals, rec.data.amount.raw.toString(), rec.data.muxedId == null ? null : rec.data.muxedId.toString(), mt, mv, mb, JSON.stringify(rec.data.payers), rec.data.dueAt, rec.data.expiresAt, rec.data.status, rec.data.cancelReason, JSON.stringify(rec.data.metadata), rec.data.fingerprintSuffix == null ? null : rec.data.fingerprintSuffix.toString(), rec.data.createdAt, rec.data.updatedAt, rec.data.scheduleId ?? null, rec.data.schedulePeriod ?? null,
            ])
            for (const normalized of expectationReferenceKeys(rec.data.reference, rec.data.memo)) {
              await exec(`INSERT IGNORE INTO ${this.s}.expectation_reference_index (tenant_id, normalized, expectation_id) VALUES (?, ?, ?)`, [
                tenantId, normalized, rec.data.id,
              ])
            }
            break
          }
          case 'movement': {
            const [mt, mv, mb] = memoColumns(rec.data.memo)
            await exec(`INSERT INTO ${this.s}.movements (id, tenant_id, network, source, external_id, revision, account, entity_id, direction, kind, asset, decimals, amount, counter_asset, counter_decimals, counter_amount, counterparty, muxed_id, memo_type, memo_value, memo_text, ledger, tx_hash, operation_id, occurred_at, enrichment, disposition, ignored_reason, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, [
              rec.data.id, tenantId, rec.data.network, rec.data.source, rec.data.externalId, rec.data.revision, rec.data.account, rec.data.entityId, rec.data.direction, rec.data.kind, rec.data.amount.asset, rec.data.amount.decimals, rec.data.amount.raw.toString(), rec.data.counterAmount?.asset ?? null, rec.data.counterAmount?.decimals ?? null, rec.data.counterAmount?.raw.toString() ?? null, rec.data.counterparty, rec.data.muxedId == null ? null : rec.data.muxedId.toString(), mt, mv, mb, rec.data.ledger, rec.data.txHash, rec.data.operationId, rec.data.occurredAt, rec.data.enrichment, rec.data.disposition, rec.data.ignoredReason, rec.data.createdAt,
            ])
            break
          }
          case 'allocation':
            await exec(`INSERT INTO ${this.s}.allocations (id, tenant_id, movement_id, expectation_id, asset, decimals, amount, strategy, score, decision, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, [
              rec.data.id, tenantId, rec.data.movementId, rec.data.expectationId, rec.data.amount.asset, rec.data.amount.decimals, rec.data.amount.raw.toString(), rec.data.strategy, rec.data.score, rec.data.decision == null ? null : JSON.stringify(rec.data.decision), rec.data.createdAt,
            ])
            break
          case 'exception':
            await exec(`INSERT INTO ${this.s}.exceptions (id, tenant_id, code, status, movement_id, expectation_id, account, asset, decimals, amount, detail, evidence, opened_at, resolved_at, resolution_note) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, [
              rec.data.id, tenantId, rec.data.code, rec.data.status, rec.data.movementId, rec.data.expectationId, rec.data.account, rec.data.amount?.asset ?? null, rec.data.amount?.decimals ?? null, rec.data.amount?.raw.toString() ?? null, rec.data.detail, JSON.stringify(rec.data.evidence), rec.data.openedAt, rec.data.resolvedAt, rec.data.resolutionNote,
            ])
            break
          case 'decision':
            await exec(`INSERT INTO ${this.s}.decisions (tenant_id, movement_id, decided_at, snapshot) VALUES (?, ?, ?, ?)`, [
              tenantId, rec.data.movementId, rec.data.decidedAt, JSON.stringify(rec.data.snapshot),
            ])
            break
          case 'internal_transfer_link':
            await exec(`INSERT INTO ${this.s}.internal_transfer_links (id, tenant_id, network, tx_hash, movement_a, movement_b, same_entity, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, [
              rec.data.id, tenantId, rec.data.network, rec.data.txHash, rec.data.movementIds[0], rec.data.movementIds[1], rec.data.sameEntity ? 1 : 0, rec.data.createdAt,
            ])
            break
          case 'movement_source_record':
            await tx.insertMovementSourceRecords([{ ...rec.data, tenantId }])
            break
          case 'refund_link':
            await exec(`INSERT INTO ${this.s}.refund_links (id, tenant_id, credit_movement_id, refund_movement_id, asset, decimals, amount, residual_amount, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`, [
              rec.data.id, tenantId, rec.data.creditMovementId, rec.data.refundMovementId, rec.data.amount.asset, rec.data.amount.decimals, rec.data.amount.raw.toString(), rec.data.residualAmount.raw.toString(), rec.data.createdAt,
            ])
            break
          case 'movement_valuation':
            await exec(`INSERT INTO ${this.s}.movement_valuations (tenant_id, movement_id, reporting_asset, price_n, price_d, price_source, price_timestamp, decimals, value, valued_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, [
              tenantId, rec.data.movementId, rec.data.reportingAsset, rec.data.priceNumerator.toString(), rec.data.priceDenominator.toString(), rec.data.priceSource, rec.data.priceTimestamp, rec.data.value.decimals, rec.data.value.raw.toString(), rec.data.valuedAt,
            ])
            break
          case 'journal_period':
            await exec(`INSERT INTO ${this.s}.journal_period_actions (tenant_id, action, closed_through, note, reason, created_at) VALUES (?, 'close', ?, ?, NULL, ?)`, [
              tenantId, rec.data.through, rec.data.note, rec.data.closedAt,
            ])
            break
          case 'journal_entry': {
            await exec(`INSERT INTO ${this.s}.journal_entries (id, tenant_id, movement_id, expectation_id, reverses_entry_id, posting_no, kind, effective_at, posted_at, description) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, [
              rec.data.id, tenantId, rec.data.movementId, rec.data.expectationId ?? null, rec.data.reversesEntryId ?? null, rec.data.postingNo, rec.data.kind, rec.data.effectiveAt, rec.data.postedAt, rec.data.description,
            ])
            const seqRowsJ = await exec(`SELECT seq FROM ${this.s}.journal_entries WHERE id = ?`, [rec.data.id])
            journalSeqMap.set(rec.data.seq, Number(((seqRowsJ[0] as unknown) as { seq: number }).seq))
            for (let idx = 0; idx < rec.data.lines.length; idx++) {
              const line = rec.data.lines[idx]!
              await exec(`INSERT INTO ${this.s}.journal_lines (entry_id, line_no, tenant_id, account, entity_id, role, side, asset, decimals, amount, expectation_id, exception_id, dimensions) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, [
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
            await exec(`INSERT INTO ${this.s}.accrual_modes (tenant_id, active) VALUES (?, ?) ON DUPLICATE KEY UPDATE active = VALUES(active)`, [
              tenantId, rec.data.enabled ? 1 : 0,
            ])
            break
          case 'event': {
            await exec(`INSERT INTO ${this.s}.events (id, tenant_id, type, subject_id, payload, created_at) VALUES (?, ?, ?, ?, ?, ?)`, [
              rec.data.id, tenantId, rec.data.type, rec.data.subjectId, JSON.stringify(rec.data.payload), rec.data.createdAt,
            ])
            const seqRowsE = await exec(`SELECT seq FROM ${this.s}.events WHERE id = ?`, [rec.data.id])
            eventSeqMap.set(rec.data.seq, Number(((seqRowsE[0] as unknown) as { seq: number }).seq))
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
            await exec(`INSERT INTO ${this.s}.webhook_retry_states (tenant_id, consumer, consecutive_failures, next_attempt_at, last_failure_reason) VALUES (?, ?, ?, ?, ?)`, [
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
        await exec(`INSERT INTO ${this.s}.event_prune_state (tenant_id, pruned_through) VALUES (?, ?) ON DUPLICATE KEY UPDATE pruned_through = VALUES(pruned_through)`, [
          tenantId, mapEventSeq(deferredPruneThrough),
        ])
      }
      for (const c of deferredCursors) {
        const val = isOutboxCursor(c) ? String(mapEventSeq(Number(c.value))) : c.value
        await exec(`INSERT INTO ${this.s}.cursors (tenant_id, network, source, account, value) VALUES (?, ?, ?, ?, ?) ON DUPLICATE KEY UPDATE value = VALUES(value)`, [
          tenantId, c.network, c.source, c.account, val,
        ])
      }
      for (const a of oldestFirst(deferredAttempts)) {
        await exec(`INSERT INTO ${this.s}.webhook_delivery_attempts (id, tenant_id, consumer, event_id, event_seq, attempt_at, http_status, error, duration_ms, outcome) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, [
          a.id, tenantId, a.consumer, a.eventId, mapEventSeq(a.eventSeq), a.at, a.httpStatus, a.error, a.durationMs, a.outcome,
        ])
      }
      for (const r of oldestFirst(deferredRewinds)) {
        await exec(`INSERT INTO ${this.s}.webhook_rewinds (id, tenant_id, consumer, from_seq, to_seq, actor, at) VALUES (?, ?, ?, ?, ?, ?, ?)`, [
          r.id, tenantId, r.consumer, mapEventSeq(r.fromSeq), mapEventSeq(r.toSeq), r.actor, r.at,
        ])
      }
      for (const p of deferredParked) {
        await exec(`INSERT INTO ${this.s}.webhook_parked_events (id, tenant_id, consumer, event_seq, parked_at, parked_reason, refusal_count) VALUES (?, ?, ?, ?, ?, ?, ?)`, [
          p.id, tenantId, p.consumer, mapEventSeq(p.eventSeq), p.parkedAt, p.parkedReason, p.refusalCount,
        ])
      }
      for (const b of deferredBatches) {
        await exec(`INSERT INTO ${this.s}.export_batches (tenant_id, destination, number, format, first_seq, last_seq, entity_id, line_count, totals, checksum, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, [
          tenantId, b.destination, b.number, b.format, journalSeqMap.get(b.firstSeq) ?? b.firstSeq, journalSeqMap.get(b.lastSeq) ?? b.lastSeq, b.entityId, b.lineCount, JSON.stringify(b.totals), b.checksum, b.createdAt,
        ])
      }

      await verifyLoadedMovements(tx, tenantId)
      return counts
    })
  }

  async listTenants(): Promise<TenantSummary[]> {
    const s = this.s
    const rows = await this.run<{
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
        SELECT tenant_id, COUNT(*) AS movements, 0 AS journal_entries, 0 AS open_exceptions, MIN(created_at) AS first_at, MAX(created_at) AS last_at FROM ${s}.movements GROUP BY tenant_id
        UNION ALL SELECT tenant_id, 0, COUNT(*), 0, MIN(posted_at), MAX(posted_at) FROM ${s}.journal_entries GROUP BY tenant_id
        UNION ALL SELECT tenant_id, 0, 0, SUM(CASE WHEN status = 'open' THEN 1 ELSE 0 END), MIN(opened_at), MAX(COALESCE(resolved_at, opened_at)) FROM ${s}.exceptions GROUP BY tenant_id
        UNION ALL SELECT tenant_id, 0, 0, 0, MIN(created_at), MAX(updated_at) FROM ${s}.expectations GROUP BY tenant_id
        UNION ALL SELECT tenant_id, 0, 0, 0, MIN(created_at), MAX(created_at) FROM ${s}.allocations GROUP BY tenant_id
        UNION ALL SELECT tenant_id, 0, 0, 0, MIN(decided_at), MAX(decided_at) FROM ${s}.decisions GROUP BY tenant_id
        UNION ALL SELECT tenant_id, 0, 0, 0, MIN(created_at), MAX(created_at) FROM ${s}.events GROUP BY tenant_id
        UNION ALL SELECT tenant_id, 0, 0, 0, MIN(created_at), MAX(updated_at) FROM ${s}.schedules GROUP BY tenant_id
        UNION ALL SELECT tenant_id, 0, 0, 0, MIN(created_at), MAX(created_at) FROM ${s}.journal_period_actions GROUP BY tenant_id
        UNION ALL SELECT tenant_id, 0, 0, 0, MIN(created_at), MAX(created_at) FROM ${s}.refund_links GROUP BY tenant_id
        UNION ALL SELECT tenant_id, 0, 0, 0, MIN(created_at), MAX(created_at) FROM ${s}.internal_transfer_links GROUP BY tenant_id
        UNION ALL SELECT tenant_id, 0, 0, 0, MIN(valued_at), MAX(valued_at) FROM ${s}.movement_valuations GROUP BY tenant_id
        UNION ALL SELECT tenant_id, 0, 0, 0, MIN(created_at), MAX(created_at) FROM ${s}.account_openings GROUP BY tenant_id
        UNION ALL SELECT tenant_id, 0, 0, 0, MIN(created_at), MAX(created_at) FROM ${s}.entities GROUP BY tenant_id
        UNION ALL SELECT tenant_id, 0, 0, 0, MIN(created_at), MAX(created_at) FROM ${s}.account_entities GROUP BY tenant_id
        UNION ALL SELECT tenant_id, 0, 0, 0, MIN(created_at), MAX(created_at) FROM ${s}.api_keys GROUP BY tenant_id
        UNION ALL SELECT tenant_id, 0, 0, 0, MIN(added_at), MAX(added_at) FROM ${s}.watched_accounts GROUP BY tenant_id
        UNION ALL SELECT tenant_id, 0, 0, 0, MIN(last_attempt_at), MAX(last_attempt_at) FROM ${s}.sync_state GROUP BY tenant_id
        UNION ALL SELECT tenant_id, 0, 0, 0, MIN(attempt_at), MAX(attempt_at) FROM ${s}.webhook_delivery_attempts GROUP BY tenant_id
        UNION ALL SELECT tenant_id, 0, 0, 0, MIN(at), MAX(at) FROM ${s}.webhook_rewinds GROUP BY tenant_id
        UNION ALL SELECT tenant_id, 0, 0, 0, MIN(created_at), MAX(created_at) FROM ${s}.export_batches GROUP BY tenant_id
        UNION ALL SELECT tenant_id, 0, 0, 0, MIN(last_exported_at), MAX(last_exported_at) FROM ${s}.exports GROUP BY tenant_id
        UNION ALL SELECT DISTINCT tenant_id, 0, 0, 0, NULL, NULL FROM ${s}.cursors
        UNION ALL SELECT DISTINCT tenant_id, 0, 0, 0, NULL, NULL FROM ${s}.expectation_reference_index
        UNION ALL SELECT DISTINCT tenant_id, 0, 0, 0, NULL, NULL FROM ${s}.accrual_modes
        UNION ALL SELECT DISTINCT tenant_id, 0, 0, 0, NULL, NULL FROM ${s}.event_prune_state
      ) t
      GROUP BY tenant_id
      ORDER BY tenant_id
    `)
    const toDateOrNull = (v: Date | string | null): Date | null => (v === null ? null : v instanceof Date ? v : new Date(v))
    return rows.map((r) => ({
      tenantId: String(r.tenant_id),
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
    const conn = await this.pool.getConnection()
    let broken: Error | undefined
    try {
      await conn.query('SET TRANSACTION ISOLATION LEVEL READ COMMITTED')
      await conn.query('START TRANSACTION')
      if (!dryRun) {
        const lockKeys = [
          `nostro:events:${this.s}:${tenantId}`,
          `nostro:journal-period:${this.s}:${tenantId}`,
        ]
        for (const k of lockKeys) {
          await conn.query(`INSERT IGNORE INTO ${this.s}.event_locks (lock_key) VALUES (?)`, [k])
          await conn.query(`SELECT lock_key FROM ${this.s}.event_locks WHERE lock_key = ? FOR UPDATE`, [k])
        }
      }

      const [watchedRows] = await conn.query<RowDataPacket[]>(
        `SELECT account FROM ${this.s}.watched_accounts WHERE tenant_id = ? ORDER BY account`,
        [tenantId],
      )
      const [activeKeyRows] = await conn.query<RowDataPacket[]>(
        `SELECT id, label FROM ${this.s}.api_keys WHERE tenant_id = ? AND revoked_at IS NULL ORDER BY id`,
        [tenantId],
      )
      const blockers = {
        watchedAccounts: watchedRows.map((r) => String(r.account)),
        activeApiKeys: activeKeyRows.map((r) => ({ id: String(r.id), label: String(r.label) })),
      }

      const counts: Record<string, number> = {}
      if (dryRun) {
        for (const table of TENANT_DELETE_ORDER) {
          const [rows] = await conn.query<RowDataPacket[]>(
            `SELECT COUNT(*) AS n FROM ${this.s}.${table} WHERE tenant_id = ?`,
            [tenantId],
          )
          counts[table] = Number(rows[0]!.n)
        }
        await conn.query('COMMIT')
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

      await conn.query('SET @nostro_tenant_removal = ?', [tenantId])
      try {
        for (const table of TENANT_DELETE_ORDER) {
          const [res] = await conn.query<ResultSetHeader>(
            `DELETE FROM ${this.s}.${table} WHERE tenant_id = ?`,
            [tenantId],
          )
          counts[table] = res.affectedRows
        }
      } finally {
        await conn.query('SET @nostro_tenant_removal = NULL').catch(() => undefined)
      }

      const id = this.ids()
      const removedAt = this.now()
      await conn.query(
        `INSERT INTO ${this.s}.tenant_removals (id, removed_tenant_id, removed_at, actor, reason, row_counts)
         VALUES (?, ?, ?, ?, ?, ?)`,
        [id, tenantId, removedAt, actor, reason, JSON.stringify(counts)],
      )
      await conn.query('COMMIT')
      return { id, tenantId, removedAt, actor, reason, counts }
    } catch (err) {
      await conn.query('ROLLBACK').catch((rollbackError: unknown) => {
        broken = rollbackError instanceof Error ? rollbackError : new Error(String(rollbackError))
      })
      throw err
    } finally {
      if (broken === undefined) conn.release()
      else conn.destroy()
    }
  }

  async close(): Promise<void> {
    if (this.ownsPool) await this.pool.end()
  }
}

const normalizeMysqlSql = (db: string, sql: string): string =>
  sql.replaceAll(`\`${db}\`.`, '').replaceAll(`${db}.`, '').replace(/\s+/g, ' ').trim()

/** Introspect a MySQL database into a canonical SchemaManifest. */
export async function introspectMysqlSchema(
  conn: PoolConnection,
  database: string,
  version = MIGRATIONS.length,
): Promise<SchemaManifest> {
  const [tableRows] = await conn.query<RowDataPacket[]>(
    `SELECT TABLE_NAME AS table_name FROM information_schema.TABLES
      WHERE TABLE_SCHEMA = ? AND TABLE_TYPE = 'BASE TABLE'
      ORDER BY TABLE_NAME`,
    [database],
  )
  const [colRows] = await conn.query<RowDataPacket[]>(
    `SELECT TABLE_NAME AS table_name, COLUMN_NAME AS column_name, COLUMN_TYPE AS column_type, IS_NULLABLE AS is_nullable
       FROM information_schema.COLUMNS
      WHERE TABLE_SCHEMA = ?
      ORDER BY TABLE_NAME, ORDINAL_POSITION`,
    [database],
  )
  const [idxRows] = await conn.query<RowDataPacket[]>(
    `SELECT TABLE_NAME AS table_name, INDEX_NAME AS index_name, NON_UNIQUE AS non_unique,
            GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX SEPARATOR ',') AS cols
       FROM information_schema.STATISTICS
      WHERE TABLE_SCHEMA = ?
      GROUP BY TABLE_NAME, INDEX_NAME, NON_UNIQUE
      ORDER BY TABLE_NAME, INDEX_NAME`,
    [database],
  )
  const [conRows] = await conn.query<RowDataPacket[]>(
    `SELECT tc.TABLE_NAME AS table_name, tc.CONSTRAINT_NAME AS constraint_name, tc.CONSTRAINT_TYPE AS constraint_type,
            COALESCE(cc.CHECK_CLAUSE, '') AS check_clause
       FROM information_schema.TABLE_CONSTRAINTS tc
       LEFT JOIN information_schema.CHECK_CONSTRAINTS cc
         ON cc.CONSTRAINT_SCHEMA = tc.CONSTRAINT_SCHEMA AND cc.CONSTRAINT_NAME = tc.CONSTRAINT_NAME
      WHERE tc.TABLE_SCHEMA = ?
      ORDER BY tc.TABLE_NAME, tc.CONSTRAINT_NAME`,
    [database],
  )
  const [trgRows] = await conn.query<RowDataPacket[]>(
    `SELECT EVENT_OBJECT_TABLE AS table_name, TRIGGER_NAME AS trigger_name, ACTION_TIMING AS action_timing,
            EVENT_MANIPULATION AS event_manipulation, ACTION_STATEMENT AS action_statement
       FROM information_schema.TRIGGERS
      WHERE TRIGGER_SCHEMA = ?
      ORDER BY EVENT_OBJECT_TABLE, TRIGGER_NAME`,
    [database],
  )

  const tables: Record<string, SchemaTableManifest> = {}
  for (const t of tableRows) {
    const name = String(t.table_name)
    const columns: Record<string, { type: string; nullable: boolean }> = {}
    for (const c of colRows) {
      if (String(c.table_name) !== name) continue
      columns[String(c.column_name)] = {
        type: String(c.column_type),
        nullable: String(c.is_nullable) === 'YES',
      }
    }
    const indexes: Record<string, string> = {}
    for (const i of idxRows) {
      if (String(i.table_name) !== name) continue
      indexes[String(i.index_name)] = `${Number(i.non_unique) === 0 ? 'UNIQUE' : 'INDEX'} (${String(i.cols)})`
    }
    const constraints: Record<string, string> = {}
    for (const con of conRows) {
      if (String(con.table_name) !== name) continue
      const cname = String(con.constraint_name)
      const ctype = String(con.constraint_type)
      const clause = String(con.check_clause ?? '')
      constraints[cname] = clause !== '' ? `${ctype}: ${normalizeMysqlSql(database, clause)}` : ctype
    }
    const triggers: Record<string, string> = {}
    for (const trg of trgRows) {
      if (String(trg.table_name) !== name) continue
      triggers[String(trg.trigger_name)] = `${String(trg.action_timing)} ${String(trg.event_manipulation)}: ${normalizeMysqlSql(database, String(trg.action_statement))}`
    }
    tables[name] = { columns, indexes, constraints, triggers }
  }
  return { version, tables }
}
