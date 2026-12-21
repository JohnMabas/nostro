/**
 * The HTTP API: a thin layer over a `Store`. It holds no reconciliation
 * logic of its own and imports only nostro's public entry point, so the
 * library and the service cannot drift apart (CONTRIBUTING.md).
 *
 * Lists page in the store's own order: pass a response's `next` back as
 * `after` for the page after it. `next` is `null` on the last page.
 */
import { createHash, randomUUID } from 'node:crypto'
import { Readable } from 'node:stream'
import Fastify from 'fastify'
import type { FastifyError, FastifyInstance, FastifyServerOptions } from 'fastify'
import type {
  AccountEntity,
  AccountOpening,
  ApiKeyRow,
  ApiWriteAuditEntry,
  AssetId,
  ClaimableStatus,
  Direction,
  Disposition,
  Entity,
  ExceptionCode,
  ExceptionDecision,
  ExceptionStatus,
  ExpectationChanges,
  ExpectationStatus,
  LineRole,
  Memo,
  MovementKind,
  NewExpectation,
  NewSchedule,
  Store,
} from '@nostro-labs/nostro'
import {
  ConsumerPositionConflict,
  ConstraintError,
  EventHistoryPrunedError,
  InvalidAssetError,
  InvalidRewindError,
  Money,
  NATIVE,
  NotFoundError,
  PrecisionError,
  UnregisteredTokenError,
  ValidationError,
  PaymentRequestError,
  paymentRequestFor,
  paymentRequestJson,
  accountLedger,
  allocationCsvRows,
  DEFAULT_STRATEGIES,
  allocationJson, reverseAllocation,
  balanceSheet,
  claimableBalanceJson,
  consumerStatusJson,
  contractAsset,
  contractIdOf,
  decideException,
  decideExceptions,
  movementDetail,
  deliveryAttemptJson,
  exceptionCsvRows,
  exceptionJson,
  expectationCsvRows,
  expectationJson,
  scheduleJson,
  explainMovement,
  eliminationJson,
  getConsumerStatus,
  listEventsOfTypes,
  parseEventTypes,
  incomeStatement,
  isContractAsset,
  isNative,
  intercompanyReport,
  intercompanyReportJson,
  journalBeancountRows,
  journalCsvRows,
  journalEntryJson,
  journalQuickBooksRows,
  journalXeroRows,
  moveAccount,
  agingReport,
  AgingHistoryPrunedError,
  checkPeriod,
  closePeriod,
  reopenPeriod,
  movementCsvRows,
  movementJson,
  normalizeReference,
  outboxEventJson,
  expectationMatches,
  parseAsset,
  passphraseOf,
  postManualEntry,
  relevantAssets,
  reverseManualEntry,
  renderOfx,
  replayDecisions,
  reportChanges,
  resolutionJson,
  resolveAssetForAmount,
  rewindConsumer,
  rewindJson,
  tokenJson,
  trialBalance,
  walletLimitJson,
  walletStatement,
} from '@nostro-labs/nostro'
import { generatePlainApiKey, keyDigest, principalLabel, validateNewKeyInput } from './auth.js'
import type { Authenticate, Principal } from './auth.js'
import { ROUTE_SCOPES } from './scopes.js'
import { RateLimiter } from './rate-limit.js'
import type { RateLimitOptions } from './rate-limit.js'
import { buildOpenApi } from './openapi.js'
import { HttpProblem } from './problem.js'
import { checkSchema } from './validate.js'
import { isValidAccountId } from '@nostro-labs/nostro'
import {
  UINT64,
  accountBody,
  accountParams,
  amendExpectationBody,
  batchResolveBody,
  cancelExpectationBody,
  consumerParams,
  createRoundBody,
  createTokenBody,
  entityAccountBody,
  entityBody,
  expectationBody,
  exportBody,
  idParams,
  operatorKeyBody,
  postJournalBody,
  query,
  reverseJournalBody,
  removeAccountQuery,
  replayBody,
  resolveBody,
  scheduleBody,
  walletLimitBody,
  walletLimitsQuery,
  removeWalletLimitQuery,
} from './schemas.js'

declare module 'fastify' {
  interface FastifyRequest {
    /** Set from the API key before any `/v1` handler runs. */
    tenantId: string
    /** The key's principal (tenant, scopes, key id); set before any `/v1` handler runs. */
    principal: Principal | undefined
    auditRequestId?: string
    auditOperationId?: string
    auditStarted?: boolean
    auditBodySha256?: string | null
    auditSubjectId?: string | null
  }
}

export interface RoundSummary {
  readonly movementsInserted: number
  readonly movementsDecided: number
  readonly errors: readonly { readonly account?: string | null; readonly message: string }[]
}

export type RoundState = 'queued' | 'running' | 'done' | 'failed'

export interface RoundRecord {
  readonly id: string
  readonly tenantId: string
  readonly account?: string | null
  readonly state: RoundState
  readonly queuedAt: string
  readonly startedAt?: string | null
  readonly finishedAt?: string | null
  readonly summary?: RoundSummary | null
  readonly error?: string | null
}

export interface RoundRunner {
  triggerRound(tenantId: string, account?: string): Promise<{ id: string; round: RoundRecord }>
  getRound(tenantId: string, id: string): Promise<RoundRecord | null>
}

export interface ServerOptions {
  readonly store: Store
  readonly authenticate: Authenticate
  /** Passed to Fastify; `false` (the default) for no request log. */
  readonly logger?: FastifyServerOptions['logger']
  readonly roundRunner?: RoundRunner
  /**
   * Limit requests per API key with a token bucket, checked after
   * authentication and before the handler. Absent: no limit at all.
   */
  readonly rateLimit?: RateLimitOptions
}

const UINT64_MAX = (1n << 64n) - 1n

interface Paging {
  after?: number
  limit: number
  order?: 'asc' | 'desc'
}

type Mutable<T> = { -readonly [K in keyof T]: T[K] }

/** A page of rows, and where the next one starts if this one was full. */
function page<T extends { seq: number }, J>(rows: readonly T[], limit: number, json: (row: T) => J) {
  return { data: rows.map(json), next: rows.length === limit ? rows[rows.length - 1]!.seq : null }
}

const after = (q: Paging) => ({
  ...(q.after === undefined ? {} : { afterSeq: q.after }),
  ...(q.order === undefined ? {} : { order: q.order }),
})

const ROUTE_OPERATIONS: Readonly<Record<string, string>> = {
  'POST /v1/accounts': 'watchAccount',
  'DELETE /v1/accounts/:account': 'unwatchAccount',
  'POST /v1/rounds': 'createRound',
  'POST /v1/schedules': 'createSchedule',
  'POST /v1/schedules/:id/end': 'endSchedule',
  'POST /v1/expectations': 'createExpectation',
  'POST /v1/expectations/batch': 'createExpectationsBatch',
  'POST /v1/expectations/:id/cancel': 'cancelExpectation',
  'POST /v1/expectations/:id/amend': 'amendExpectation',
  'POST /v1/exceptions/:id/resolve': 'resolveException',
  'POST /v1/exceptions/resolve': 'resolveExceptionsBatch',
  'POST /v1/webhooks/:consumer/replay': 'replayWebhookConsumer',
  'POST /v1/journal': 'postManualJournalEntry',
  'POST /v1/chart/move': 'moveChartAccount',
  'POST /v1/entities': 'createEntity',
  'POST /v1/entities/:id/accounts': 'assignEntityAccount',
  'POST /v1/operator/keys': 'createOperatorKey',
  'DELETE /v1/operator/keys/:id': 'revokeOperatorKey',
  'POST /v1/exports/:format': 'exportAccounting',
}

function parseAssetParam(raw: string): AssetId {
  try {
    return raw === 'native' ? NATIVE : parseAsset(raw)
  } catch (err) {
    if (err instanceof InvalidAssetError) throw new HttpProblem(400, 'invalid_request', err.message)
    throw err
  }
}

function parseAmountFilters(q: {
  asset?: string
  amount?: string
  minAmount?: string
  maxAmount?: string
  decimals?: number
}): { asset?: AssetId; amount?: Money; minAmount?: Money; maxAmount?: Money } {
  const asset = q.asset === undefined ? undefined : parseAssetParam(q.asset)
  const hasAmount = q.amount !== undefined || q.minAmount !== undefined || q.maxAmount !== undefined
  if (hasAmount && asset === undefined) {
    throw new HttpProblem(400, 'invalid_request', 'amount, minAmount and maxAmount require asset.')
  }
  if (hasAmount && asset!.startsWith('contract:') && q.decimals === undefined) {
    throw new HttpProblem(400, 'invalid_request', 'contract: assets require decimals when filtering by amount.')
  }
  const parseMoney = (val: string | undefined): Money | undefined => {
    if (val === undefined) return undefined
    try {
      return Money.parse(val, asset!, q.decimals)
    } catch (err) {
      if (err instanceof PrecisionError) throw new HttpProblem(422, 'invalid_request', err.message)
      throw err
    }
  }
  const amount = parseMoney(q.amount)
  const minAmount = parseMoney(q.minAmount)
  const maxAmount = parseMoney(q.maxAmount)
  return {
    ...(asset === undefined ? {} : { asset }),
    ...(amount === undefined ? {} : { amount }),
    ...(minAmount === undefined ? {} : { minAmount }),
    ...(maxAmount === undefined ? {} : { maxAmount }),
  }
}

const entityJson = (e: Entity) => ({ id: e.id, name: e.name, createdAt: e.createdAt.toISOString() })
const accountEntityJson = (a: AccountEntity) => ({
  tenantId: a.tenantId,
  network: a.network,
  account: a.account,
  entityId: a.entityId,
  createdAt: a.createdAt.toISOString(),
})
const accountOpeningJson = (o: AccountOpening) => ({
  id: o.id,
  tenantId: o.tenantId,
  network: o.network,
  account: o.account,
  ledger: o.ledger,
  occurredAt: o.occurredAt.toISOString(),
  note: o.note,
  balances: o.balances.map((b) => ({
    asset: b.amount.asset,
    amount: b.amount.toString(),
    lastModifiedLedger: b.lastModifiedLedger,
  })),
  createdAt: o.createdAt.toISOString(),
})
const apiKeyJson = (k: ApiKeyRow) => ({
  id: k.id,
  tenant: k.tenantId,
  label: k.label,
  scopes: [...k.scopes],
  createdAt: k.createdAt.toISOString(),
  revokedAt: k.revokedAt === null ? null : k.revokedAt.toISOString(),
  lastUsedAt: k.lastUsedAt === null ? null : k.lastUsedAt.toISOString(),
})
const apiWriteJson = (w: ApiWriteAuditEntry) => ({
  seq: w.seq,
  requestId: w.requestId,
  tenantId: w.tenantId,
  startedAt: w.startedAt.toISOString(),
  finishedAt: w.finishedAt === null ? null : w.finishedAt.toISOString(),
  keyId: w.keyId,
  keyLabel: w.keyLabel,
  method: w.method,
  operationId: w.operationId,
  subjectId: w.subjectId,
  bodySha256: w.bodySha256,
  statusCode: w.statusCode,
  problemCode: w.problemCode,
})

/** A watched account, with what its worker last did for it on each network and source. */
function watchedAccountJson(
  row: { account: string; source: string; addedAt: Date },
  states: readonly { network: string; source: string; cursor: string | null; lastAttemptAt: Date; lastSuccessAt: Date | null; caughtUp: boolean; lastError: string | null; lastErrorAt: Date | null }[],
) {
  return {
    account: row.account,
    source: row.source,
    addedAt: row.addedAt.toISOString(),
    sync: states.map((s) => ({
      network: s.network,
      source: s.source,
      cursor: s.cursor,
      lastAttemptAt: s.lastAttemptAt.toISOString(),
      lastSuccessAt: s.lastSuccessAt?.toISOString() ?? null,
      caughtUp: s.caughtUp,
      lastError: s.lastError,
      lastErrorAt: s.lastErrorAt?.toISOString() ?? null,
    })),
  }
}

interface PostJournalBody {
  description: string
  reason: string
  note?: string
  postedBy?: string
  effectiveAt?: string
  lines: {
    account: string
    role: LineRole
    side: 'debit' | 'credit'
    amount: string
    asset?: string
  }[]
}

interface ExpectationBody {
  reference: string
  account: string
  amount: string
  asset?: string
  direction?: 'credit' | 'debit'
  muxedId?: string | 'issue'
  memo?: { type: 'text' | 'id' | 'hash'; value: string }
  payers?: string[]
  dueAt?: string
  expiresAt?: string
  metadata?: Record<string, string>
  fingerprint?: boolean
}

/**
 * The validator coerces types, which querystrings need, but in a body it
 * would turn `"amount": 1e21` into a string after JSON.parse had already
 * rounded it. No body field is a number or a boolean, so any is refused.
 */
function onlyStrings(value: unknown, path: string): void {
  if (typeof value === 'number' || typeof value === 'boolean') {
    throw new HttpProblem(400, 'invalid_request', `body${path} must be a string: amounts and ids are sent as strings.`)
  }
  if (Array.isArray(value)) value.forEach((v, i) => onlyStrings(v, `${path}[${i}]`))
  else if (value !== null && typeof value === 'object') {
    for (const [k, v] of Object.entries(value)) onlyStrings(v, `${path}.${k}`)
  }
}

const invalid = (detail: string) => new HttpProblem(422, 'invalid_expectation', detail)

function uint64(field: string, value: string): bigint {
  const n = BigInt(value)
  if (n > UINT64_MAX) throw invalid(`${field} must be below 2^64.`)
  return n
}

interface ScheduleBody { dueAfterDays?: number; expiresAfterDays?: number; referencePattern:string; account:string; amount:string; asset?:string; direction?:'credit'|'debit'; memo?:{type:'text'|'id'|'hash'|'return'; value:string}; payers?:string[]; cadence:{kind:'daily'}|{kind:'weekly';day:number}|{kind:'monthly';day:number}; startAt:string; endAt?:string }
async function toNewSchedule(store: Store, tenantId: string, b: ScheduleBody): Promise<NewSchedule> {
  let resolved: { asset: AssetId; decimals: number }
  try {
    resolved = await resolveAssetForAmount(store, b.asset)
  } catch (err) {
    if (err instanceof InvalidAssetError) throw invalid(`asset must be "native", CODE:ISSUER, contract:C..., or pool:<64 lowercase hex>: ${err.message}`)
    if (err instanceof UnregisteredTokenError) throw invalid(err.message)
    throw err
  }
  let amount: Money
  try { amount = Money.parse(b.amount, resolved.asset, resolved.decimals) } catch (err) {
    if (err instanceof PrecisionError) throw invalid(`amount: ${err.message}`)
    throw err
  }
  let memo: NewSchedule['memo']
  if (b.memo) {
    if (b.memo.type === 'text') {
      if (Buffer.byteLength(b.memo.value,'utf8') > 28) throw invalid('memo.value must fit in a text memo: 28 bytes.')
      memo = { type:'text', value:b.memo.value }
    } else if (b.memo.type === 'id') memo = { type:'id', value:uint64('memo.value', b.memo.value) }
    else if (b.memo.type === 'hash' || b.memo.type === 'return') {
      if (!/^[0-9a-f]{64}$/i.test(b.memo.value)) throw invalid('memo.value must be 64 hex characters.')
      memo = { type:b.memo.type, value:b.memo.value.toLowerCase() }
    }
  }
  const cadence = b.cadence.kind === 'daily' ? { type: 'daily' as const } : b.cadence.kind === 'weekly' ? { type: 'weekly' as const, dayOfWeek: b.cadence.day } : { type: 'monthly' as const, dayOfMonth: b.cadence.day }
  return { tenantId, referencePattern:b.referencePattern, dueAfterDays:b.dueAfterDays ?? 0, expiresAfterDays:b.expiresAfterDays ?? null, account:b.account, direction:b.direction ?? 'credit', amount, ...(memo ? { memo } : {}), payers:b.payers ?? [], cadence, startAt:new Date(b.startAt), ...(b.endAt ? { endAt:new Date(b.endAt) } : {}) }
}

async function toNewExpectation(store: Store, tenantId: string, b: ExpectationBody): Promise<NewExpectation> {
  let resolved: { asset: AssetId; decimals: number }
  try {
    resolved = await resolveAssetForAmount(store, b.asset)
  } catch (err) {
    if (err instanceof InvalidAssetError) throw invalid(`asset must be "native", CODE:ISSUER, contract:C..., or pool:<64 lowercase hex>: ${err.message}`)
    if (err instanceof UnregisteredTokenError) throw invalid(err.message)
    throw err
  }
  let amount: Money
  try {
    amount = Money.parse(b.amount, resolved.asset, resolved.decimals)
  } catch (err) {
    if (err instanceof PrecisionError) throw invalid(`amount: ${err.message}`)
    throw err
  }
  let memo: Memo | null = null
  if (b.memo?.type === 'text') {
    if (Buffer.byteLength(b.memo.value, 'utf8') > 28) throw invalid('memo.value must fit in a text memo: 28 bytes.')
    memo = { type: 'text', value: b.memo.value }
  } else if (b.memo?.type === 'id') {
    if (!new RegExp(UINT64).test(b.memo.value)) throw invalid('memo.value must be a whole number for an id memo.')
    memo = { type: 'id', value: uint64('memo.value', b.memo.value) }
  } else if (b.memo?.type === 'hash') {
    if (!/^[0-9a-f]{64}$/.test(b.memo.value)) throw invalid('memo.value must be 64 lowercase hex characters for a hash memo.')
    memo = { type: 'hash', value: b.memo.value }
  }
  return {
    tenantId,
    reference: b.reference,
    account: b.account,
    direction: b.direction ?? 'credit',
    amount,
    muxedId: b.muxedId === undefined ? null : b.muxedId === 'issue' ? 'issue' : uint64('muxedId', b.muxedId),
    memo,
    payers: b.payers ?? [],
    dueAt: b.dueAt === undefined ? null : new Date(b.dueAt),
    expiresAt: b.expiresAt === undefined ? null : new Date(b.expiresAt),
    metadata: b.metadata ?? {},
    ...(b.fingerprint === true ? { fingerprintSuffix: 'allocate' as const } : {}),
  }
}

export function createServer(options: ServerOptions): FastifyInstance {
  const { store, authenticate } = options
  const limiter = options.rateLimit === undefined ? undefined : new RateLimiter(options.rateLimit)
  const app = Fastify({
    logger: options.logger ?? false,
    bodyLimit: 64 * 1024,
    // Reject what the schemas do not name, rather than silently dropping it.
    ajv: { customOptions: { removeAdditional: false } },
  })
  // Every body this API reads is JSON. Without the default text/plain parser, any other content
  // type is refused with 415 (unsupported_media_type) instead of failing schema validation.
  app.removeContentTypeParser('text/plain')
  app.decorateRequest('tenantId', '')
  app.decorateRequest('principal', undefined)

  app.setErrorHandler((err: FastifyError, request, reply) => {
    let problem: HttpProblem
    if (err instanceof HttpProblem) problem = err
    else if (err.validation !== undefined) problem = new HttpProblem(400, 'invalid_request', err.message)
    else if (err instanceof ValidationError) problem = invalid(err.message)
    else if (err instanceof ConstraintError && err.constraint === 'expectation_reference_unique') {
      problem = new HttpProblem(409, 'reference_taken', 'An expectation with this reference already exists.')
    } else if (err instanceof ConstraintError && err.constraint === 'expectation_muxed_id_unique') {
      problem = new HttpProblem(409, 'muxed_id_taken', 'That muxed id is already used for an expectation on this account.')
    } else if (err instanceof ConstraintError && err.constraint === 'expectation_fingerprint_unique') {
      problem = new HttpProblem(409, 'fingerprint_taken', err.message)
    } else if (err instanceof ConstraintError && (err.constraint === 'expectation_not_amendable' || err.constraint === 'amendment_below_allocated' || err.constraint === 'expectation_has_allocations' || err.constraint === 'expectation_not_open')) {
      problem = new HttpProblem(409, 'expectation_conflict', err.message)
    } else if (err instanceof ConsumerPositionConflict) {
      problem = new HttpProblem(409, 'consumer_position_conflict', err.message)
    } else if (err instanceof InvalidRewindError) {
      problem = new HttpProblem(422, 'invalid_replay', err.message)
    } else if (err.statusCode === 413) {
      problem = new HttpProblem(413, 'body_too_large', 'The request body is larger than this route accepts.')
    } else if (err.statusCode === 415) {
      problem = new HttpProblem(415, 'unsupported_media_type', 'Send the body as application/json.')
    } else if (typeof err.statusCode === 'number' && err.statusCode >= 400 && err.statusCode < 500) {
      problem = new HttpProblem(400, 'invalid_request', err.message)
    } else {
      request.log.error({ err }, 'request failed')
      // Say nothing about the inside of the server to a caller.
      problem = new HttpProblem(500, 'internal', 'The request could not be completed.')
    }
    if (problem.status === 401) void reply.header('www-authenticate', 'Bearer')
    for (const [name, value] of Object.entries(problem.headers)) void reply.header(name, value)
    return reply.code(problem.status).type('application/problem+json').send(problem.toJSON())
  })
  app.setNotFoundHandler((request, reply) =>
    reply
      .code(404)
      .type('application/problem+json')
      .send(new HttpProblem(404, 'not_found', `No route for ${request.method} ${request.url.split('?')[0]}.`).toJSON()),
  )

  app.get('/v1/health', async () => ({ ok: true }))
  const openapi = buildOpenApi()
  app.get('/v1/openapi.json', async () => openapi)

  app.register(
    async (v1) => {
      v1.addHook('onRequest', async (request, reply) => {
        const header = request.headers.authorization
        const token = header?.startsWith('Bearer ') ? header.slice('Bearer '.length).trim() : ''
        const principal = token === '' ? null : await authenticate(token)
        if (principal === null) throw new HttpProblem(401, 'unauthorized', 'Send Authorization: Bearer <API key>.')
        if (limiter !== undefined) {
          const wait = limiter.take(principal.keyId ?? `tenant:${principal.tenantId}`, principal.ratePerMinute)
          if (wait !== null) {
            throw new HttpProblem(429, 'too_many_requests', `This API key is over its request limit; retry in ${wait} s.`, {
              'retry-after': String(wait),
            })
          }
        }
        // Fail closed: a route with no declared scope is refused, not opened.
        const key = `${request.method} ${request.routeOptions.url}`
        const needed = ROUTE_SCOPES[key]
        if (needed === undefined || !principal.scopes.has(needed)) {
          throw new HttpProblem(403, 'forbidden', `This API key lacks the "${needed ?? 'required'}" scope for this route.`)
        }
        request.principal = principal
        request.tenantId = principal.tenantId
        if (request.method === 'POST' || request.method === 'DELETE') {
          const requestId = randomUUID()
          request.auditRequestId = requestId
          request.auditOperationId = ROUTE_OPERATIONS[key] ?? key
          reply.header('x-request-id', requestId)
        }
      })

      v1.addHook('preParsing', async (request, _reply, payload) => {
        if (request.auditRequestId === undefined) return payload
        const chunks: Buffer[] = []
        const hash = createHash('sha256')
        let totalBytes = 0
        for await (const chunk of payload) {
          const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)
          totalBytes += buf.length
          hash.update(buf)
          chunks.push(buf)
        }
        const bodySha256 = totalBytes > 0 ? hash.digest('hex') : null
        request.auditBodySha256 = bodySha256
        const params = (request.params ?? {}) as Record<string, string | undefined>
        const initialSubject = params.id ?? params.account ?? params.consumer ?? null
        await store.transaction((tx) =>
          tx.insertApiWrite({
            requestId: request.auditRequestId!,
            phase: 'started',
            tenantId: request.tenantId,
            occurredAt: new Date(),
            keyId: request.principal?.keyId ?? 'unknown',
            keyLabel: principalLabel(request.principal),
            method: request.method as 'POST' | 'DELETE',
            operationId: request.auditOperationId ?? `${request.method} ${request.routeOptions.url}`,
            subjectId: initialSubject,
            bodySha256,
            statusCode: null,
            problemCode: null,
          }),
        )
        request.auditStarted = true
        return Readable.from(chunks)
      })

      v1.addHook('onSend', async (request, reply, payload) => {
        if (!request.auditStarted || request.auditRequestId === undefined) return payload
        const params = (request.params ?? {}) as Record<string, string | undefined>
        let subjectId = request.auditSubjectId ?? params.id ?? params.account ?? params.consumer ?? null
        let problemCode: string | null = null
        if (typeof payload === 'string' || Buffer.isBuffer(payload)) {
          try {
            const parsed = JSON.parse(typeof payload === 'string' ? payload : payload.toString('utf8')) as Record<string, unknown>
            if (reply.statusCode >= 400 && typeof parsed.code === 'string') {
              problemCode = parsed.code
            } else if (reply.statusCode < 400 && subjectId === null && typeof parsed.id === 'string') {
              subjectId = parsed.id
            }
          } catch {
            // Non-JSON payload (e.g. export stream)
          }
        }
        await store.transaction((tx) =>
          tx.insertApiWrite({
            requestId: request.auditRequestId!,
            phase: 'finished',
            tenantId: request.tenantId,
            occurredAt: new Date(),
            keyId: request.principal?.keyId ?? 'unknown',
            keyLabel: principalLabel(request.principal),
            method: request.method as 'POST' | 'DELETE',
            operationId: request.auditOperationId ?? `${request.method} ${request.routeOptions.url}`,
            subjectId,
            bodySha256: request.auditBodySha256 ?? null,
            statusCode: reply.statusCode,
            problemCode,
          }),
        )
        return payload
      })


      const ACCOUNT_SHAPE = /^G[A-Z2-7]{55}$/
      const walkAccounts = (value: unknown, path: string, bad: string[]): void => {
        if (Array.isArray(value)) {
          value.forEach((v, i) => walkAccounts(v, `${path}[${i}]`, bad))
          return
        }
        if (value && typeof value === 'object') {
          for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
            const next = path ? `${path}.${k}` : k
            if ((k === 'account' || k === 'counterparty') && typeof v === 'string') {
              if (ACCOUNT_SHAPE.test(v) && !isValidAccountId(v)) bad.push(next)
            } else if (k === 'payers' && Array.isArray(v)) {
              v.forEach((p, i) => { if (typeof p === 'string' && ACCOUNT_SHAPE.test(p) && !isValidAccountId(p)) bad.push(`${next}[${i}]`) })
            } else {
              walkAccounts(v, next, bad)
            }
          }
        }
      }
      v1.addHook('preValidation', async (request) => {
        // DELETE /v1/accounts/:account must accept a mistyped account so it can be removed.
        const route = (request.routeOptions?.method ?? request.method) + ' ' + (request.routeOptions?.url ?? '')
        if (route === 'DELETE /v1/accounts/:account') return
        const bad: string[] = []
        walkAccounts(request.params, '', bad)
        walkAccounts(request.query, '', bad)
        walkAccounts(request.body, '', bad)
        if (bad.length > 0) {
          const field = bad[0]!
          throw new HttpProblem(422, 'invalid_account', `Invalid Stellar account checksum for ${field}.`)
        }
      })
      v1.get('/accounts', async ({ tenantId }) => {
        const [watched, states] = await Promise.all([store.listWatchedAccounts(tenantId), store.listSyncState(tenantId)])
        return {
          data: watched.map((w) => watchedAccountJson(w, states.filter((s) => s.account === w.account))),
        }
      })

      v1.post<{ Body: { account: string } }>('/accounts', { schema: { body: accountBody } }, async ({ tenantId, body }, reply) => {
        const already = (await store.listWatchedAccounts(tenantId)).some((w) => w.account === body.account)
        const row = await store.transaction((tx) =>
          tx.addWatchedAccount({ tenantId, account: body.account, source: 'api', addedAt: new Date() }),
        )
        const json = watchedAccountJson(row, [])
        if (already) return reply.code(200).send(json)
        return reply.code(201).header('location', `/v1/accounts/${body.account}`).send(json)
      })

      v1.post<{ Body: { account?: string } }>('/rounds', {
        schema: { body: createRoundBody },
        // The body is optional: no body asks for a round over every account.
        preValidation: async (request) => {
          request.body ??= {}
        },
      }, async (request, reply) => {
        const { tenantId, body } = request
        if (options.roundRunner === undefined) {
          throw new HttpProblem(501, 'not_supported', 'Manual rounds are not supported in this server configuration (serve hook not configured).')
        }
        const { id, round } = await options.roundRunner.triggerRound(tenantId, body.account)
        return reply.code(202).header('location', `/v1/rounds/${id}`).send(round)
      })

      v1.get<{ Params: { id: string } }>('/rounds/:id', { schema: { params: idParams } }, async (request, reply) => {
        const { tenantId, params } = request
        if (options.roundRunner === undefined) {
          throw new HttpProblem(501, 'not_supported', 'Manual rounds are not supported in this server configuration.')
        }
        const round = await options.roundRunner.getRound(tenantId, params.id)
        if (round === null || round.tenantId !== tenantId) {
          throw new HttpProblem(404, 'not_found', `Round ${params.id} not found.`)
        }
        return reply.code(200).send(round)
      })

      v1.delete<{ Params: { account: string }; Querystring: { force?: boolean } }>(
        '/accounts/:account',
        { schema: { params: accountParams, querystring: removeAccountQuery } },
        async (request, reply) => {
          const { tenantId, params, query: q } = request
          const watched = (await store.listWatchedAccounts(tenantId)).find((w) => w.account === params.account)
          if (watched === undefined) throw new HttpProblem(404, 'not_found', `Account ${params.account} is not on the watch list.`)
          if (watched.source === 'config') {
            throw new HttpProblem(409, 'config_managed', `${params.account} comes from the service configuration; remove it there.`)
          }
          if (q.force !== true) {
            const open = await store.listExpectations({ tenantId, account: params.account, status: ['open', 'partially_paid'], limit: 1 })
            if (open.length > 0) {
              throw new HttpProblem(
                409,
                'has_open_expectations',
                `${params.account} has open expectations; pass force=true to stop watching it anyway. Its movements and expectations are kept.`,
              )
            }
          }
          await store.transaction((tx) => tx.removeWatchedAccount(tenantId, params.account))
          return reply.code(204).send()
        },
      )

      v1.get<{
        Querystring: Paging & {
          disposition?: Disposition
          account?: string
          entityId?: string
          txHash?: string
          from?: string
          to?: string
          fromLedger?: number
          toLedger?: number
          counterparty?: string
          counterAsset?: string
          memo?: string
          kind?: MovementKind
          asset?: string
          direction?: Direction
          amount?: string
          minAmount?: string
          maxAmount?: string
          decimals?: number
        }
      }>(
        '/movements',
        { schema: { querystring: query.movements } },
        async ({ tenantId, query: q }) => {
          let counterAsset: AssetId | undefined
          if (q.counterAsset !== undefined) {
            try {
              counterAsset = q.counterAsset === 'native' ? NATIVE : parseAsset(q.counterAsset)
            } catch (err) {
              if (err instanceof InvalidAssetError) {
                throw new HttpProblem(400, 'invalid_request', `counterAsset must be "native" or CODE:ISSUER: ${err.message}`)
              }
              throw err
            }
          }
          const amountFilters = parseAmountFilters(q)
          return page(
            await store.listMovements({
              tenantId,
              limit: q.limit,
              ...after(q),
              ...(q.disposition === undefined ? {} : { disposition: q.disposition }),
              ...(q.account === undefined ? {} : { account: q.account }),
              ...(q.entityId === undefined ? {} : { entityId: q.entityId }),
              ...(q.txHash === undefined ? {} : { txHash: q.txHash }),
              ...(q.from === undefined ? {} : { occurredFrom: new Date(q.from) }),
              ...(q.to === undefined ? {} : { occurredBefore: new Date(q.to) }),
              ...(q.fromLedger === undefined ? {} : { fromLedger: q.fromLedger }),
              ...(q.toLedger === undefined ? {} : { toLedger: q.toLedger }),
              ...(q.counterparty === undefined ? {} : { counterparty: q.counterparty }),
              ...(counterAsset === undefined ? {} : { counterAsset }),
              ...(q.memo === undefined ? {} : { memo: q.memo }),
              ...(q.kind === undefined ? {} : { kind: q.kind }),
              ...(q.direction === undefined ? {} : { direction: q.direction }),
              ...amountFilters,
            }),
            q.limit,
            movementJson,
          )
        },
      )

      v1.get<{ Params: { id: string } }>('/movements/:id', { schema: { params: idParams } }, async ({ tenantId, params }) => {
        const movement = await store.getMovement(tenantId, params.id)
        if (movement === null) throw new HttpProblem(404, 'not_found', `No movement ${params.id}.`)
        return movementDetail({ store, tenantId, movement })
      })

      v1.get<{ Params: { id: string } }>('/movements/:id/source-records', { schema: { params: idParams } }, async ({ tenantId, params }) => {
        if ((await store.getMovement(tenantId, params.id)) === null) throw new HttpProblem(404, 'not_found', `No movement ${params.id}.`)
        return (await store.listMovementSourceRecords(tenantId, params.id)).map((r) => ({
          network: r.network,
          kind: r.kind,
          id: r.id,
          digest: r.digest,
          json: r.json,
          firstSeenAt: r.firstSeenAt.toISOString(),
        }))
      })

      v1.get<{ Params: { id: string } }>('/movements/:id/explain', { schema: { params: idParams } }, async ({ tenantId, params }) => {
        if ((await store.getMovement(tenantId, params.id)) === null) throw new HttpProblem(404, 'not_found', `No movement ${params.id}.`)
        return explainMovement({ store, tenantId, movementId: params.id })
      })

      v1.get<{ Querystring: { from?: string; to?: string; threshold?: number; margin?: number; strategy?: string | string[]; limit?: number } }>(
        '/decisions/replay',
        { schema: { querystring: query.decisionReplay } },
        async ({ tenantId, query: q }) => {
          const options: { threshold?: number; margin?: number; strategies?: readonly (typeof DEFAULT_STRATEGIES)[number][] } = {}
          if (q.threshold !== undefined) options.threshold = q.threshold
          if (q.margin !== undefined) options.margin = q.margin
          if (q.strategy !== undefined) {
            options.strategies = (Array.isArray(q.strategy) ? q.strategy : [q.strategy]).map((name) => {
              const strategy = DEFAULT_STRATEGIES.find((s) => s.name === name)
              if (strategy === undefined) throw new HttpProblem(400, 'invalid_request', `unknown strategy: ${name}`)
              return strategy
            })
          }
          return replayDecisions({
            store,
            tenantId,
            ...(q.from === undefined ? {} : { from: new Date(q.from) }),
            ...(q.to === undefined ? {} : { to: new Date(q.to) }),
            ...(q.limit === undefined ? {} : { limit: q.limit }),
            options,
          })
        },
      )


      v1.get<{ Querystring: Paging & { activeOnly?: string } }>(
        '/schedules',
        { schema: { querystring: query.schedules } },
        async ({ tenantId, query: q }) => {
          const items = await store.listSchedules({ tenantId, limit: q.limit, ...(q.activeOnly === 'true' ? { activeOnly: true } : {}) })
          return { items: items.map(scheduleJson) }
        },
      )

      v1.post<{ Body: ScheduleBody }>(
        '/schedules',
        {
          schema: { body: scheduleBody },
          // A cadence's day is an integer, which the schema checks; everything else is a string.
          preValidation: async (request) => onlyStrings({ ...(request.body as object | null), cadence: undefined }, ''),
        },
        async (request, reply) => {
          const input = await toNewSchedule(store, request.tenantId, request.body)
          const created = await store.transaction((tx) => tx.insertSchedule(input))
          return reply.code(201).header('location', `/v1/schedules/${created.id}`).send(scheduleJson(created))
        },
      )

      v1.get<{ Params: { id: string } }>('/schedules/:id', { schema: { params: idParams } }, async ({ tenantId, params }) => {
        const sc = await store.getSchedule(tenantId, params.id)
        if (sc === null) throw new HttpProblem(404, 'not_found', `No schedule ${params.id}.`)
        return scheduleJson(sc)
      })

      v1.post<{ Params: { id: string } }>('/schedules/:id/end', { schema: { params: idParams } }, async ({ tenantId, params }) => {
        const sc = await store.getSchedule(tenantId, params.id)
        if (sc === null) throw new HttpProblem(404, 'not_found', `No schedule ${params.id}.`)
        if (sc.endedAt) return scheduleJson(sc)
        const ended = await store.transaction((tx) => tx.endSchedule(tenantId, params.id, new Date()))
        return scheduleJson(ended)
      })
      v1.get<{
        Querystring: Paging & {
          status?: string
          account?: string
          asset?: string
          direction?: Direction
          amount?: string
          minAmount?: string
          maxAmount?: string
          decimals?: number
          dueFrom?: string
          dueTo?: string
          overdue?: 'true' | 'false'
          referencePrefix?: string
        }
      }>(
        '/expectations',
        { schema: { querystring: query.expectations } },
        async ({ tenantId, query: q }) => {
          const amountFilters = parseAmountFilters(q)
          return page(
            await store.listExpectations({
              tenantId,
              limit: q.limit,
              ...after(q),
              ...(q.status === undefined ? {} : { status: q.status.split(',') as ExpectationStatus[] }),
              ...(q.account === undefined ? {} : { account: q.account }),
              ...(q.direction === undefined ? {} : { direction: q.direction }),
              ...amountFilters,
              ...(q.dueFrom === undefined ? {} : { dueFrom: new Date(q.dueFrom) }),
              ...(q.dueTo === undefined ? {} : { dueTo: new Date(q.dueTo) }),
              ...(q.overdue === 'true' ? { overdueBefore: new Date() } : {}),
              ...(q.referencePrefix === undefined ? {} : { referencePrefix: q.referencePrefix }),
            }),
            q.limit,
            expectationJson,
          )
        },
      )

      v1.get<{ Querystring: { reference: string } }>(
        '/expectations/by-reference',
        { schema: { querystring: query.expectationByReference } },
        async ({ tenantId, query: q }) => {
          const expectation = await store.getExpectationByReference(tenantId, q.reference)
          if (expectation === null) throw new HttpProblem(404, 'not_found', `No expectation with reference ${q.reference}.`)
          const allocations = await store.listAllocations({ tenantId, expectationId: expectation.id })
          return { expectation: expectationJson(expectation), allocations: allocations.map(allocationJson) }
        },
      )

      v1.get<{ Params: { id: string } }>('/expectations/:id', { schema: { params: idParams } }, async ({ tenantId, params }) => {
        const expectation = await store.getExpectation(tenantId, params.id)
        if (expectation === null) throw new HttpProblem(404, 'not_found', `No expectation ${params.id}.`)
        const allocations = await store.listAllocations({ tenantId, expectationId: expectation.id })
        return { expectation: expectationJson(expectation), allocations: allocations.map(allocationJson) }
      })

      v1.get<{ Params: { id: string }; Querystring: { network: 'public' | 'testnet' } }>(
        '/expectations/:id/payment-request',
        { schema: { params: idParams, querystring: query.paymentRequest } },
        async ({ tenantId, params, query: q }) => {
          try {
            const request = await paymentRequestFor({ store, tenantId, expectationId: params.id, network: q.network })
            if (request === null) throw new HttpProblem(404, 'not_found', `No expectation ${params.id}.`)
            return paymentRequestJson(request)
          } catch (err) {
            if (!(err instanceof PaymentRequestError)) throw err
            if (err.code === 'not_payable') throw new HttpProblem(422, 'not_payable', err.message)
            if (err.code === 'expectation_closed') throw new HttpProblem(409, 'expectation_closed', err.message)
            throw new HttpProblem(400, 'invalid_request', err.message)
          }
        },
      )

      v1.post<{ Body: ExpectationBody }>(
        '/expectations',
        {
          schema: { body: expectationBody },
          preValidation: async (request) => {
            const b = request.body as unknown
            onlyStrings(b && typeof b === 'object' && !Array.isArray(b) ? { ...(b as object), fingerprint: undefined } : b, '')
          },
        },
        async (request, reply) => {
          const input = await toNewExpectation(store, request.tenantId, request.body)
          const created = await store.transaction((tx) => tx.insertExpectation(input))
          return reply.code(201).header('location', `/v1/expectations/${created.id}`).send(expectationJson(created))
        },
      )

      v1.post<{ Body: ExpectationBody[] }>(
        '/expectations/batch',
        { bodyLimit: 2 * 1024 * 1024, schema: { body: { type: 'array', minItems: 1, maxItems: 1000, items: {} } } },
        async ({ tenantId, body }, reply) => {
          // Every item gets a result, whatever is wrong with it. Each item commits on its own.
          const results: Record<string, unknown>[] = []
          const referenceOf = (item: unknown) => (item !== null && typeof item === 'object' && typeof (item as { reference?: unknown }).reference === 'string' ? (item as { reference: string }).reference : null)
          const problemFor = (err: unknown): HttpProblem | null => {
            if (err instanceof HttpProblem) return err
            if (err instanceof ValidationError || err instanceof PrecisionError) return invalid(err.message)
            return null
          }
          for (let index = 0; index < body.length; index++) {
            const item = body[index] as unknown
            let input: NewExpectation
            try {
              // fingerprint is the one boolean field (#186); every other value must be a string.
              onlyStrings(
                item !== null && typeof item === 'object' && !Array.isArray(item) ? { ...item, fingerprint: undefined } : item,
                `[${index}]`,
              )
              // The same schema, checked by the same rules, as POST /v1/expectations.
              const schemaProblem = checkSchema(expectationBody, item)
              if (schemaProblem !== null) throw new HttpProblem(400, 'invalid_request', schemaProblem)
              input = await toNewExpectation(store, tenantId, item as ExpectationBody)
            } catch (err) {
              const problem = problemFor(err) ?? new HttpProblem(400, 'invalid_request', 'The item could not be read.')
              results.push({ index, reference: referenceOf(item), status: 'invalid', problem: problem.toJSON() })
              continue
            }
            const resend = (current: NonNullable<Awaited<ReturnType<typeof store.getExpectationByReference>>>) =>
              expectationMatches(input, current)
                ? { index, reference: input.reference, status: 'unchanged', expectation: expectationJson(current) }
                : {
                    index,
                    reference: input.reference,
                    status: 'conflict',
                    problem: new HttpProblem(409, 'expectation_conflict', `Reference ${input.reference} already exists with different details.`).toJSON(),
                    expected: expectationJson(current),
                    received: item,
                  }
            try {
              const current = await store.getExpectationByReference(tenantId, input.reference)
              if (current !== null) {
                results.push(resend(current))
                continue
              }
              const created = await store.transaction((tx) => tx.insertExpectation(input))
              results.push({ index, reference: input.reference, status: 'created', expectation: expectationJson(created) })
            } catch (err) {
              if (err instanceof ConstraintError && err.constraint === 'expectation_reference_unique') {
                const raced = await store.getExpectationByReference(tenantId, input.reference).catch(() => null)
                if (raced !== null) {
                  results.push(resend(raced))
                  continue
                }
              }
              if (err instanceof ConstraintError && err.constraint === 'expectation_muxed_id_unique') {
                results.push({ index, reference: input.reference, status: 'conflict', problem: new HttpProblem(409, 'muxed_id_taken', 'That muxed id is already used for an expectation on this account.').toJSON() })
                continue
              }
              const known = problemFor(err)
              if (known !== null) {
                results.push({ index, reference: input.reference, status: 'invalid', problem: known.toJSON() })
                continue
              }
              // Something unexpected (a lost connection, say): report this item, stop, and let the client resend.
              results.push({ index, reference: input.reference, status: 'error', problem: new HttpProblem(500, 'internal', 'This item could not be processed.').toJSON() })
              for (let rest = index + 1; rest < body.length; rest++) results.push({ index: rest, reference: referenceOf(body[rest]), status: 'not_attempted' })
              break
            }
          }
          const hasIssue = results.some((result) => result.status !== 'created' && result.status !== 'unchanged')
          return reply.code(hasIssue ? 207 : 200).send({ data: results })
        },
      )

      v1.post<{ Params: { id: string }; Body: { reason: string } }>(
        '/allocations/:id/reverse',
        { schema: { params: idParams, body: cancelExpectationBody }, preValidation: async request => onlyStrings(request.body, '') },
        async ({ tenantId, params, body }) => {
          try {
            return allocationJson(await reverseAllocation({ store, tenantId, allocationId: params.id, reason: body.reason }))
          } catch (err) {
            if (err instanceof NotFoundError) throw new HttpProblem(404, 'not_found', 'Allocation not found.')
            if (err instanceof ValidationError) throw invalid(err.message)
            if (err instanceof ConstraintError) throw new HttpProblem(409, 'expectation_conflict', err.message)
            throw err
          }
        },
      )

      v1.post<{ Params: { id: string }; Body: { reason: string } }>(
        '/expectations/:id/cancel',
        { schema: { params: idParams, body: cancelExpectationBody }, preValidation: async (request) => onlyStrings(request.body, '') },
        async ({ tenantId, params, body }) => {
          try {
            const cancelled = await store.transaction((tx) => tx.cancelExpectation(tenantId, params.id, body.reason))
            return expectationJson(cancelled)
          } catch (err) {
            if (err instanceof NotFoundError) throw new HttpProblem(404, 'not_found', `No expectation ${params.id}.`)
            if (err instanceof ValidationError) throw invalid(err.message)
            throw err
          }
        },
      )

      v1.post<{ Params: { id: string }; Body: { reason: string; amount?: string; muxedId?: string | null; memo?: { type: 'text' | 'id'; value: string } | null; payers?: string[]; dueAt?: string | null; expiresAt?: string | null; metadata?: Record<string, string> } }>(
        '/expectations/:id/amend',
        { schema: { params: idParams, body: amendExpectationBody }, preValidation: async (request) => onlyStrings(request.body, '') },
        async ({ tenantId, params, body }) => {
          try {
            const { reason, ...rest } = body
            const changes: Mutable<ExpectationChanges> = {}
            if (rest.amount !== undefined) {
              const current = await store.getExpectation(tenantId, params.id)
              if (current === null) throw new HttpProblem(404, 'not_found', `No expectation ${params.id}.`)
              try { changes.amount = Money.parse(rest.amount, current.amount.asset, current.amount.decimals) } catch (err) {
                if (err instanceof PrecisionError) throw invalid(`amount: ${(err as Error).message}`)
                throw err
              }
            }
            if (rest.muxedId !== undefined) changes.muxedId = rest.muxedId === null ? null : uint64('muxedId', rest.muxedId)
            if (rest.memo !== undefined) {
              if (rest.memo === null) changes.memo = null
              else if (rest.memo.type === 'text') {
                if (Buffer.byteLength(rest.memo.value, 'utf8') > 28) throw invalid('memo.value must fit in a text memo: 28 bytes.')
                changes.memo = { type: 'text', value: rest.memo.value }
              } else if (rest.memo.type === 'id') {
                if (!new RegExp(UINT64).test(rest.memo.value)) throw invalid('memo.value must be a whole number for an id memo.')
                changes.memo = { type: 'id', value: uint64('memo.value', rest.memo.value) }
              } else {
                if (!/^[0-9a-f]{64}$/.test(rest.memo.value)) throw invalid('memo.value must be a 64-character lowercase hex hash.')
                changes.memo = { type: 'hash', value: rest.memo.value }
              }
            }
            if (rest.payers !== undefined) changes.payers = rest.payers
            if (rest.dueAt !== undefined) changes.dueAt = rest.dueAt === null ? null : new Date(rest.dueAt)
            if (rest.expiresAt !== undefined) changes.expiresAt = rest.expiresAt === null ? null : new Date(rest.expiresAt)
            if (rest.metadata !== undefined) changes.metadata = rest.metadata
            const amended = await store.transaction((tx) => tx.amendExpectation(tenantId, params.id, changes, reason))
            return expectationJson(amended)
          } catch (err) {
            if (err instanceof NotFoundError) throw new HttpProblem(404, 'not_found', `No expectation ${params.id}.`)
            if (err instanceof ValidationError) throw invalid(err.message)
            throw err
          }
        },
      )

      v1.get<{ Querystring: Paging & { status?: ExceptionStatus; code?: ExceptionCode; movementId?: string; expectationId?: string } }>(
        '/exceptions',
        { schema: { querystring: query.exceptions } },
        async ({ tenantId, query: q }) =>
          page(
            await store.listExceptions({
              tenantId,
              limit: q.limit,
              ...after(q),
              ...(q.status === undefined ? {} : { status: q.status }),
              ...(q.code === undefined ? {} : { code: q.code }),
              ...(q.movementId === undefined ? {} : { movementId: q.movementId }),
              ...(q.expectationId === undefined ? {} : { expectationId: q.expectationId }),
            }),
            q.limit,
            exceptionJson,
          ),
      )

      v1.get<{ Params: { id: string } }>('/exceptions/:id', { schema: { params: idParams } }, async ({ tenantId, params }) => {
        const exception = await store.getException(tenantId, params.id)
        if (exception === null) throw new HttpProblem(404, 'not_found', `No exception ${params.id}.`)
        const movement = exception.movementId ? await store.getMovement(tenantId, exception.movementId) : null
        const expectation = exception.expectationId ? await store.getExpectation(tenantId, exception.expectationId) : null
        return {
          exception: exceptionJson(exception),
          movement: movement ? movementJson(movement) : null,
          expectation: expectation ? expectationJson(expectation) : null,
        }
      })

      v1.get<{ Querystring: Paging & { type?: string } }>('/events', { schema: { querystring: query.events } }, async ({ tenantId, query: q }) => {
        const types = q.type === undefined ? null : parseEventTypes(q.type)
        if (q.type !== undefined && types === null) throw new HttpProblem(400, 'invalid_request', `Unknown event type in type=${q.type}.`)
        try {
          const rows = types === null ? await store.listEvents({ tenantId, limit: q.limit, ...after(q) }) : await listEventsOfTypes(store, { tenantId, limit: q.limit, types, ...after(q) })
          return page(rows, q.limit, outboxEventJson)
        } catch (err) {
          if (err instanceof EventHistoryPrunedError) {
            throw new HttpProblem(
              410,
              'event_history_pruned',
              `Event history through sequence ${err.prunedThrough} was pruned; resume after that sequence.`,
            )
          }
          throw err
        }
      })

      // ---- Webhook delivery status and replay (issue #89) -----------------

      v1.get('/webhooks', async ({ tenantId }) => {
        const consumers = await store.listDeliveryConsumers(tenantId)
        const statuses = await Promise.all(consumers.map((consumer) => getConsumerStatus(store, tenantId, consumer)))
        return { data: statuses.map(consumerStatusJson) }
      })

      v1.get<{ Params: { consumer: string } }>(
        '/webhooks/:consumer/status',
        { schema: { params: consumerParams } },
        async ({ tenantId, params }) => consumerStatusJson(await getConsumerStatus(store, tenantId, params.consumer)),
      )

      v1.get<{ Params: { consumer: string }; Querystring: Paging & { outcome?: 'success' | 'failure' } }>(
        '/webhooks/:consumer/attempts',
        { schema: { params: consumerParams, querystring: query.webhookAttempts } },
        async ({ tenantId, params, query: q }) =>
          page(
            await store.listDeliveryAttempts({
              tenantId,
              consumer: params.consumer,
              limit: q.limit,
              ...(q.after === undefined ? {} : { beforeSeq: q.after }),
              ...(q.outcome === undefined ? {} : { outcome: q.outcome }),
            }),
            q.limit,
            deliveryAttemptJson,
          ),
      )

      v1.post<{ Params: { consumer: string }; Body: { expectedSeq: number; toSeq: number; actor: string } }>(
        '/webhooks/:consumer/replay',
        { schema: { params: consumerParams, body: replayBody } },
        async ({ tenantId, params, body }) => {
          try {
            return rewindJson(
              await rewindConsumer(store, {
                tenantId,
                consumer: params.consumer,
                expectedSeq: body.expectedSeq,
                toSeq: body.toSeq,
                actor: body.actor,
                at: new Date(),
              }),
            )
          } catch (err) {
            if (err instanceof EventHistoryPrunedError) {
              throw new HttpProblem(
                410,
                'event_history_pruned',
                `Event history through sequence ${err.prunedThrough} was pruned; resume after that sequence.`,
              )
            }
            throw err
          }
        },
      )

      v1.post<{ Params: { id: string }; Body: ExceptionDecision }>(
        '/exceptions/:id/resolve',
        { schema: { params: idParams, body: resolveBody }, preValidation: async (request) => onlyStrings(request.body, '') },
        async ({ tenantId, params, body }) => {
          try {
            return resolutionJson(await decideException({ store, tenantId, exceptionId: params.id, decision: body }))
          } catch (err) {
            if (err instanceof NotFoundError) {
              if (err.entity === 'exception') throw new HttpProblem(404, 'not_found', `No exception ${params.id}.`)
              throw new HttpProblem(422, 'invalid_resolution', `No ${err.entity} ${err.id}.`)
            }
            if (err instanceof ValidationError || err instanceof PrecisionError) throw new HttpProblem(422, 'invalid_resolution', err.message)
            if (err instanceof ConstraintError) throw new HttpProblem(409, 'resolution_refused', err.message)
            throw err
          }
        },
      )

      v1.post<{ Body: { mode: 'atomic' | 'row'; decisions: { exceptionId: string; decision: ExceptionDecision }[] } }>(
        '/exceptions/resolve',
        { bodyLimit: 2 * 1024 * 1024, schema: { body: batchResolveBody }, preValidation: async (request) => onlyStrings(request.body, '') },
        async ({ tenantId, body }, reply) => {
          try {
            const report = await decideExceptions({ store, tenantId, mode: body.mode, decisions: body.decisions })
            if (report.errors > 0 && report.mode === 'row') reply.code(207)
            return {
              mode: report.mode,
              applied: report.applied,
              errors: report.errors,
              results: report.results.map((r) => ({
                index: r.index,
                exceptionId: r.exceptionId,
                result: r.result ? resolutionJson(r.result) : null,
                error: r.error ?? null,
              })),
            }
          } catch (err) {
            if (err instanceof ValidationError || err instanceof PrecisionError) throw new HttpProblem(422, 'invalid_resolution', err.message)
            throw err
          }
        },
      )

      const dates = (q: { from?: string; to?: string }) => ({
        ...(q.from === undefined ? {} : { effectiveFrom: new Date(q.from) }),
        ...(q.to === undefined ? {} : { effectiveBefore: new Date(q.to) }),
      })
      const entityFilter = (q: { entityId?: string }) =>
        q.entityId === undefined ? {} : { entityId: q.entityId }

      v1.get<{ Querystring: Paging & { from?: string; to?: string; entityId?: string } }>(
        '/journal',
        { schema: { querystring: query.journal } },
        async ({ tenantId, query: q }) =>
          page(await store.listJournalEntries({ tenantId, limit: q.limit, ...after(q), ...dates(q), ...entityFilter(q) }), q.limit, journalEntryJson),
      )

      v1.get<{
        Querystring: Paging & { account?: string; network?: string; status?: ClaimableStatus; all?: string }
      }>(
        '/claimable-balances',
        { schema: { querystring: query.claimableBalances } },
        async ({ tenantId, query: q }) => {
          const showAll = q.all === 'true'
          const collected: Array<
            ReturnType<typeof claimableBalanceJson> & {
              readonly matchingExpectation: {
                readonly id: string
                readonly reference: string
                readonly amount: string
                readonly asset: string
                readonly status: ExpectationStatus
              } | null
            }
          > = []
          const relevantCache = new Map<string, ReadonlySet<AssetId>>()
          const openExpectationsCache = new Map<string, Awaited<ReturnType<typeof store.listExpectations>>>()
          const matchingFor = async (account: string, memo: Memo | null) => {
            if (memo === null) return null
            let open = openExpectationsCache.get(account)
            if (open === undefined) {
              open = await store.listExpectations({ tenantId, account, status: ['open', 'partially_paid'] })
              openExpectationsCache.set(account, open)
            }
            if (memo.type === 'text') {
              const norm = normalizeReference(memo.value)
              if (norm === '') return null
              const match = open.find((e) => normalizeReference(e.reference) === norm || (e.memo?.type === 'text' && normalizeReference(e.memo.value) === norm))
              return match ? { id: match.id, reference: match.reference, amount: match.amount.toString(), asset: match.amount.asset, status: match.status } : null
            }
            if (memo.type === 'id') {
              const match = open.find((e) => e.muxedId === memo.value || (e.memo?.type === 'id' && e.memo.value === memo.value))
              return match ? { id: match.id, reference: match.reference, amount: match.amount.toString(), asset: match.amount.asset, status: match.status } : null
            }
            if (memo.type === 'hash') {
              const match = open.find((e) => e.memo?.type === 'hash' && e.memo.value === memo.value)
              return match ? { id: match.id, reference: match.reference, amount: match.amount.toString(), asset: match.amount.asset, status: match.status } : null
            }
            return null
          }
          let cursor = q.after
          let more = false
          for (;;) {
            const batch = await store.listClaimableBalances({
              tenantId,
              limit: q.limit,
              ...(cursor === undefined ? {} : { afterSeq: cursor }),
              ...(q.account === undefined ? {} : { account: q.account }),
              ...(q.network === undefined ? {} : { network: q.network }),
              ...(q.status === undefined ? {} : { status: [q.status] }),
            })
            if (batch.length === 0) break
            for (const row of batch) {
              if (!showAll) {
                let rel = relevantCache.get(row.account)
                if (rel === undefined) {
                  rel = await relevantAssets(store, tenantId, row.account)
                  relevantCache.set(row.account, rel)
                }
                if (!rel.has(row.asset)) continue
              }
              if (collected.length >= q.limit) {
                more = true
                break
              }
              collected.push({
                ...claimableBalanceJson(row),
                matchingExpectation: await matchingFor(row.account, row.memo),
              })
            }
            if (more || batch.length < q.limit) break
            cursor = batch[batch.length - 1]!.seq
          }
          return {
            data: collected,
            next: collected.length === q.limit && (more || collected.length > 0) ? collected[collected.length - 1]!.seq : null,
          }
        },
      )

      v1.get<{ Querystring: { network?: string; limit?: number } }>(
        '/tokens',
        { schema: { querystring: query.tokens } },
        async ({ query: q }) => {
          const tokens = await store.listTokenRegistrations({
            ...(q.network === undefined ? {} : { network: q.network }),
            ...(q.limit === undefined ? {} : { limit: q.limit }),
          })
          return { data: tokens.map(tokenJson) }
        },
      )

      v1.post<{ Body: { network: string; asset: string; decimals: number; canonicalAsset?: string; contractId?: string; symbol?: string; name?: string } }>(
        '/tokens',
        { schema: { body: createTokenBody } },
        async ({ body }, reply) => {
          try {
            const parsedAsset = parseAsset(body.asset)
            const canonical = body.canonicalAsset === undefined ? null : parseAsset(body.canonicalAsset)
            const passphrase = passphraseOf(body.network)
            const derivedSac = !isNative(parsedAsset) && !isContractAsset(parsedAsset) && passphrase !== null
              ? contractIdOf(parsedAsset, passphrase)
              : null
            const reg = await store.transaction(async (tx) => {
              const saved = await tx.upsertTokenRegistration({
                network: body.network,
                asset: parsedAsset,
                canonicalAsset: canonical,
                contractId: body.contractId ?? derivedSac,
                decimals: body.decimals,
                symbol: body.symbol ?? null,
                name: body.name ?? null,
              })
              if (derivedSac !== null) {
                await tx.upsertTokenRegistration({
                  network: body.network,
                  asset: contractAsset(derivedSac),
                  canonicalAsset: parsedAsset,
                  contractId: derivedSac,
                  decimals: body.decimals,
                  symbol: body.symbol ?? null,
                  name: body.name ?? null,
                })
              }
              return saved
            })
            return reply.code(201).send(tokenJson(reg))
          } catch (err) {
            if (err instanceof InvalidAssetError || err instanceof ValidationError) {
              throw invalid(err.message)
            }
            throw err
          }
        },
      )

      v1.post<{ Body: PostJournalBody }>(
        '/journal',
        { schema: { body: postJournalBody }, preValidation: async (request) => onlyStrings(request.body, '') },
        async ({ tenantId, body }, reply) => {
          try {
            const lines = await Promise.all(body.lines.map(async (l) => {
              const resolved = await resolveAssetForAmount(store, l.asset)
              const amount = Money.parse(l.amount, resolved.asset, resolved.decimals)
              return {
                account: l.account,
                role: l.role,
                side: l.side,
                amount,
              }
            }))
            const entry = await postManualEntry({
              store,
              tenantId,
              description: body.description,
              reason: body.reason,
              ...(body.note !== undefined ? { note: body.note } : {}),
              ...(body.postedBy !== undefined ? { postedBy: body.postedBy } : {}),
              ...(body.effectiveAt !== undefined ? { effectiveAt: new Date(body.effectiveAt) } : {}),
              lines,
            })
            reply.status(201)
            return journalEntryJson(entry)
          } catch (err) {
            if (err instanceof ValidationError || err instanceof PrecisionError || err instanceof InvalidAssetError || err instanceof UnregisteredTokenError) {
              throw new HttpProblem(422, 'invalid_request', err.message)
            }
            if (err instanceof ConstraintError) {
              if (err.constraint === 'journal_cash_without_movement' || err.constraint === 'journal_unbalanced' || err.constraint === 'journal_manual_slot') {
                throw new HttpProblem(422, 'invalid_request', err.message)
              }
              if (err.constraint === 'journal_posting_conflict' || err.constraint === 'journal_period_closed') {
                throw new HttpProblem(409, 'resolution_refused', err.message)
              }
              throw new HttpProblem(409, 'resolution_refused', err.message)
            }
            throw err
          }
        },
      )

      v1.post<{
        Params: { id: string }
        Body: { reason: string; note?: string; postedBy?: string; effectiveAt?: string }
      }>(
        '/journal/:id/reverse',
        { schema: { params: idParams, body: reverseJournalBody } },
        async ({ tenantId, params, body }, reply) => {
          try {
            const entry = await reverseManualEntry({
              store,
              tenantId,
              entryId: params.id,
              reason: body.reason,
              ...(body.note !== undefined ? { note: body.note } : {}),
              ...(body.postedBy !== undefined ? { postedBy: body.postedBy } : {}),
              ...(body.effectiveAt !== undefined ? { effectiveAt: new Date(body.effectiveAt) } : {}),
            })
            reply.status(201)
            return journalEntryJson(entry)
          } catch (err) {
            if (err instanceof NotFoundError) throw new HttpProblem(404, 'not_found', err.message)
            if (err instanceof ConstraintError && err.constraint === 'journal_already_reversed') {
              throw new HttpProblem(409, 'journal_already_reversed', err.message)
            }
            if (err instanceof ValidationError || err instanceof PrecisionError || err instanceof InvalidAssetError) {
              throw new HttpProblem(422, 'invalid_request', err.message)
            }
            if (err instanceof ConstraintError) throw new HttpProblem(422, 'invalid_request', err.message)
            throw err
          }
        },
      )

      v1.get<{ Querystring: { from?: string; to?: string; entityId?: string; inReportingCurrency?: boolean; dimension?: string | string[] } }>(
        '/journal.csv',
        { schema: { querystring: query.journalCsv } },
        async ({ tenantId, query: q }, reply) => {
          const { effectiveFrom, effectiveBefore } = dates(q)
          const rows = journalCsvRows({
            store,
            tenantId,
            ...(effectiveFrom === undefined ? {} : { from: effectiveFrom }),
            ...(effectiveBefore === undefined ? {} : { to: effectiveBefore }),
            ...entityFilter(q),
            ...(q.inReportingCurrency === true ? { inReportingCurrency: true } : {}),
            ...(q.dimension === undefined
              ? {}
              : { dimensions: Array.isArray(q.dimension) ? q.dimension : [q.dimension] }),
          })
          return reply
            .type('text/csv; charset=utf-8')
            .header('content-disposition', 'attachment; filename="journal.csv"')
            .send(Readable.from(rows))
        },
      )

      // ---- Reports (issue #56, #57) ----------------------------------------

      const consolidatedFlag = (q: { consolidated?: string }) =>
        q.consolidated === 'true' ? { consolidated: true } : {}
      const consolidatedQuery = {
        consolidated: { type: 'string', enum: ['true', 'false'], description: 'Eliminate matched due-to/due-from amounts between entities (issue #218).' },
      } as const
      /** One refusal for both reports: consolidation covers the whole group, so an entity filter cannot apply (issue #218). */
      const refuseConsolidatedWithEntity = (q: { consolidated?: string; entityId?: string }) => {
        if (q.consolidated === 'true' && q.entityId !== undefined) {
          throw new HttpProblem(400, 'invalid_request', 'consolidated=true reports the whole group and cannot be combined with entityId.')
        }
      }

      v1.get<{ Querystring: { asOf?: string; knownAt?: string; entityId?: string; consolidated?: string; by?: string } }>(
        '/reports/trial-balance',
        {
          schema: {
            querystring: {
              type: 'object',
              additionalProperties: false,
              properties: {
                asOf: { type: 'string', format: 'date-time' },
                knownAt: { type: 'string', format: 'date-time' },
                entityId: { type: 'string', minLength: 1, maxLength: 100 },
                ...consolidatedQuery,
                by: { type: 'string', minLength: 1, maxLength: 100 },
              },
            },
          },
        },
        async ({ tenantId, query: q }) => {
          refuseConsolidatedWithEntity(q)
          const asOf = q.asOf !== undefined ? new Date(q.asOf) : undefined
          const knownAt = q.knownAt !== undefined ? new Date(q.knownAt) : undefined
          const report = await trialBalance({ store, tenantId, ...(asOf !== undefined ? { asOf } : {}), ...(knownAt !== undefined ? { knownAt } : {}), ...(q.by === undefined ? {} : { by: q.by }), ...entityFilter(q), ...consolidatedFlag(q) })
          return {
            balanced: report.balanced,
            consolidated: report.consolidated,
            eliminations: report.eliminations.map(eliminationJson),
            assetTotals: report.assetTotals.map((t) => ({ asset: t.asset, net: t.net.toString() })),
            lines: report.lines.map((l) => ({
              account: l.account,
              ...(q.by === undefined ? {} : { dimension: l.dimension ?? '' }),
              asset: l.asset,
              totalDebits: l.totalDebits.toString(),
              totalCredits: l.totalCredits.toString(),
              netBalance: l.netBalance.toString(),
            })),
          }
        },
      )

      v1.get<{ Querystring: { account: string; asset: string; from?: string; to?: string; knownAt?: string; entityId?: string } }>(
        '/reports/ledger',
        {
          schema: {
            querystring: {
              type: 'object',
              required: ['account', 'asset'],
              additionalProperties: false,
              properties: {
                account: { type: 'string' },
                asset: { type: 'string' },
                from: { type: 'string', format: 'date-time' },
                to: { type: 'string', format: 'date-time' },
                knownAt: { type: 'string', format: 'date-time' },
                entityId: { type: 'string', minLength: 1, maxLength: 100 },
              },
            },
          },
        },
        async ({ tenantId, query: q }) => {
          const from = q.from !== undefined ? new Date(q.from) : undefined
          const to = q.to !== undefined ? new Date(q.to) : undefined
          const knownAt = q.knownAt !== undefined ? new Date(q.knownAt) : undefined
          const ledger = await accountLedger({
            store,
            tenantId,
            account: q.account,
            asset: q.asset,
            ...(from === undefined ? {} : { from }),
            ...(to === undefined ? {} : { to }),
            ...(knownAt === undefined ? {} : { knownAt }),
            ...entityFilter(q),
          })
          return {
            account: ledger.account,
            asset: ledger.asset,
            openingBalance: ledger.openingBalance.toString(),
            closingBalance: ledger.closingBalance.toString(),
            lines: ledger.lines.map((l) => ({
              entryId: l.entryId,
              seq: l.seq,
              kind: l.kind,
              effectiveAt: l.effectiveAt.toISOString(),
              postedAt: l.postedAt.toISOString(),
              description: l.description,
              side: l.side,
              amount: l.amount.toString(),
              asset: l.amount.asset,
              movementId: l.movementId,
              runningBalance: l.runningBalance.toString(),
            })),
          }
        },
      )

      v1.get<{ Querystring: { asOf?: string; knownAt?: string; entityId?: string; consolidated?: string } }>(
        '/reports/balance-sheet',
        {
          schema: {
            querystring: {
              type: 'object',
              additionalProperties: false,
              properties: {
                asOf: { type: 'string', format: 'date-time' },
                knownAt: { type: 'string', format: 'date-time' },
                entityId: { type: 'string', minLength: 1, maxLength: 100 },
                ...consolidatedQuery,
              },
            },
          },
        },
        async ({ tenantId, query: q }) => {
          refuseConsolidatedWithEntity(q)
          const asOf = q.asOf !== undefined ? new Date(q.asOf) : undefined
          const knownAt = q.knownAt !== undefined ? new Date(q.knownAt) : undefined
          const bs = await balanceSheet({ store, tenantId, ...(asOf !== undefined ? { asOf } : {}), ...(knownAt !== undefined ? { knownAt } : {}), ...entityFilter(q), ...consolidatedFlag(q) })
          return {
            asOf: bs.asOf?.toISOString() ?? null,
            balanced: bs.balanced,
            consolidated: bs.consolidated,
            eliminations: bs.eliminations.map(eliminationJson),
            currentEarnings: bs.currentEarnings.map((e) => ({ asset: e.asset, amount: e.amount.toString() })),
            sections: bs.sections.map((s) => ({
              kind: s.kind,
              accounts: s.accounts.map((a) => ({ account: a.account, asset: a.asset, balance: a.balance.toString() })),
            })),
          }
        },
      )

      v1.get<{ Querystring: { asOf?: string } }>(
        '/reports/intercompany',
        {
          schema: {
            querystring: {
              type: 'object',
              additionalProperties: false,
              properties: {
                asOf: { type: 'string', format: 'date-time' },
              },
            },
          },
        },
        async ({ tenantId, query: q }) => {
          const asOf = q.asOf !== undefined ? new Date(q.asOf) : undefined
          const report = await intercompanyReport({ store, tenantId, ...(asOf !== undefined ? { asOf } : {}) })
          return intercompanyReportJson(report)
        },
      )

      v1.get<{ Querystring: { from?: string; to?: string; knownAt?: string; entityId?: string } }>(
        '/reports/income',
        {
          schema: {
            querystring: {
              type: 'object',
              additionalProperties: false,
              properties: {
                from: { type: 'string', format: 'date-time' },
                to: { type: 'string', format: 'date-time' },
                knownAt: { type: 'string', format: 'date-time' },
                entityId: { type: 'string', minLength: 1, maxLength: 100 },
              },
            },
          },
        },
        async ({ tenantId, query: q }) => {
          const from = q.from !== undefined ? new Date(q.from) : undefined
          const to = q.to !== undefined ? new Date(q.to) : undefined
          const knownAt = q.knownAt !== undefined ? new Date(q.knownAt) : undefined
          const stmt = await incomeStatement({
            store,
            tenantId,
            ...(from === undefined ? {} : { from }),
            ...(to === undefined ? {} : { to }),
            ...(knownAt === undefined ? {} : { knownAt }),
            ...entityFilter(q),
          })
          return {
            from: stmt.from?.toISOString() ?? null,
            to: stmt.to?.toISOString() ?? null,
            netResult: stmt.netResult.map((r) => ({ asset: r.asset, amount: r.amount.toString() })),
            lines: stmt.lines.map((l) => ({
              account: l.account,
              kind: l.kind,
              asset: l.asset,
              amount: l.amount.toString(),
            })),
          }
        },
      )

      v1.get<{ Querystring: { asOf?: string; buckets?: string; entityId?: string } }>(
        '/reports/aging',
        {
          schema: {
            querystring: {
              type: 'object',
              additionalProperties: false,
              properties: {
                asOf: { type: 'string', format: 'date-time' },
                buckets: { type: 'string' },
                entityId: { type: 'string', minLength: 1, maxLength: 100 },
              },
            },
          },
        },
        async ({ tenantId, query: q }, reply) => {
          const asOf = q.asOf !== undefined ? new Date(q.asOf) : undefined
          const buckets = q.buckets !== undefined
            ? q.buckets.split(',').map((s) => { const n = parseInt(s.trim(), 10); if (isNaN(n)) throw new HttpProblem(400, 'invalid_request', `buckets: ${s} is not an integer`); return n })
            : undefined
          try {
            const report = await agingReport({
              store,
              tenantId,
              ...(asOf !== undefined ? { asOf } : {}),
              ...(buckets !== undefined ? { buckets } : {}),
              ...entityFilter(q),
            })
            return {
              tenantId: report.tenantId,
              asOf: report.asOf.toISOString(),
              buckets: [...report.buckets],
              receivables: {
                items: report.receivables.items.map((i) => ({
                  expectationId: i.expectationId,
                  reference: i.reference,
                  account: i.account,
                  direction: i.direction,
                  asset: i.asset,
                  originalAmount: i.originalAmount.toString(),
                  remainingAmount: i.remainingAmount.toString(),
                  dueAt: i.dueAt?.toISOString() ?? null,
                  daysPastDue: i.daysPastDue,
                  bucket: i.bucket,
                })),
                byAsset: report.receivables.byAsset.map((a) => ({
                  asset: a.asset,
                  totalRemaining: a.totalRemaining.toString(),
                  buckets: a.buckets.map((b) => ({ bucket: b.bucket, count: b.count, total: b.total.toString() })),
                })),
              },
              payables: {
                items: report.payables.items.map((i) => ({
                  expectationId: i.expectationId,
                  reference: i.reference,
                  account: i.account,
                  direction: i.direction,
                  asset: i.asset,
                  originalAmount: i.originalAmount.toString(),
                  remainingAmount: i.remainingAmount.toString(),
                  dueAt: i.dueAt?.toISOString() ?? null,
                  daysPastDue: i.daysPastDue,
                  bucket: i.bucket,
                })),
                byAsset: report.payables.byAsset.map((a) => ({
                  asset: a.asset,
                  totalRemaining: a.totalRemaining.toString(),
                  buckets: a.buckets.map((b) => ({ bucket: b.bucket, count: b.count, total: b.total.toString() })),
                })),
              },
              unexplainedMoney: {
                items: report.unexplainedMoney.items.map((i) => ({
                  movementId: i.movementId,
                  occurredAt: i.occurredAt.toISOString(),
                  account: i.account,
                  role: i.role,
                  asset: i.asset,
                  amount: i.amount.toString(),
                  daysSinceMovement: i.daysSinceMovement,
                  bucket: i.bucket,
                  exceptionCode: i.exceptionCode,
                })),
                byRoleAndAsset: report.unexplainedMoney.byRoleAndAsset.map((g) => ({
                  role: g.role,
                  asset: g.asset,
                  total: g.total.toString(),
                  buckets: g.buckets.map((b) => ({ bucket: b.bucket, count: b.count, total: b.total.toString() })),
                })),
              },
            }
          } catch (err) {
            if (err instanceof AgingHistoryPrunedError) {
              return reply.status(422).send({
                type: 'aging_history_pruned',
                title: 'Event history pruned',
                detail: err.message,
                prunedThrough: err.prunedThrough,
                earliestSafeAsOf: err.earliestSafeAsOf?.toISOString() ?? null,
              })
            }
            throw err
          }
        },
      )

      v1.get<{ Querystring: { asOf?: string; knownAt: string; knownAtBefore?: string; entityId?: string } }>(
        '/reports/changes',
        {
          schema: {
            querystring: {
              type: 'object',
              required: ['knownAt'],
              additionalProperties: false,
              properties: {
                asOf: { type: 'string', format: 'date-time' },
                knownAt: { type: 'string', format: 'date-time' },
                knownAtBefore: { type: 'string', format: 'date-time' },
                entityId: { type: 'string', minLength: 1, maxLength: 100 },
              },
            },
          },
        },
        async ({ tenantId, query: q }) => {
          const asOf = q.asOf !== undefined ? new Date(q.asOf) : undefined
          const knownAt = new Date(q.knownAt)
          const knownAtBefore = q.knownAtBefore !== undefined ? new Date(q.knownAtBefore) : undefined
          const result = await reportChanges({
            store,
            tenantId,
            knownAt,
            ...(asOf !== undefined ? { asOf } : {}),
            ...(knownAtBefore !== undefined ? { knownAtBefore } : {}),
            ...entityFilter(q),
          })
          return {
            knownAtBefore: result.knownAtBefore?.toISOString() ?? null,
            knownAt: result.knownAt.toISOString(),
            entries: result.entries.map((e) => ({
              id: e.id,
              seq: e.seq,
              kind: e.kind,
              postedAt: e.postedAt.toISOString(),
              effectiveAt: e.effectiveAt.toISOString(),
              description: e.description,
              movementId: e.movementId,
              accountEffects: Object.fromEntries(
                Object.entries(e.accountEffects).map(([k, v]) => [k, v.toString()]),
              ),
            })),
          }
        },
      )

      // ---- Accounting periods (issue #222) ----------------------------------

      v1.get('/periods', {}, async ({ tenantId }, reply) => {
        const history = await store.listJournalPeriodHistory(tenantId)
        return reply.send(history.map((a) => ({
          action: a.action,
          through: a.through?.toISOString() ?? null,
          note: a.note,
          reason: a.reason,
          acceptedOpen: a.acceptedOpen,
          blockerCounts: a.blockerCounts,
          at: a.at.toISOString(),
        })))
      })

      v1.get<{ Querystring: { through: string } }>(
        '/periods/check',
        { schema: { querystring: { type: 'object', required: ['through'], additionalProperties: false, properties: { through: { type: 'string', format: 'date-time' } } } } },
        async ({ tenantId, query: q }, reply) => {
          const through = new Date(q.through)
          const report = await checkPeriod({ store, tenantId, through })
          return reply.status(report.ok ? 200 : 422).send({
            ok: report.ok,
            through: report.through.toISOString(),
            pendingMovements: report.pendingMovements,
            openExceptions: report.openExceptions,
            syncBehind: { count: report.syncBehind.count, accounts: report.syncBehind.accounts },
            unpostedMovements: report.unpostedMovements,
            openMoney: report.openMoney,
          })
        },
      )

      v1.post<{ Body: { through: string; note?: string; acceptOpen?: string } }>(
        '/periods/close',
        {
          schema: {
            body: {
              type: 'object',
              additionalProperties: false,
              required: ['through'],
              properties: {
                through: { type: 'string', format: 'date-time' },
                note: { type: 'string', minLength: 1, maxLength: 2000 },
                acceptOpen: { type: 'string', minLength: 1, maxLength: 2000 },
              },
            },
          },
        },
        async ({ tenantId, body }, reply) => {
          try {
            await closePeriod({
              store,
              tenantId,
              through: new Date(body.through),
              ...(body.note !== undefined ? { note: body.note } : {}),
              ...(body.acceptOpen !== undefined ? { acceptOpen: body.acceptOpen } : {}),
            })
            return reply.status(200).send({ closed: true, through: body.through })
          } catch (err) {
            if (err instanceof ConstraintError && err.constraint === 'journal_period_has_blockers') {
              throw new HttpProblem(422, 'journal_period_has_blockers', err.message)
            }
            if (err instanceof ConstraintError && err.constraint === 'journal_period_backwards') {
              throw new HttpProblem(409, 'journal_period_backwards', err.message)
            }
            throw err
          }
        },
      )

      v1.post<{ Body: { reason: string } }>(
        '/periods/reopen',
        {
          schema: {
            body: {
              type: 'object',
              additionalProperties: false,
              required: ['reason'],
              properties: { reason: { type: 'string', minLength: 1, maxLength: 2000 } },
            },
          },
        },
        async ({ tenantId, body }, reply) => {
          try {
            await reopenPeriod({ store, tenantId, reason: body.reason })
            return reply.status(200).send({ reopened: true, reason: body.reason })
          } catch (err) {
            if (err instanceof ConstraintError && err.constraint === 'journal_period_not_closed') {
              throw new HttpProblem(409, 'journal_period_not_closed', err.message)
            }
            throw err
          }
        },
      )

      // ---- Account migration (issue #55) ------------------------------------

      v1.post<{ Body: { from: string; to: string; note?: string; effectiveAt?: string } }>(
        '/chart/move',
        {
          schema: {
            body: {
              type: 'object',
              additionalProperties: false,
              required: ['from', 'to'],
              properties: {
                from: { type: 'string', minLength: 1, maxLength: 256 },
                to: { type: 'string', minLength: 1, maxLength: 256 },
                note: { type: 'string', minLength: 1, maxLength: 2000 },
                effectiveAt: { type: 'string', format: 'date-time' },
              },
            },
          },
          preValidation: async (request) => {
            if (typeof (request.body as Record<string, unknown>)?.from !== 'string' ||
                typeof (request.body as Record<string, unknown>)?.to !== 'string') {
              throw new HttpProblem(400, 'invalid_request', 'body.from and body.to must be strings.')
            }
          },
        },
        async ({ tenantId, body }) => {
          try {
            const result = await moveAccount({
              store,
              tenantId,
              from: body.from,
              to: body.to,
              ...(body.note !== undefined ? { note: body.note } : {}),
              ...(body.effectiveAt !== undefined ? { effectiveAt: new Date(body.effectiveAt) } : {}),
            })
            return { moved: result.moved, assets: result.assets }
          } catch (err) {
            if (err instanceof Error && err.message.includes('cash account')) {
              throw new HttpProblem(422, 'invalid_request', err.message)
            }
            if (err instanceof ConstraintError && err.constraint === 'journal_period_closed') {
              throw new HttpProblem(409, 'resolution_refused', err.message)
            }
            throw err
          }
        },
      )

      // ---- Wallet balance limits (issue #181) ------------------------------

      v1.get<{ Querystring: { account?: string; asset?: string } }>(
        '/limits',
        { schema: { querystring: walletLimitsQuery } },
        async ({ tenantId, query: q }) => {
          let assetId: AssetId | undefined
          if (q.asset !== undefined) {
            try {
              assetId = q.asset === 'native' ? NATIVE : parseAsset(q.asset)
            } catch (err) {
              if (err instanceof InvalidAssetError) {
                throw new HttpProblem(400, 'invalid_request', `asset must be "native" or CODE:ISSUER: ${err.message}`)
              }
              throw err
            }
          }
          const limits = await store.listWalletLimits({
            tenantId,
            ...(q.account === undefined ? {} : { account: q.account }),
            ...(assetId === undefined ? {} : { asset: assetId }),
          })
          return { data: limits.map(walletLimitJson) }
        },
      )

      const upsertLimit = async (
        tenantId: string,
        body: { account: string; asset: string; minAmount?: string | null; maxAmount?: string | null },
      ) => {
        let assetId: AssetId
        try {
          assetId = body.asset === 'native' ? NATIVE : parseAsset(body.asset)
        } catch (err) {
          if (err instanceof InvalidAssetError) {
            throw new HttpProblem(422, 'invalid_expectation', `asset must be "native" or CODE:ISSUER: ${err.message}`)
          }
          throw err
        }
        let minAmount: Money | null = null
        let maxAmount: Money | null = null
        try {
          if (body.minAmount != null) minAmount = Money.parse(body.minAmount, assetId)
          if (body.maxAmount != null) maxAmount = Money.parse(body.maxAmount, assetId)
        } catch (err) {
          if (err instanceof PrecisionError) throw new HttpProblem(422, 'invalid_expectation', err.message)
          throw err
        }
        const saved = await store.transaction((tx) =>
          tx.setWalletLimit({ tenantId, account: body.account, asset: assetId, minAmount, maxAmount }),
        )
        return walletLimitJson(saved)
      }

      v1.put<{ Body: { account: string; asset: string; minAmount?: string | null; maxAmount?: string | null } }>(
        '/limits',
        { schema: { body: walletLimitBody } },
        async ({ tenantId, body }) => upsertLimit(tenantId, body),
      )

      v1.post<{ Body: { account: string; asset: string; minAmount?: string | null; maxAmount?: string | null } }>(
        '/limits',
        { schema: { body: walletLimitBody } },
        async ({ tenantId, body }) => upsertLimit(tenantId, body),
      )

      v1.delete<{ Querystring: { account: string; asset: string } }>(
        '/limits',
        { schema: { querystring: removeWalletLimitQuery } },
        async ({ tenantId, query: q }, reply) => {
          let assetId: AssetId
          try {
            assetId = q.asset === 'native' ? NATIVE : parseAsset(q.asset)
          } catch (err) {
            if (err instanceof InvalidAssetError) {
              throw new HttpProblem(400, 'invalid_request', `asset must be "native" or CODE:ISSUER: ${err.message}`)
            }
            throw err
          }
          const removed = await store.transaction((tx) => tx.removeWalletLimit(tenantId, q.account, assetId))
          if (!removed) throw new HttpProblem(404, 'not_found', `No wallet limit for ${q.account} on ${assetId}.`)
          return reply.code(204).send()
        },
      )
      // ---- Entities & openings (issue #250) --------------------------------

      v1.get('/entities', async ({ tenantId }) => ({
        data: (await store.listEntities({ tenantId })).map(entityJson),
      }))

      v1.post<{ Body: { id: string; name: string } }>(
        '/entities',
        { schema: { body: entityBody } },
        async ({ tenantId, body }, reply) => {
          try {
            const created = await store.transaction((tx) => tx.insertEntity({ tenantId, id: body.id, name: body.name }))
            return reply.code(201).header('location', `/v1/entities/${created.id}`).send(entityJson(created))
          } catch (err) {
            if (err instanceof ConstraintError && err.constraint === 'entity_duplicate') {
              throw new HttpProblem(409, 'entity_exists', err.message)
            }
            if (err instanceof ValidationError) {
              throw new HttpProblem(400, 'invalid_request', err.message)
            }
            throw err
          }
        },
      )

      v1.get<{ Params: { id: string } }>(
        '/entities/:id/accounts',
        { schema: { params: idParams } },
        async ({ tenantId, params }) => {
          const entity = await store.getEntity(tenantId, params.id)
          if (entity === null) throw new HttpProblem(404, 'not_found', `No entity ${params.id}.`)
          const rows = await store.listAccountEntities({ tenantId, entityId: params.id })
          return { data: rows.map(accountEntityJson) }
        },
      )

      v1.post<{ Params: { id: string }; Body: { account: string; network?: string } }>(
        '/entities/:id/accounts',
        { schema: { params: idParams, body: entityAccountBody } },
        async (request, reply) => {
          const { tenantId, params, body } = request
          const network = body.network ?? 'testnet'
          try {
            const assigned = await store.transaction(async (tx) => {
              const entity = await tx.getEntity(tenantId, params.id)
              if (entity === null) throw new HttpProblem(404, 'not_found', `No entity ${params.id}.`)
              const existing = await tx.getAccountEntity(tenantId, network, body.account)
              if (existing !== null) {
                throw new HttpProblem(409, 'account_assigned', `Account ${body.account} on ${network} is already assigned to ${existing.entityId}.`)
              }
              return tx.assignAccountEntity({ tenantId, network, account: body.account, entityId: params.id })
            })
            request.auditSubjectId = params.id
            return reply.code(201).header('location', `/v1/entities/${params.id}/accounts`).send(accountEntityJson(assigned))
          } catch (err) {
            if (err instanceof ConstraintError && err.constraint === 'entity_unknown') {
              throw new HttpProblem(404, 'not_found', err.message)
            }
            throw err
          }
        },
      )

      v1.get<{ Querystring: { network?: string; account?: string; limit?: number } }>(
        '/openings',
        { schema: { querystring: query.openings } },
        async ({ tenantId, query: q }) => ({
          data: (
            await store.listAccountOpenings({
              tenantId,
              ...(q.network === undefined ? {} : { network: q.network }),
              ...(q.account === undefined ? {} : { account: q.account }),
              ...(q.limit === undefined ? {} : { limit: q.limit }),
            })
          ).map(accountOpeningJson),
        }),
      )

      // ---- Operator key management (issue #250) ----------------------------

      v1.get<{ Querystring: { tenant?: string } }>(
        '/operator/keys',
        { schema: { querystring: query.operatorKeys } },
        async ({ query: q }) => ({
          data: (await store.listApiKeys(q.tenant)).map(apiKeyJson),
        }),
      )

      v1.post<{ Body: { tenant: string; label: string; scopes: string[] } }>(
        '/operator/keys',
        { schema: { body: operatorKeyBody } },
        async ({ body }, reply) => {
          let valid: ReturnType<typeof validateNewKeyInput>
          try {
            valid = validateNewKeyInput(body, { allowOperator: false })
          } catch (err) {
            throw new HttpProblem(422, 'invalid_key', err instanceof Error ? err.message : 'Invalid API key request.')
          }
          const plain = generatePlainApiKey()
          const row = await store.transaction((tx) =>
            tx.insertApiKey({
              id: randomUUID(),
              tenantId: valid.tenant,
              label: valid.label,
              digest: keyDigest(plain),
              scopes: valid.scopes,
              createdAt: new Date(),
            }),
          )
          return reply
            .code(201)
            .header('location', `/v1/operator/keys/${row.id}`)
            .header('cache-control', 'no-store')
            .send({
              id: row.id,
              tenant: row.tenantId,
              label: row.label,
              scopes: [...row.scopes],
              key: plain,
              createdAt: row.createdAt.toISOString(),
            })
        },
      )

      v1.delete<{ Params: { id: string } }>(
        '/operator/keys/:id',
        { schema: { params: idParams } },
        async ({ params }) => {
          try {
            const revoked = await store.transaction((tx) => tx.revokeApiKey(params.id, new Date()))
            return apiKeyJson(revoked)
          } catch (err) {
            if (err instanceof NotFoundError) throw new HttpProblem(404, 'not_found', `No API key ${params.id}.`)
            throw err
          }
        },
      )

      // ---- Accounting & CSV exports (issue #251) ---------------------------

      v1.post<{
        Params: { format: string }
        Body: {
          from?: string
          to?: string
          entityId?: string
          account?: string
          asset?: string
          currency?: string
          ledger?: string
          includeUnmatched?: 'true' | 'false'
          accountMap?: Record<string, string>
          commodityMap?: Record<string, string>
        }
      }>(
        '/exports/:format',
        { bodyLimit: 1024 * 1024, schema: { body: exportBody } },
        async ({ tenantId, params, body }, reply) => {
          const fmt = params.format
          if (fmt !== 'quickbooks' && fmt !== 'xero' && fmt !== 'beancount' && fmt !== 'ofx') {
            throw new HttpProblem(400, 'invalid_request', `Unknown export format "${fmt}".`)
          }
          const b = body ?? {}
          const { effectiveFrom, effectiveBefore } = dates(b)
          if (fmt === 'ofx') {
            if (b.account === undefined) {
              throw new HttpProblem(422, 'invalid_export', 'ofx export requires account.')
            }
            const asset = b.asset === undefined ? NATIVE : parseAssetParam(b.asset)
            try {
              const statement = await walletStatement({
                store,
                tenantId,
                network: 'testnet',
                account: b.account,
                asset,
                ...(b.currency === undefined ? {} : { currencyCode: b.currency }),
                from: effectiveFrom ?? new Date(0),
                to: effectiveBefore ?? new Date(),
                ...entityFilter(b),
              })
              const ofx = renderOfx(statement)
              return reply
                .type('application/x-ofx; charset=utf-8')
                .header('content-disposition', 'attachment; filename="statement.ofx"')
                .send(ofx)
            } catch (err) {
              if (err instanceof Error) throw new HttpProblem(422, 'invalid_export', err.message)
              throw err
            }
          }

          let gen: AsyncGenerator<string>
          let contentType = 'text/csv; charset=utf-8'
          let filename = `${fmt}.csv`
          if (fmt === 'quickbooks') {
            if (b.accountMap === undefined) {
              throw new HttpProblem(422, 'invalid_export', 'quickbooks export requires accountMap.')
            }
            gen = journalQuickBooksRows({
              store,
              tenantId,
              accountMap: b.accountMap,
              ...(effectiveFrom === undefined ? {} : { from: effectiveFrom }),
              ...(effectiveBefore === undefined ? {} : { to: effectiveBefore }),
              ...entityFilter(b),
            })
          } else if (fmt === 'xero') {
            if (b.accountMap === undefined) {
              throw new HttpProblem(422, 'invalid_export', 'xero export requires accountMap.')
            }
            gen = journalXeroRows({
              store,
              tenantId,
              accountMap: b.accountMap,
              ...(effectiveFrom === undefined ? {} : { from: effectiveFrom }),
              ...(effectiveBefore === undefined ? {} : { to: effectiveBefore }),
              ...entityFilter(b),
            })
          } else {
            if (b.commodityMap === undefined) {
              throw new HttpProblem(422, 'invalid_export', 'beancount export requires commodityMap.')
            }
            contentType = 'text/plain; charset=utf-8'
            filename = 'journal.beancount'
            gen = journalBeancountRows({
              store,
              tenantId,
              commodityMap: b.commodityMap,
              ...(effectiveFrom === undefined ? {} : { from: effectiveFrom }),
              ...(effectiveBefore === undefined ? {} : { to: effectiveBefore }),
              ...entityFilter(b),
            })
          }

          let first: IteratorResult<string>
          try {
            first = await gen.next()
          } catch (err) {
            throw new HttpProblem(422, 'invalid_export', err instanceof Error ? err.message : 'Export failed.')
          }

          const stream = new Readable({
            read() {
              // Driven by async pull below
            },
          })
          ;(async () => {
            try {
              if (!first.done) {
                stream.push(first.value)
                while (true) {
                  const next = await gen.next()
                  if (next.done) break
                  stream.push(next.value)
                }
              }
              stream.push(null)
            } catch (err) {
              stream.destroy(err instanceof Error ? err : new Error('Export stream failed'))
            }
          })()

          return reply
            .type(contentType)
            .header('content-disposition', `attachment; filename="${filename}"`)
            .send(stream)
        },
      )

      v1.get<{
        Querystring: {
          disposition?: Disposition
          account?: string
          entityId?: string
          txHash?: string
          from?: string
          to?: string
          fromLedger?: number
          toLedger?: number
          counterparty?: string
          kind?: MovementKind
          asset?: string
          direction?: Direction
          amount?: string
          minAmount?: string
          maxAmount?: string
          decimals?: number
          includeMemo?: 'true' | 'false'
        }
      }>(
        '/movements.csv',
        { schema: { querystring: query.movementsCsv } },
        async ({ tenantId, query: q }, reply) => {
          const amountFilters = parseAmountFilters(q)
          const rows = movementCsvRows({
            store,
            tenantId,
            ...(q.includeMemo === 'true' ? { includeMemo: true } : {}),
            ...(q.disposition === undefined ? {} : { disposition: q.disposition }),
            ...(q.account === undefined ? {} : { account: q.account }),
            ...(q.entityId === undefined ? {} : { entityId: q.entityId }),
            ...(q.txHash === undefined ? {} : { txHash: q.txHash }),
            ...(q.from === undefined ? {} : { occurredFrom: new Date(q.from) }),
            ...(q.to === undefined ? {} : { occurredBefore: new Date(q.to) }),
            ...(q.fromLedger === undefined ? {} : { fromLedger: q.fromLedger }),
            ...(q.toLedger === undefined ? {} : { toLedger: q.toLedger }),
            ...(q.counterparty === undefined ? {} : { counterparty: q.counterparty }),
            ...(q.kind === undefined ? {} : { kind: q.kind }),
            ...(q.direction === undefined ? {} : { direction: q.direction }),
            ...amountFilters,
          })
          return reply
            .type('text/csv; charset=utf-8')
            .header('content-disposition', 'attachment; filename="movements.csv"')
            .send(Readable.from(rows))
        },
      )

      v1.get<{
        Querystring: {
          status?: string
          account?: string
          asset?: string
          direction?: Direction
          amount?: string
          minAmount?: string
          maxAmount?: string
          decimals?: number
          dueFrom?: string
          dueTo?: string
          overdue?: 'true' | 'false'
          referencePrefix?: string
        }
      }>(
        '/expectations.csv',
        { schema: { querystring: query.expectationsCsv } },
        async ({ tenantId, query: q }, reply) => {
          const amountFilters = parseAmountFilters(q)
          const rows = expectationCsvRows({
            store,
            tenantId,
            ...(q.status === undefined ? {} : { status: q.status.split(',') as ExpectationStatus[] }),
            ...(q.account === undefined ? {} : { account: q.account }),
            ...(q.direction === undefined ? {} : { direction: q.direction }),
            ...amountFilters,
            ...(q.dueFrom === undefined ? {} : { dueFrom: new Date(q.dueFrom) }),
            ...(q.dueTo === undefined ? {} : { dueTo: new Date(q.dueTo) }),
            ...(q.overdue === 'true' ? { overdueBefore: new Date() } : {}),
            ...(q.referencePrefix === undefined ? {} : { referencePrefix: q.referencePrefix }),
          })
          return reply
            .type('text/csv; charset=utf-8')
            .header('content-disposition', 'attachment; filename="expectations.csv"')
            .send(Readable.from(rows))
        },
      )

      v1.get<{
        Querystring: { status?: ExceptionStatus; code?: ExceptionCode; movementId?: string; expectationId?: string }
      }>(
        '/exceptions.csv',
        { schema: { querystring: query.exceptionsCsv } },
        async ({ tenantId, query: q }, reply) => {
          const rows = exceptionCsvRows({
            store,
            tenantId,
            ...(q.status === undefined ? {} : { status: q.status }),
            ...(q.code === undefined ? {} : { code: q.code }),
            ...(q.movementId === undefined ? {} : { movementId: q.movementId }),
            ...(q.expectationId === undefined ? {} : { expectationId: q.expectationId }),
          })
          return reply
            .type('text/csv; charset=utf-8')
            .header('content-disposition', 'attachment; filename="exceptions.csv"')
            .send(Readable.from(rows))
        },
      )

      v1.get<{ Querystring: { movementId?: string; expectationId?: string } }>(
        '/allocations.csv',
        { schema: { querystring: query.allocationsCsv } },
        async ({ tenantId, query: q }, reply) => {
          const rows = allocationCsvRows({
            store,
            tenantId,
            ...(q.movementId === undefined ? {} : { movementId: q.movementId }),
            ...(q.expectationId === undefined ? {} : { expectationId: q.expectationId }),
          })
          return reply
            .type('text/csv; charset=utf-8')
            .header('content-disposition', 'attachment; filename="allocations.csv"')
            .send(Readable.from(rows))
        },
      )

      // ---- Audit log (issue #253) ------------------------------------------

      v1.get<{
        Querystring: Paging & {
          keyId?: string
          subjectId?: string
          operationId?: string
          from?: string
          to?: string
        }
      }>(
        '/audit',
        { schema: { querystring: query.audit } },
        async ({ tenantId, query: q }) =>
          page(
            await store.listApiWrites({
              tenantId,
              limit: q.limit,
              ...after(q),
              ...(q.keyId === undefined ? {} : { keyId: q.keyId }),
              ...(q.subjectId === undefined ? {} : { subjectId: q.subjectId }),
              ...(q.operationId === undefined ? {} : { operationId: q.operationId }),
              ...(q.from === undefined ? {} : { from: new Date(q.from) }),
              ...(q.to === undefined ? {} : { to: new Date(q.to) }),
            }),
            q.limit,
            apiWriteJson,
          ),
      )
    },
    { prefix: '/v1' },
  )

  return app
}
