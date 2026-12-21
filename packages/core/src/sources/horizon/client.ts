/**
 * A small Horizon HTTP client: paging, timeouts and retries, nothing else.
 *
 * It uses the platform `fetch` rather than `@stellar/stellar-sdk`'s server
 * class so that the paging and retry behaviour reconciliation depends on is
 * explicit and testable here, not inherited.
 *
 * Retries cover transport failures, timeouts, 429 and 5xx, with full-jitter
 * exponential backoff. `Retry-After` is honoured, but a server asking us to
 * wait longer than `maxRetryAfterMs` fails the call instead: `sync()` is
 * meant to be bounded, and sleeping for an hour inside a Lambda or a route
 * handler is worse than reporting the rate limit and resuming next run.
 *
 * A response about current state, such as an account and its balances, says
 * which ledger that state is as of (the `Latest-Ledger` header);
 * `resource()` returns it. History feeds (effects, transactions) do not send
 * it.
 *
 * An optional token bucket paces requests before they are sent. Public Horizon
 * does not publish its rate limit in headers, so the rate is configured, not
 * discovered. One token is taken per attempt, retries included: the server
 * counts those too. The bucket belongs to the client, so sources sharing it
 * (effects and fees) share one allowance, and concurrent callers wait their
 * turn. Off by default.
 */

/** Client-side pacing. Horizon's own budget is not reported by the server. */
export interface HorizonRateLimit {
  /** Sustained request rate. Must be positive. */
  readonly requestsPerSecond: number
  /** Tokens available at once, for a short burst. At least 1. */
  readonly burst: number
}

export interface HorizonClientOptions {
  /** Base URL, e.g. `https://horizon-testnet.stellar.org`. A path prefix is preserved. */
  readonly url: string
  readonly fetch?: typeof globalThis.fetch
  /** Per-attempt timeout. Default 30s. */
  readonly timeoutMs?: number
  /** Retries after the first attempt. Default 4. */
  readonly retries?: number
  /** Backoff base and cap. Defaults 500ms and 30s. */
  readonly backoffBaseMs?: number
  readonly backoffMaxMs?: number
  /** Longest `Retry-After` we will sleep for before giving up. Default 60s. */
  readonly maxRetryAfterMs?: number
  readonly headers?: Readonly<Record<string, string>>
  /** Pace requests with a token bucket shared by every call on this client. Off by default. */
  readonly rateLimit?: HorizonRateLimit
  /** Injected for tests. */
  readonly sleep?: (ms: number) => Promise<void>
  readonly random?: () => number
  /** Clock in milliseconds, injected for tests. Defaults to `Date.now()`. */
  readonly now?: () => number
}

/**
 * A token bucket whose clock can be injected. `at` is the logical time up to
 * which tokens have been accounted for; reservations past that time are what
 * make concurrent callers space themselves out even when the clock is stubbed.
 */
class TokenBucket {
  private tokens: number
  private at: number

  constructor(
    private readonly perSecond: number,
    private readonly capacity: number,
    now: number,
  ) {
    this.tokens = capacity
    this.at = now
  }

  /** Consume a token, returning how long the caller must wait before attempting. */
  take(now: number): number {
    const at = Math.max(now, this.at)
    this.tokens = Math.min(this.capacity, this.tokens + ((at - this.at) * this.perSecond) / 1000)
    this.at = at
    if (this.tokens >= 1) {
      this.tokens -= 1
      return this.at - now
    }
    const wait = ((1 - this.tokens) * 1000) / this.perSecond
    this.at = at + wait
    this.tokens = 0
    return this.at - now
  }
}

/** One page of a Horizon collection. */
export interface Page<T> {
  readonly records: readonly T[]
  /** The paging token of the last record, or `null` for an empty page. */
  readonly lastCursor: string | null
  readonly latestLedger: number | null
}

/** A single resource, and the ledger its state is as of, when the server says. */
export interface Resource<T> {
  readonly body: T
  readonly latestLedger: number | null
}

/** The root document: the span of history this Horizon still keeps. */
export interface HorizonRoot {
  readonly history_elder_ledger: number
  readonly history_latest_ledger: number
  /** The chain's passphrase. Fakes and some proxies leave it out. */
  readonly network_passphrase?: string
}

export type QueryValue = string | number | boolean | undefined

/** A Horizon `application/problem+json` error, or a transport failure. */
export class HorizonError extends Error {
  public readonly code = 'HORIZON'
  constructor(
    message: string,
    /** HTTP status, or 0 for a transport failure or timeout. */
    public readonly status: number,
    /** The problem `type` URL, e.g. `https://stellar.org/horizon-errors/not_found`. */
    public readonly problemType: string | null,
    public readonly extras: Readonly<Record<string, unknown>> | null,
    public readonly retryable: boolean,
    /** Milliseconds the server asked us to wait, when it said. */
    public readonly retryAfterMs: number | null = null,
  ) {
    super(message)
    this.name = 'HorizonError'
  }
}

const RETRYABLE_STATUS = new Set([429, 500, 502, 503, 504])

/** Parse `Latest-Ledger`: a positive ledger sequence, or `null`. */
export function parseLatestLedger(value: string | null): number | null {
  if (value === null || !/^\d{1,10}$/.test(value.trim())) return null
  const ledger = Number(value.trim())
  return ledger > 0 && ledger <= 0xffffffff ? ledger : null
}

/** Parse `Retry-After` as delta-seconds or an HTTP date. */
export function parseRetryAfter(value: string | null, now: number = Date.now()): number | null {
  if (value === null || value.trim() === '') return null
  const trimmed = value.trim()
  if (/^\d+$/.test(trimmed)) return Number(trimmed) * 1000
  const at = Date.parse(trimmed)
  return Number.isNaN(at) ? null : Math.max(0, at - now)
}

export class HorizonClient {
  private readonly base: string
  private readonly fetchImpl: typeof globalThis.fetch
  private readonly timeoutMs: number
  private readonly retries: number
  private readonly backoffBaseMs: number
  private readonly backoffMaxMs: number
  private readonly maxRetryAfterMs: number
  private readonly headers: Readonly<Record<string, string>>
  private readonly sleep: (ms: number) => Promise<void>
  private readonly random: () => number
  private readonly now: () => number
  private readonly bucket: TokenBucket | null

  constructor(options: HorizonClientOptions) {
    this.base = options.url.replace(/\/+$/, '')
    this.fetchImpl = options.fetch ?? globalThis.fetch.bind(globalThis)
    this.timeoutMs = options.timeoutMs ?? 30_000
    this.retries = options.retries ?? 4
    this.backoffBaseMs = options.backoffBaseMs ?? 500
    this.backoffMaxMs = options.backoffMaxMs ?? 30_000
    this.maxRetryAfterMs = options.maxRetryAfterMs ?? 60_000
    this.headers = { Accept: 'application/hal+json, application/problem+json', ...options.headers }
    this.sleep = options.sleep ?? ((ms) => new Promise((resolve) => setTimeout(resolve, ms)))
    this.random = options.random ?? Math.random
    this.now = options.now ?? (() => Date.now())
    const limit = options.rateLimit
    if (limit !== undefined) {
      if (!Number.isFinite(limit.requestsPerSecond) || limit.requestsPerSecond <= 0) {
        throw new Error('rateLimit.requestsPerSecond must be a positive number')
      }
      if (!Number.isInteger(limit.burst) || limit.burst < 1) {
        throw new Error('rateLimit.burst must be a whole number of at least 1')
      }
      this.bucket = new TokenBucket(limit.requestsPerSecond, limit.burst, this.now())
    } else {
      this.bucket = null
    }
  }

  url(path: string, query: Readonly<Record<string, QueryValue>> = {}): string {
    const params = new URLSearchParams()
    for (const [k, v] of Object.entries(query)) if (v !== undefined) params.set(k, String(v))
    const qs = params.toString()
    return `${this.base}${path.startsWith('/') ? path : `/${path}`}${qs === '' ? '' : `?${qs}`}`
  }

  /** GET a single resource. */
  async get<T>(path: string, query: Readonly<Record<string, QueryValue>> = {}): Promise<T> {
    return (await this.request(this.url(path, query))).body as T
  }

  /** GET /: the oldest and newest ledgers whose history Horizon still has. */
  async root(): Promise<HorizonRoot> {
    return (await this.request(this.url('/'))).body as HorizonRoot
  }

  /** GET a single resource, and the ledger its state is as of, when the server says. */
  async resource<T>(path: string, query: Readonly<Record<string, QueryValue>> = {}): Promise<Resource<T>> {
    const { body, latestLedger } = await this.request(this.url(path, query))
    return { body: body as T, latestLedger }
  }

  /** GET one page of a collection. */
  async page<T extends { paging_token: string }>(
    path: string,
    query: Readonly<Record<string, QueryValue>> = {},
  ): Promise<Page<T>> {
    const { body, latestLedger } = await this.request(this.url(path, query))
    const payload = body as { _embedded?: { records?: T[] } }
    const records = payload._embedded?.records
    if (!Array.isArray(records)) {
      throw new HorizonError(`Expected a collection from ${path}`, 200, null, null, false)
    }
    const last = records[records.length - 1]
    return { records, lastCursor: last === undefined ? null : last.paging_token, latestLedger }
  }

  private async request(url: string): Promise<Resource<unknown>> {
    for (let attempt = 0; ; attempt++) {
      // The server counts retries too, so every attempt takes its own token.
      if (this.bucket !== null) {
        const wait = this.bucket.take(this.now())
        if (wait > 0) await this.sleep(wait)
      }
      let error: HorizonError
      try {
        return await this.attempt(url)
      } catch (err) {
        if (!(err instanceof HorizonError)) throw err
        error = err
      }
      if (!error.retryable || attempt >= this.retries) throw error
      if (error.retryAfterMs !== null && error.retryAfterMs > this.maxRetryAfterMs) throw error
      const backoff = this.random() * Math.min(this.backoffMaxMs, this.backoffBaseMs * 2 ** attempt)
      await this.sleep(Math.max(error.retryAfterMs ?? 0, backoff))
    }
  }

  private async attempt(url: string): Promise<Resource<unknown>> {
    const controller = new AbortController()
    // The timeout spans the body read too: a server that sends headers and
    // then stalls must not hang the sync.
    const timer = setTimeout(() => controller.abort(), this.timeoutMs)
    const transport = (err: unknown): HorizonError => {
      const reason = controller.signal.aborted
        ? `timed out after ${this.timeoutMs}ms`
        : err instanceof Error
          ? err.message
          : String(err)
      return new HorizonError(`GET ${url} failed: ${reason}`, 0, null, null, true)
    }
    try {
      let response: Response
      let text: string
      try {
        response = await this.fetchImpl(url, { headers: this.headers, signal: controller.signal })
        text = await response.text()
      } catch (err) {
        throw transport(err)
      }
      return this.interpret(url, response, text)
    } finally {
      clearTimeout(timer)
    }
  }

  private interpret(url: string, response: Response, text: string): Resource<unknown> {
    let body: unknown
    try {
      body = JSON.parse(text)
    } catch {
      body = null
    }
    if (response.ok) {
      if (body === null) {
        throw new HorizonError(`GET ${url} returned a non-JSON body`, response.status, null, null, true)
      }
      return { body, latestLedger: parseLatestLedger(response.headers.get('latest-ledger')) }
    }

    const problem = (body ?? {}) as { type?: unknown; title?: unknown; detail?: unknown; extras?: unknown }
    const title = typeof problem.title === 'string' ? problem.title : response.statusText
    const detail = typeof problem.detail === 'string' ? `: ${problem.detail}` : ''
    throw new HorizonError(
      `GET ${url} → ${response.status} ${title}${detail}`,
      response.status,
      typeof problem.type === 'string' ? problem.type : null,
      problem.extras !== null && typeof problem.extras === 'object'
        ? (problem.extras as Record<string, unknown>)
        : null,
      RETRYABLE_STATUS.has(response.status),
      parseRetryAfter(response.headers.get('retry-after'), this.now()),
    )
  }
}
