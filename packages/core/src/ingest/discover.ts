/**
 * Sponsored wallet discovery (#183).
 *
 * Queries Horizon's `GET /accounts?sponsor=...` using the normal rate-limited
 * Horizon client, filters out accounts whose own `sponsor` differs from the
 * rule's sponsor (trustline-only sponsorships), ignores accounts explicitly
 * unwatched after discovery, enforces `--max` limits without dropping existing
 * watched accounts, and commits each page so partial failures keep prior work.
 */
import type { DiscoveryRule } from '../model/index.js'
import type { HorizonClient } from '../sources/horizon/client.js'
import type { HorizonAccount } from '../sources/horizon/records.js'
import type { Store } from '../store/index.js'

export const DEFAULT_DISCOVERY_MAX_ACCOUNTS = 1_000
export const DEFAULT_DISCOVERY_INTERVAL_SECONDS = 900

export interface DiscoverOptions {
  readonly store: Store
  readonly client: HorizonClient
  readonly tenantId: string
  readonly sponsor: string
  readonly maxAccounts?: number
  readonly pageSize?: number
  readonly now?: () => Date
}

export interface DiscoverReport {
  readonly sponsor: string
  readonly discovered: number
  readonly skippedExisting: number
  readonly ignoredRemoved: number
  readonly skippedTrustlineOnly: number
  readonly capped: boolean
  readonly error: string | null
}

export async function discoverSponsoredAccounts(options: DiscoverOptions): Promise<DiscoverReport> {
  const { store, client, tenantId, sponsor } = options
  const pageSize = Math.min(200, Math.max(1, options.pageSize ?? 200))
  const now = options.now ?? (() => new Date())

  const existingRule = await store.getDiscoveryRule(tenantId, sponsor)
  const maxAccounts = options.maxAccounts ?? existingRule?.maxAccounts ?? DEFAULT_DISCOVERY_MAX_ACCOUNTS

  let discovered = 0
  let skippedExisting = 0
  let ignoredRemoved = 0
  let skippedTrustlineOnly = 0
  let capped = false
  let error: string | null = null
  let cursor: string | undefined

  try {
    for (;;) {
      const page = await client.page<HorizonAccount & { paging_token: string }>('/accounts', {
        sponsor,
        order: 'asc',
        limit: pageSize,
        ...(cursor === undefined ? {} : { cursor }),
      })
      if (page.records.length === 0) break

      await store.transaction(async (tx) => {
        const watchedRows = await tx.listWatchedAccounts(tenantId)
        const watchedSet = new Set(watchedRows.map((w) => w.account))
        const ignoredSet = new Set(await tx.listIgnoredDiscoveredAccounts(tenantId))
        const totalDiscoveredCount = watchedRows.filter((w) => w.source === 'discovered').length
        let currentDiscovered = totalDiscoveredCount

        for (const rec of page.records) {
          // Horizon also returns accounts where only a trustline/entry is sponsored;
          // only take accounts whose own account-level sponsor equals this rule's sponsor.
          if (rec.sponsor !== sponsor) {
            skippedTrustlineOnly += 1
            continue
          }
          if (ignoredSet.has(rec.id)) {
            ignoredRemoved += 1
            continue
          }
          if (watchedSet.has(rec.id)) {
            skippedExisting += 1
            continue
          }
          if (currentDiscovered >= maxAccounts) {
            capped = true
            error = `Discovery limit of ${maxAccounts} accounts reached for sponsor ${sponsor}`
            break
          }
          await tx.addWatchedAccount({
            tenantId,
            account: rec.id,
            source: 'discovered',
            addedAt: now(),
          })
          watchedSet.add(rec.id)
          currentDiscovered += 1
          discovered += 1
        }
      })

      if (capped || page.records.length < pageSize || page.lastCursor === null) break
      cursor = page.lastCursor
    }
  } catch (err) {
    error = err instanceof Error ? err.message : String(err)
  }

  await store.transaction(async (tx) => {
    await tx.recordDiscoveryRun(tenantId, sponsor, {
      at: now(),
      count: discovered,
      error,
    })
  })

  return {
    sponsor,
    discovered,
    skippedExisting,
    ignoredRemoved,
    skippedTrustlineOnly,
    capped,
    error,
  }
}

export async function discoverAllRules(options: {
  readonly store: Store
  readonly client: HorizonClient
  readonly tenantId: string
  readonly pageSize?: number
  readonly now?: () => Date
}): Promise<readonly (DiscoverReport & { readonly rule: DiscoveryRule })[]> {
  const rules = await options.store.listDiscoveryRules(options.tenantId)
  const reports: (DiscoverReport & { readonly rule: DiscoveryRule })[] = []
  for (const rule of rules) {
    const report = await discoverSponsoredAccounts({
      store: options.store,
      client: options.client,
      tenantId: options.tenantId,
      sponsor: rule.sponsor,
      maxAccounts: rule.maxAccounts,
      ...(options.pageSize === undefined ? {} : { pageSize: options.pageSize }),
      ...(options.now === undefined ? {} : { now: options.now }),
    })
    const refreshed = (await options.store.getDiscoveryRule(options.tenantId, rule.sponsor)) ?? rule
    reports.push({ ...report, rule: refreshed })
  }
  return reports
}
