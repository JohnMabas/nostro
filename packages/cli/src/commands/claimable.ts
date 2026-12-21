import type { AssetId, ClaimableBalance, ClaimableStatus, Expectation, Memo } from '@nostro-labs/nostro'
import {
  CLAIMABLE_STATUSES,
  claimableBalanceJson,
  normalizeReference,
  relevantAssets,
} from '@nostro-labs/nostro'
import { COMMON, UsageError, afterSeq, flag, integer, positionals, string, tenant } from '../args.js'
import type { Command } from '../command.js'
import { COMMON_HELP, withStore } from '../command.js'
import { assetLabel, memoLabel, when } from '../format.js'
import { clean, json, table, write } from '../io.js'

function findMatchingExpectation(
  memo: Memo | null,
  expectations: readonly Expectation[],
): Expectation | null {
  if (memo === null) return null
  if (memo.type === 'text') {
    const norm = normalizeReference(memo.value)
    if (norm === '') return null
    return (
      expectations.find(
        (e) =>
          normalizeReference(e.reference) === norm ||
          (e.memo?.type === 'text' && normalizeReference(e.memo.value) === norm),
      ) ?? null
    )
  }
  if (memo.type === 'id') {
    return (
      expectations.find(
        (e) => e.muxedId === memo.value || (e.memo?.type === 'id' && e.memo.value === memo.value),
      ) ?? null
    )
  }
  if (memo.type === 'hash') {
    return expectations.find((e) => e.memo?.type === 'hash' && e.memo.value === memo.value) ?? null
  }
  return null
}

function windowLabel(c: ClaimableBalance): string {
  if (c.claimableFrom === null && c.claimableUntil === null) {
    return c.conditions === null ? 'anytime' : 'unknown'
  }
  if (c.claimableFrom !== null && c.claimableUntil !== null) {
    return `${when(c.claimableFrom)}..${when(c.claimableUntil)} UTC`
  }
  if (c.claimableUntil !== null) return `until ${when(c.claimableUntil)} UTC`
  return `from ${when(c.claimableFrom)} UTC`
}

export const claimable: Command = {
  name: 'claimable',
  summary: 'Show claimable balances waiting for watched accounts, and any matching open invoice',
  usage: '[options]',
  help: `Lists claimable balances waiting for watched accounts, showing any open invoice whose reference
matches the payer's memo. Suggests and settles nothing; balances are not money in the account
until claimed.

By default only assets that appear in an open expectation or a recorded movement of the account are
shown; pass --all to include spam and other assets.

Options:
  --account <G...>    Only this watched account
  --all               Show all assets, including ones with no open invoice or prior movement
  --status <s>        waiting (default), claimed, gone, or all
  --limit <n>         At most this many (default 100)
  --after <seq>       Rows after this seq
${COMMON_HELP}`,
  options: {
    ...COMMON,
    account: { type: 'string' },
    all: { type: 'boolean' },
    status: { type: 'string' },
    limit: { type: 'string' },
    after: { type: 'string' },
  },
  async run(args, io) {
    positionals(args, 0)
    const tenantId = tenant(args, io)
    const account = string(args, 'account')
    const showAll = flag(args, 'all')
    const statusRaw = string(args, 'status') ?? 'waiting'
    if (statusRaw !== 'all' && !(CLAIMABLE_STATUSES as readonly string[]).includes(statusRaw)) {
      throw new UsageError(`--status takes ${CLAIMABLE_STATUSES.join(', ')}, or all; not ${JSON.stringify(statusRaw)}.`)
    }
    const limit = integer(args, 'limit', 100, 1, 10_000)
    const after = afterSeq(args)

    const entries = await withStore(args, io, async (store) => {
      const relevantByAccount = new Map<string, ReadonlySet<AssetId>>()
      const openByAccount = new Map<string, readonly Expectation[]>()
      const out: Array<{ readonly balance: ClaimableBalance; readonly matchingExpectation: Expectation | null }> = []

      let cursor = after
      for (;;) {
        const page = await store.listClaimableBalances({
          tenantId,
          limit,
          ...(cursor === undefined ? {} : { afterSeq: cursor }),
          ...(account === undefined ? {} : { account }),
          ...(statusRaw === 'all' ? {} : { status: [statusRaw as ClaimableStatus] }),
        })
        if (page.length === 0) break

        for (const c of page) {
          if (!showAll) {
            let rel = relevantByAccount.get(c.account)
            if (rel === undefined) {
              rel = await relevantAssets(store, tenantId, c.account)
              relevantByAccount.set(c.account, rel)
            }
            if (!rel.has(c.asset)) continue
          }
          let open = openByAccount.get(c.account)
          if (open === undefined) {
            open = await store.listExpectations({ tenantId, account: c.account, status: ['open', 'partially_paid'] })
            openByAccount.set(c.account, open)
          }
          out.push({
            balance: c,
            matchingExpectation: findMatchingExpectation(c.memo, open),
          })
          if (out.length >= limit) break
        }
        if (out.length >= limit || page.length < limit) break
        cursor = page[page.length - 1]!.seq
      }
      return out
    })

    if (flag(args, 'json')) {
      await write(
        io.stdout,
        json(
          entries.map(({ balance, matchingExpectation }) => ({
            ...claimableBalanceJson(balance),
            matchingExpectation:
              matchingExpectation === null
                ? null
                : {
                    id: matchingExpectation.id,
                    reference: matchingExpectation.reference,
                    amount: matchingExpectation.amount.toString(),
                    asset: matchingExpectation.amount.asset,
                    status: matchingExpectation.status,
                  },
          })),
        ),
      )
      return 0
    }

    if (entries.length === 0) {
      await write(io.stdout, 'No claimable balances.\n')
      return 0
    }

    await write(
      io.stdout,
      table([
        ['STATUS', 'AMOUNT', 'ASSET', 'CREATOR', 'MEMO', 'CLAIM WINDOW', 'MATCHING INVOICE', 'BALANCE ID'],
        ...entries.map(({ balance, matchingExpectation }) => [
          balance.status,
          balance.amount.toString(),
          assetLabel(balance.asset),
          balance.creator ?? '-',
          clean(memoLabel(balance.memo) || '-'),
          windowLabel(balance),
          matchingExpectation === null ? '-' : clean(matchingExpectation.reference),
          balance.balanceId,
        ]),
      ]),
    )
    return 0
  },
}
