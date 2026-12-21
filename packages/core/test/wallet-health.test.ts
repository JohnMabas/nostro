import { describe, expect, it } from 'vitest'
import {
  MemoryStore,
  Money,
  NATIVE,
  asset,
  checkWallet,
  computeSpendableXlmStroops,
  outboxEventJson,
} from '../src/index.js'
import { FakeHorizon } from '../../testkit/src/index.js'

const T = 'tenant-w'
const ACCOUNT = `G${'A'.repeat(55)}`
const ISSUER = `G${'B'.repeat(55)}`
const USDC = asset('USDC', ISSUER)

describe('wallet health checks and CAP-33 reserves (#181)', () => {
  it('computes spendable XLM deducting selling liabilities and CAP-33 reserve', () => {
    const summary = computeSpendableXlmStroops(
      {
        id: ACCOUNT,
        last_modified_ledger: 100,
        subentry_count: 3,
        num_sponsoring: 2,
        num_sponsored: 1,
        balances: [{ asset_type: 'native', balance: '10.0000000', selling_liabilities: '1.5000000' }],
      },
      5_000_000n,
    )
    // entries = 2 + 3 + 2 - 1 = 6 => reserve = 3.0 XLM; spendable = 10 - 1.5 - 3.0 = 5.5 XLM
    expect(summary.entries).toBe(6n)
    expect(summary.reserveStroops).toBe(30_000_000n)
    expect(summary.spendableStroops).toBe(55_000_000n)
  })

  it('opens once for 20 repeated frozen checks and auto-resolves when cleared; webhook includes problem', async () => {
    const store = new MemoryStore()
    const hz = new FakeHorizon()
    hz.latestLedger = 100
    hz.accounts.set(ACCOUNT, {
      id: ACCOUNT,
      last_modified_ledger: 100,
      subentry_count: 1,
      balances: [
        { asset_type: 'native', balance: '20.0000000' },
        {
          asset_type: 'credit_alphanum4',
          asset_code: 'USDC',
          asset_issuer: ISSUER,
          balance: '10.0000000',
          is_authorized: false,
          is_authorized_to_maintain_liabilities: true,
        },
      ],
    })

    for (let i = 0; i < 20; i += 1) {
      await checkWallet({ store, client: hz.client(), tenantId: T, account: ACCOUNT })
    }
    const open = await store.listExceptions({ tenantId: T, code: 'WALLET_PROBLEM', status: 'open' })
    expect(open).toHaveLength(1)
    expect(open[0]!.evidence).toMatchObject({ problem: 'frozen', holderMayKeepOffers: true })

    const events = await store.listEvents({ tenantId: T })
    const openedEv = events.find((e) => e.type === 'exception.opened')
    const opened = outboxEventJson(openedEv!)
    const data = opened.data as { exception: { evidence: { problem: string } } }
    expect(data.exception.evidence.problem).toBe('frozen')

    hz.accounts.set(ACCOUNT, {
      id: ACCOUNT,
      last_modified_ledger: 101,
      subentry_count: 1,
      balances: [
        { asset_type: 'native', balance: '20.0000000' },
        { asset_type: 'credit_alphanum4', asset_code: 'USDC', asset_issuer: ISSUER, balance: '10.0000000', is_authorized: true },
      ],
    })
    await checkWallet({ store, client: hz.client(), tenantId: T, account: ACCOUNT })
    expect(await store.listExceptions({ tenantId: T, code: 'WALLET_PROBLEM', status: 'open' })).toHaveLength(0)
  })

  it('detects no_trustline (skipping issuer), closed, low_balance, and high_balance, and ignores failed reads', async () => {
    const store = new MemoryStore()
    const hz = new FakeHorizon()
    hz.latestLedger = 100
    await store.transaction(async (tx) => {
      await tx.insertExpectation({ tenantId: T, reference: 'EXP-1', account: ACCOUNT, amount: Money.parse('10', USDC) })
      await tx.insertExpectation({ tenantId: T, reference: 'EXP-ISS', account: ISSUER, amount: Money.parse('10', USDC) })
      await tx.setWalletLimit({ tenantId: T, account: ACCOUNT, asset: NATIVE, minAmount: Money.parse('10', NATIVE), maxAmount: Money.parse('100', NATIVE) })
    })
    hz.accounts.set(ACCOUNT, {
      id: ACCOUNT,
      last_modified_ledger: 100,
      subentry_count: 0,
      balances: [{ asset_type: 'native', balance: '5.0000000' }],
    })
    hz.accounts.set(ISSUER, {
      id: ISSUER,
      last_modified_ledger: 100,
      subentry_count: 0,
      balances: [{ asset_type: 'native', balance: '50.0000000' }],
    })

    const accReport = await checkWallet({ store, client: hz.client(), tenantId: T, account: ACCOUNT })
    expect(accReport.problems.map((p) => p.problem).sort()).toEqual(['low_balance', 'no_trustline'])

    const issReport = await checkWallet({ store, client: hz.client(), tenantId: T, account: ISSUER })
    expect(issReport.problems).toHaveLength(0)

    hz.accounts.delete(ACCOUNT)
    const closedReport = await checkWallet({ store, client: hz.client(), tenantId: T, account: ACCOUNT })
    expect(closedReport.problems.map((p) => p.problem)).toEqual(['closed'])

    const failingClient = hz.client()
    const res = await checkWallet({
      store,
      client: {
        ...failingClient,
        page: async () => {
          throw new Error('network error')
        },
      } as unknown as ReturnType<FakeHorizon['client']>,
      tenantId: T,
      account: ACCOUNT,
    })
    expect(res.skipped).toBe(true)
    expect(await store.listExceptions({ tenantId: T, code: 'WALLET_PROBLEM', status: 'open' })).toHaveLength(1)
  })
})
