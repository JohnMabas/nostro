import { describe, expect, it } from 'vitest'
import fc from 'fast-check'
import {
  MemoryStore,
  Money,
  NATIVE,
  claimWindow,
  claimableAt,
  reconcile,
  refreshClaimableBalances,
} from '../src/index.js'
import type { ClaimablePredicate, HorizonClient } from '../src/index.js'

const ACCOUNT = `G${'A'.repeat(55)}`
const PAYER = `G${'B'.repeat(55)}`
const SPAM_ISSUER = `G${'S'.repeat(55)}`

describe('claimable origin matching (#179) and waiting balances (#180)', () => {
  it('matches claimed balance via origin memo and ignores origin memo when creator claims own balance', async () => {
    const store = new MemoryStore()
    const balanceId = '00000000'.padEnd(72, '1')
    const selfBalanceId = '00000000'.padEnd(72, '2')

    await store.transaction(async (tx) => {
      await tx.insertExpectation({
        tenantId: 't',
        reference: 'INV-ORIG-10',
        account: ACCOUNT,
        amount: Money.parse('25', NATIVE),
      })
      await tx.insertExpectation({
        tenantId: 't',
        reference: 'INV-SELF-99',
        account: ACCOUNT,
        amount: Money.parse('10', NATIVE),
      })
      await tx.insertMovements([
        {
          tenantId: 't',
          network: 'testnet',
          source: 'horizon',
          externalId: 'claim-1',
          account: ACCOUNT,
          direction: 'credit',
          kind: 'transfer',
          amount: Money.parse('25', NATIVE),
          counterparty: PAYER,
          memo: { type: 'text', value: 'claiming balance' },
          origin: {
            balanceId,
            creator: PAYER,
            memo: { type: 'text', value: 'INV-ORIG-10' },
            txHash: 'a'.repeat(64),
            ledger: 50,
          },
          ledger: 100,
          occurredAt: new Date('2026-10-01T00:00:00Z'),
        },
        {
          tenantId: 't',
          network: 'testnet',
          source: 'horizon',
          externalId: 'claim-self',
          account: ACCOUNT,
          direction: 'credit',
          kind: 'transfer',
          amount: Money.parse('10', NATIVE),
          counterparty: ACCOUNT,
          memo: { type: 'text', value: 'clawing back' },
          origin: {
            balanceId: selfBalanceId,
            creator: ACCOUNT,
            memo: { type: 'text', value: 'INV-SELF-99' },
            txHash: 'b'.repeat(64),
            ledger: 55,
          },
          ledger: 101,
          occurredAt: new Date('2026-10-01T00:01:00Z'),
        },
      ])
    })

    const rep = await reconcile({ store, tenantId: 't' })
    expect(rep.allocated).toBe(1)
    expect((await store.getExpectationByReference('t', 'INV-ORIG-10'))!.status).toBe('settled')
    expect((await store.getExpectationByReference('t', 'INV-SELF-99'))!.status).toBe('open')
    await store.close()
  })

  it('property: claimWindow agrees with direct claimableAt evaluation across instants', () => {
    const t0 = Date.UTC(2026, 9, 1)
    const timeLeaf = fc.integer({ min: 1, max: 10 }).map((days): ClaimablePredicate => ({
      abs_before: new Date(t0 + days * 86_400_000).toISOString(),
    }))
    const predArb: fc.Arbitrary<ClaimablePredicate> = fc.letrec((tie) => ({
      tree: fc.oneof(
        { depthSize: 'small', withCrossShrink: true },
        fc.constant<ClaimablePredicate>({ unconditional: true }),
        timeLeaf,
        fc.record({ not: tie('tree') as fc.Arbitrary<ClaimablePredicate> }),
        fc.record({ and: fc.array(tie('tree') as fc.Arbitrary<ClaimablePredicate>, { minLength: 1, maxLength: 3 }) }),
      ),
    })).tree as fc.Arbitrary<ClaimablePredicate>

    fc.assert(
      fc.property(predArb, (predicate) => {
        const win = claimWindow([{ destination: ACCOUNT, predicate }], ACCOUNT)
        if (win === null) return
        for (let day = 0; day <= 11; day++) {
          const at = t0 + day * 86_400_000 + 1000
          const inWindow =
            (win.from === null || at >= win.from.getTime()) &&
            (win.until === null || at < win.until.getTime())
          expect(inWindow).toBe(claimableAt(predicate, at))
        }
      }),
      { numRuns: 50 },
    )
  })

  it('writes claimable_balance.waiting only for relevant assets, never for spam', async () => {
    const store = new MemoryStore()
    await store.transaction((tx) =>
      tx.insertExpectation({
        tenantId: 't',
        reference: 'INV-XLM',
        account: ACCOUNT,
        amount: Money.parse('15', NATIVE),
      }),
    )

    const mockClient = {
      url: (p: string) => `https://horizon.test${p}`,
      page: async (path: string) => {
        if (path === '/claimable_balances') {
          return {
            records: [
              {
                id: '00000000'.padEnd(72, 'a'),
                paging_token: '1',
                asset: 'native',
                amount: '15.0000000',
                sponsor: PAYER,
                claimants: [{ destination: ACCOUNT, predicate: { unconditional: true } }],
                last_modified_ledger: 10,
              },
              {
                id: '00000000'.padEnd(72, 'b'),
                paging_token: '2',
                asset: `NEWBEDS:${SPAM_ISSUER}`,
                amount: '0.3058197',
                sponsor: SPAM_ISSUER,
                claimants: [{ destination: ACCOUNT, predicate: { unconditional: true } }],
                last_modified_ledger: 11,
              },
            ],
            lastCursor: '2',
          }
        }
        return {
          records: [
            {
              id: '99',
              paging_token: '99',
              type: 'create_claimable_balance',
              sponsor: PAYER,
              transaction_hash: 'c'.repeat(64),
              transaction: { ledger: 10, memo_type: 'text', memo: 'INV-XLM' },
            },
          ],
          lastCursor: '99',
        }
      },
    } as unknown as HorizonClient

    const report = await refreshClaimableBalances({
      store,
      tenantId: 't',
      network: 'testnet',
      account: ACCOUNT,
      client: mockClient,
    })
    expect(report.waiting).toBe(2)
    expect(report.announced).toBe(1)
    const waitingEvents = (await store.listEvents({ tenantId: 't' })).filter((e) => e.type === 'claimable_balance.waiting')
    expect(waitingEvents).toHaveLength(1)
    await store.close()
  })
})
