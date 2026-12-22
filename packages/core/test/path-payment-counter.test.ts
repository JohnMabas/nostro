import { describe, expect, it } from 'vitest'
import type { HorizonEffect, HorizonOperation } from '../src/index.js'
import { MemoryStore, Money, NATIVE, asset, decide, normalizeEffects } from '../src/index.js'

const TENANT = 't-path'
const ACCOUNT = `G${'A'.repeat(55)}`
const SENDER = `G${'B'.repeat(55)}`
const ISSUER = `G${'C'.repeat(55)}`
const USDC = asset('USDC', ISSUER)

describe('path payment counterAmount (#184)', () => {
  it('sets counterAmount when source or destination differs, and leaves null when identical', () => {
    const opStrictSend: HorizonOperation = {
      id: '100',
      paging_token: '100',
      type: 'path_payment_strict_send',
      source_account: SENDER,
      transaction_hash: 'a'.repeat(64),
      from: SENDER,
      to: ACCOUNT,
      source_asset_type: 'credit_alphanum4',
      source_asset_code: 'USDC',
      source_asset_issuer: ISSUER,
      source_amount: '0.0200000',
      asset_type: 'native',
      amount: '0.0927231',
    }
    const opSame: HorizonOperation = {
      id: '101',
      paging_token: '101',
      type: 'path_payment_strict_receive',
      source_account: SENDER,
      transaction_hash: 'b'.repeat(64),
      from: SENDER,
      to: ACCOUNT,
      source_asset_type: 'native',
      source_amount: '10.0000000',
      asset_type: 'native',
      amount: '10.0000000',
    }
    const effects: HorizonEffect[] = [
      { id: 'e1', paging_token: '100-1', account: ACCOUNT, type: 'account_credited', created_at: '2026-10-06T00:00:00Z', asset_type: 'native', amount: '0.0927231' },
      { id: 'e2', paging_token: '101-1', account: ACCOUNT, type: 'account_credited', created_at: '2026-10-06T00:00:01Z', asset_type: 'native', amount: '10.0000000' },
    ]
    const ops = new Map<string, HorizonOperation>([
      ['100', opStrictSend],
      ['101', opSame],
    ])
    const normalized = normalizeEffects(effects, ops, { tenantId: TENANT, network: 'public', source: 'horizon', account: ACCOUNT })
    expect(normalized).toHaveLength(2)
    expect(normalized[0]!.counterAmount?.equals(Money.parse('0.0200000', USDC))).toBe(true)
    expect(normalized[1]!.counterAmount ?? null).toBeNull()
  })

  it('includes what was sent in WRONG_ASSET detail', async () => {
    const store = new MemoryStore()
    await store.transaction(async (tx) => {
      const exp = await tx.insertExpectation({ tenantId: TENANT, reference: 'INV-PATH', account: ACCOUNT, amount: Money.parse('10', USDC), memo: { type: 'text', value: 'INV-PATH' } })
      const res = await tx.insertMovements([
        {
          tenantId: TENANT,
          network: 'public',
          source: 'horizon',
          externalId: 'p-1',
          account: ACCOUNT,
          direction: 'credit',
          kind: 'transfer',
          amount: Money.parse('10', NATIVE),
          counterAmount: Money.parse('100', USDC),
          memo: { type: 'text', value: 'INV-PATH' },
          ledger: 1,
          occurredAt: new Date('2026-10-06T00:00:00Z'),
        },
      ])
      const decision = decide(res.inserted[0]!, [{ expectation: exp, remaining: exp.amount }])
      expect(decision.outcome).toBe('exception')
      if (decision.outcome === 'exception') {
        expect(decision.code).toBe('WRONG_ASSET')
        expect(decision.detail).toContain(`customer sent 100.0000000 ${USDC})`)
      }
    })
  })
})
