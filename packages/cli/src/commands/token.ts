import {
  STROOP_DECIMALS,
  StellarRpcClient,
  contractAsset,
  contractIdOf,
  isValidContractAddress,
  parseAsset,
  passphraseOf,
  readTokenMetadata,
  tokenJson,
} from '@nostro-labs/nostro'
import { COMMON, UsageError, flag, positionals, string } from '../args.js'
import { stringSetting } from '../config.js'
import type { Command } from '../command.js'
import { COMMON_HELP, withStore } from '../command.js'
import { clean, json, table, write } from '../io.js'

const DEFAULT_RPC: Readonly<Record<string, string>> = {
  testnet: 'https://soroban-testnet.stellar.org',
  public: 'https://mainnet.sorobanrpc.com',
}

function rpcUrl(network: string, given: string | undefined, envUrl: string | undefined): string {
  const url = given ?? envUrl ?? DEFAULT_RPC[network]
  if (url === undefined) {
    throw new UsageError(`Network ${network} has no default Soroban RPC URL; pass --rpc <url>.`)
  }
  let parsed: URL
  try {
    parsed = new URL(url)
  } catch {
    throw new UsageError(`--rpc must be a URL, not ${JSON.stringify(url)}.`)
  }
  if (parsed.protocol !== 'https:' && parsed.protocol !== 'http:') {
    throw new UsageError(`--rpc must be an http(s) URL, not ${JSON.stringify(url)}.`)
  }
  return url
}

export const token: Command = {
  name: 'token',
  summary: 'Register and inspect Stellar Asset Contracts and SEP-41 contract tokens',
  usage: '<add|list> [options]',
  help: `Manages the token registry so contract tokens use their real decimals and Stellar Asset Contracts
canonicalise to CODE:ISSUER.

Subcommands:
  nostro token add <C...|contract:C...|CODE:ISSUER> [--network <name>] [--rpc <url>]
  nostro token list [--network <name>]

Options:
  --network <name>    testnet (default), public, or another label (env NOSTRO_NETWORK)
  --rpc <url>         Soroban RPC URL for reading decimals/symbol/name (env NOSTRO_RPC_URL)
${COMMON_HELP}`,
  options: {
    ...COMMON,
    network: { type: 'string' },
    rpc: { type: 'string' },
  },
  async run(args, io) {
    const [sub, target] = positionals(args, 2)
    if (sub !== 'add' && sub !== 'list') {
      throw new UsageError('Give a subcommand: nostro token add <id> or nostro token list.')
    }
    const net = stringSetting('network', args, io, 'testnet').value!
    const asJson = flag(args, 'json')

    if (sub === 'list') {
      if (target !== undefined) throw new UsageError(`Unexpected argument ${JSON.stringify(target)}.`)
      const rows = await withStore(args, io, (store) =>
        store.listTokenRegistrations({ ...(string(args, 'network') === undefined ? {} : { network: net }) }),
      )
      if (asJson) {
        await write(io.stdout, json(rows.map(tokenJson)))
        return 0
      }
      if (rows.length === 0) {
        await write(io.stdout, 'No tokens registered.\n')
        return 0
      }
      await write(
        io.stdout,
        table([
          ['NETWORK', 'ASSET', 'CANONICAL', 'DECIMALS', 'SYMBOL', 'NAME', 'CONTRACT'],
          ...rows.map((t) => [
            t.network,
            t.asset,
            t.canonicalAsset ?? '-',
            String(t.decimals),
            t.symbol ?? '-',
            t.name ?? '-',
            t.contractId ?? '-',
          ]),
        ]),
      )
      return 0
    }

    if (target === undefined || target.trim() === '') {
      throw new UsageError('Give the contract id (C... or contract:C...) or classic asset (CODE:ISSUER).')
    }
    const contractCandidate = target.startsWith('contract:') ? target.slice('contract:'.length) : target
    if (isValidContractAddress(contractCandidate)) {
      const url = rpcUrl(net, string(args, 'rpc'), io.env.NOSTRO_RPC_URL)
      const client = new StellarRpcClient({
        url,
        ...(io.fetch === undefined ? {} : { fetch: io.fetch }),
      })
      const meta = await readTokenMetadata({ client, contractId: contractCandidate })
      const assetId = contractAsset(contractCandidate)
      const saved = await withStore(args, io, async (store) => {
        // Check whether a classic asset already registered this SAC id.
        const existingClassic = (await store.listTokenRegistrations({ network: net })).find(
          (t) => t.contractId === contractCandidate && t.canonicalAsset === null,
        )
        return store.transaction((tx) =>
          tx.upsertTokenRegistration({
            network: net,
            asset: assetId,
            canonicalAsset: existingClassic?.asset ?? null,
            contractId: contractCandidate,
            decimals: meta.decimals,
            symbol: meta.symbol || null,
            name: meta.name || null,
          }),
        )
      })
      if (asJson) {
        await write(io.stdout, json(tokenJson(saved)))
      } else {
        const canonicalNote = saved.canonicalAsset === null ? '' : ` (canonical: ${saved.canonicalAsset})`
        await write(
          io.stdout,
          `Registered ${saved.asset} on ${saved.network} with ${saved.decimals} decimals` +
            `${saved.symbol ? ` (${clean(saved.symbol)})` : ''}${canonicalNote}.\n`,
        )
      }
      return 0
    }

    // Classic asset CODE:ISSUER
    let classic
    try {
      classic = parseAsset(target)
    } catch (err) {
      throw new UsageError((err as Error).message)
    }
    if (classic === 'native') {
      throw new UsageError('native XLM does not need registration.')
    }
    const passphrase = passphraseOf(net)
    const sac = passphrase === null ? null : contractIdOf(classic, passphrase)
    const saved = await withStore(args, io, (store) =>
      store.transaction(async (tx) => {
        const row = await tx.upsertTokenRegistration({
          network: net,
          asset: classic,
          contractId: sac,
          decimals: STROOP_DECIMALS,
        })
        if (sac !== null) {
          await tx.upsertTokenRegistration({
            network: net,
            asset: contractAsset(sac),
            canonicalAsset: classic,
            contractId: sac,
            decimals: STROOP_DECIMALS,
          })
        }
        return row
      }),
    )
    if (asJson) {
      await write(io.stdout, json(tokenJson(saved)))
    } else {
      await write(
        io.stdout,
        `Registered ${saved.asset} on ${saved.network}${sac === null ? '' : ` (SAC ${sac})`} with ${saved.decimals} decimals.\n`,
      )
    }
    return 0
  },
}
