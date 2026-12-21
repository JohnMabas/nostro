import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import type { Expectation, NewExpectation } from '@nostro-labs/nostro'
import { ConstraintError, UnregisteredTokenError, ValidationError, expectationMatches, resolveAssetForAmount } from '@nostro-labs/nostro'
import type { Args } from '../args.js'
import { COMMON, CliError, UsageError, flag, positionals, string, strings, tenant } from '../args.js'
import { withBackend } from '../backend.js'
import type { Command } from '../command.js'
import { COMMON_HELP } from '../command.js'
import { parseCsv } from '../csv.js'
import { expectationOf } from './expect.js'
import { clean, json, write } from '../io.js'

/** Column name in the file, mapped to the `expect` option it sets. */
const OPTION_OF: Readonly<Record<string, string>> = {
  account: 'account',
  amount: 'amount',
  asset: 'asset',
  muxed_id: 'muxed-id',
  memo_text: 'memo-text',
  memo_id: 'memo-id',
  memo_hash: 'memo-hash',
  due: 'due',
  expires: 'expires',
}
const REQUIRED = ['reference', 'account', 'amount'] as const
const SPECIAL = ['reference', 'direction', 'payers'] as const

/** Every column the file may have. `meta.<key>` is also allowed, for any key. */
function knownColumn(name: string): boolean {
  if (name.startsWith('meta.')) return name.length > 'meta.'.length
  return name in OPTION_OF || (SPECIAL as readonly string[]).includes(name)
}

/** One row as `expect` would see it: the reference, then its options. Throws a UsageError for a bad direction. */
function rowArgs(row: ReadonlyMap<string, string>): Args {
  const values: Record<string, string | boolean | string[]> = {}
  const payers: string[] = []
  const meta: string[] = []
  for (const [column, raw] of row) {
    if (raw === '' || column === 'reference') continue
    if (column === 'direction') {
      if (raw === 'debit') values.debit = true
      else if (raw !== 'credit') throw new UsageError(`direction must be credit or debit, not ${JSON.stringify(raw)}.`)
    } else if (column === 'payers') {
      payers.push(...raw.split('|').filter((p) => p !== ''))
    } else if (column.startsWith('meta.')) {
      meta.push(`${column.slice('meta.'.length)}=${raw}`)
    } else {
      values[OPTION_OF[column]!] = raw
    }
  }
  if (payers.length > 0) values.payer = payers
  if (meta.length > 0) values.meta = meta
  return { values, positionals: [row.get('reference') ?? ''], argv: [] }
}

/** The first field on which two expectations differ, or null when they are the same. */
function firstDifference(a: NewExpectation, b: Expectation): string | null {
  if (expectationMatches(a, b)) return null
  const fields: (keyof NewExpectation)[] = ['account', 'direction', 'amount', 'muxedId', 'memo', 'payers', 'dueAt', 'expiresAt', 'metadata']
  for (const key of fields) {
    const aa = (a as any)[key]
    const bb = (b as any)[key]
    const norm = (v: any) => {
      if (v === undefined || v === null) return null
      if (typeof v === 'bigint') return v.toString()
      if (v instanceof Date) return v.toISOString()
      if (Array.isArray(v)) return JSON.stringify(v)
      if (typeof v === 'object' && 'toString' in v && typeof v.toString === 'function' && key === 'amount') return v.toString()
      if (typeof v === 'object') return JSON.stringify(v)
      return v
    }
    if (JSON.stringify(norm(aa)) !== JSON.stringify(norm(bb))) return String(key)
  }
  return 'fields'
}

/** An expectation from earlier in the same file, with the defaults the store would give it. */
function asRecorded(e: NewExpectation | Expectation): Expectation {
  if ('status' in e) return e
  return {
    ...e,
    direction: e.direction ?? 'credit',
    muxedId: e.muxedId ?? null,
    memo: e.memo ?? null,
    payers: e.payers ?? [],
    dueAt: e.dueAt ?? null,
    expiresAt: e.expiresAt ?? null,
    metadata: e.metadata ?? {},
  } as unknown as Expectation
}

interface RowOutcome {
  readonly line: number
  readonly reference: string
  readonly kind: 'create' | 'skip' | 'conflict'
  readonly expectation?: NewExpectation
  readonly reason?: string
}
interface Refusal {
  readonly line: number
  readonly error: string
}

/** A table of rows, each with the line it came from and its named cells. */
interface Rows {
  readonly rows: readonly { line: number; cells: ReadonlyMap<string, string> }[]
  readonly refused: Refusal[]
}

function applyColumnMap(names: string[], map: ReadonlyMap<string, string>): string[] {
  return names.map((n) => map.get(n) ?? n)
}

function fromCsv(text: string, columnMap: ReadonlyMap<string, string> = new Map()): Rows {
  let records
  try {
    records = parseCsv(text)
  } catch (err) {
    throw new UsageError((err as Error).message)
  }
  const [header, ...rest] = records
  if (header === undefined) return { rows: [], refused: [] }
  const rawNames = header.cells.map((c) => c.trim())
  const mapped = applyColumnMap(rawNames, columnMap)
  const seen = new Set<string>()
  for (const name of mapped) {
    if (seen.has(name)) throw new UsageError(`Duplicate column ${JSON.stringify(name)} in the header after mapping.`)
    seen.add(name)
    if (!knownColumn(name)) throw new UsageError(`Unknown column ${JSON.stringify(name)} in the header.`)
  }
  for (const required of REQUIRED) {
    if (!mapped.includes(required)) throw new UsageError(`The header must have a ${required} column.`)
  }
  const rows: { line: number; cells: Map<string, string> }[] = []
  const refused: Refusal[] = []
  for (const record of rest) {
    if (record.cells.length !== mapped.length) {
      refused.push({ line: record.line, error: `expected ${mapped.length} cells, found ${record.cells.length}.` })
      continue
    }
    rows.push({ line: record.line, cells: new Map(mapped.map((name, i) => [name, record.cells[i]!])) })
  }
  return { rows, refused }
}

function fromJsonLines(text: string): Rows {
  const rows: { line: number; cells: Map<string, string> }[] = []
  const refused: Refusal[] = []
  const lines = text.split('\n')
  lines.forEach((raw, index) => {
    const line = index + 1
    if (raw.trim() === '') return
    let object: unknown
    try {
      object = JSON.parse(raw)
    } catch {
      refused.push({ line, error: 'not valid JSON.' })
      return
    }
    if (typeof object !== 'object' || object === null || Array.isArray(object)) {
      refused.push({ line, error: 'each line must be a JSON object.' })
      return
    }
    const cells = new Map<string, string>()
    let bad = false
    for (const [key, value] of Object.entries(object as Record<string, unknown>)) {
      if (!knownColumn(key)) { refused.push({ line, error: `Unknown field ${JSON.stringify(key)}.` }); bad = true; break }
      if (value === null) { cells.set(key, ''); continue }
      if (typeof value === 'string') { cells.set(key, value); continue }
      if (typeof value === 'number') {
        if (key === 'amount' || key === 'muxed_id' || key === 'memo_id') {
          refused.push({ line, error: `${key} must be a string, not a JSON number (write it quoted to avoid rounding).` }); bad = true; break
        }
        cells.set(key, String(value))
        continue
      }
      refused.push({ line, error: `${key} must be a string.` }); bad = true; break
    }
    if (!bad) rows.push({ line, cells })
  })
  return { rows, refused }
}

export const importCommand: Command = {
  name: 'import',
  summary: 'Record many expectations from a CSV or JSON Lines file, all or nothing',
  usage: '<file|-> [options]',
  help: `Reads expectations from a file (or standard input, with -) and records each one, as \`nostro expect\`
does, using the same validation.

CSV has a header row. Columns: reference, account, amount, asset, direction (credit or debit),
muxed_id, memo_text, memo_id, memo_hash, payers (G... accounts separated by |), due, expires, and
meta.<key> for each metadata key. JSON Lines has the same names as fields, one object per line.

Re-running is safe. A row whose reference is already recorded with the same fields is skipped. A row
whose reference is recorded with different fields is a conflict: it is reported and the recorded
expectation is never changed.

If any row is refused, nothing is written, and each refused row is listed with its line number. Use
--dry-run to check a file without writing.

Options:
  --format <f>        csv or jsonl (default: jsonl for .jsonl and .ndjson files, else csv)
  --dry-run           Check every row; write nothing
  --map <from=to>     Map a source column name to a nostro column (repeatable)
${COMMON_HELP}`,
  options: { ...COMMON, format: { type: 'string' }, 'dry-run': { type: 'boolean' }, map: { type: 'string', multiple: true } },
  async run(args, io) {
    const [source] = positionals(args, 1)
    if (source === undefined) throw new UsageError('Give the file to import, or - for standard input.')
    const tenantId = tenant(args, io)
    const dryRun = flag(args, 'dry-run')

    let text: string
    if (source === '-') {
      if (io.readStdin === undefined) throw new UsageError('Standard input is not available here.')
      text = await io.readStdin()
    } else {
      try {
        text = readFileSync(resolve(io.cwd, source), 'utf8')
      } catch (err) {
        throw new CliError(`Cannot read ${source}: ${(err as NodeJS.ErrnoException).code ?? 'unknown error'}.`)
      }
    }
    text = text.replace(/^\uFEFF/, '')

    const format = string(args, 'format') ?? (source.endsWith('.jsonl') || source.endsWith('.ndjson') ? 'jsonl' : 'csv')
    if (format !== 'csv' && format !== 'jsonl') throw new UsageError(`--format takes csv or jsonl, not ${JSON.stringify(format)}.`)

    const mapEntries = strings(args, 'map')
    const columnMap = new Map<string, string>()
    for (const m of mapEntries) {
      const eq = m.indexOf('=')
      if (eq < 1) throw new UsageError(`--map must be source=target, not ${JSON.stringify(m)}.`)
      columnMap.set(m.slice(0, eq), m.slice(eq + 1))
    }

    let parsed: Rows
    try {
      parsed = format === 'csv' ? fromCsv(text, columnMap) : fromJsonLines(text)
    } catch (err) {
      if (err instanceof UsageError) throw err
      throw new UsageError((err as Error).message)
    }

    const outcomes: RowOutcome[] = []
    const refused: Refusal[] = [...parsed.refused]
    const seen = new Map<string, NewExpectation>()

    const report = await withBackend(args, io, async (backend) => {
      for (const row of parsed.rows) {
        let expectation: NewExpectation
        try {
          const rawAsset = row.cells.get('asset')
          const resolved = rawAsset === undefined || rawAsset === ''
            ? undefined
            : await resolveAssetForAmount(backend, rawAsset)
          expectation = expectationOf(rowArgs(row.cells), tenantId, resolved)
        } catch (err) {
          if (err instanceof UsageError || err instanceof UnregisteredTokenError) {
            refused.push({ line: row.line, error: err.message })
            continue
          }
          throw err
        }
        const earlier = seen.get(expectation.reference) ?? (await backend.getExpectationByReference(tenantId, expectation.reference)) ?? null
        if (earlier === null) {
          seen.set(expectation.reference, expectation)
          outcomes.push({ line: row.line, reference: expectation.reference, kind: 'create', expectation })
          continue
        }
        const difference = firstDifference(expectation, asRecorded(earlier))
        if (difference === null) {
          outcomes.push({ line: row.line, reference: expectation.reference, kind: 'skip' })
        } else {
          outcomes.push({
            line: row.line,
            reference: expectation.reference,
            kind: 'conflict',
            reason: `differs in ${difference}; the recorded expectation is unchanged`,
          })
        }
      }

      const conflicts: { line: number; reference: string; kind: 'conflict'; reason: string }[] = outcomes.filter((o): o is { line: number; reference: string; kind: 'conflict'; reason: string } => o.kind === 'conflict')
      const toCreate = outcomes.filter((o) => o.kind === 'create') as { line: number; reference: string; kind: 'create'; expectation: NewExpectation }[]
      const skipped = outcomes.filter((o) => o.kind === 'skip').length

      if (backend.kind === 'remote') {
        // Remote: check whole file first (done above), then send in 100-row chunks.
        // Partial progress is possible if a later request fails; report what was recorded.
        if (dryRun) return { dryRun: true, created: 0, wouldCreate: toCreate.length, skipped, conflicts, refused }
        if (refused.length > 0 || conflicts.length > 0) return { dryRun: false, created: 0, wouldCreate: toCreate.length, skipped, conflicts, refused }
        let created = 0
        for (let i = 0; i < toCreate.length; i += 100) {
          const chunk = toCreate.slice(i, i + 100)
          try {
            const res = await backend.importExpectations(tenantId, chunk.map((c) => c.expectation), false)
            created += res.created
            for (const c of res.conflicts) conflicts.push({ line: chunk[c.line - 1]?.line ?? c.line, reference: c.reference, kind: 'conflict', reason: c.reason })
            for (const r of res.refused) refused.push({ line: chunk[r.line - 1]?.line ?? r.line, error: r.error })
            if (res.refused.length > 0 || res.conflicts.length > 0) {
              return { dryRun: false, created, wouldCreate: toCreate.length, skipped, conflicts, refused }
            }
          } catch (err) {
            const status = (err as { status?: number }).status
            if (status === 401 || status === 403) throw err
            // Request may have partially committed on the server; count what exists now.
            let recorded = 0
            for (const row of outcomes) {
              if (row.kind === 'skip') { recorded++; continue }
              if (row.kind !== 'create') continue
              const existing = await backend.getExpectationByReference(tenantId, row.reference).catch(() => null)
              if (existing !== null) recorded++
            }
            const e = err as { message?: string; detail?: string }
            refused.push({ line: chunk[0]!.line, error: `request failed after ${recorded} row(s) were recorded: ${clean(e.detail ?? e.message ?? String(err))}. Run again; already recorded rows will be skipped.` })
            return { dryRun: false, created: recorded, wouldCreate: toCreate.length, skipped, conflicts, refused }
          }
        }
        return { dryRun: false, created, wouldCreate: toCreate.length, skipped, conflicts, refused }
      }

      // Local: all-or-nothing.
      if (dryRun || refused.length > 0 || conflicts.length > 0 || toCreate.length === 0) {
        return { dryRun, created: 0, wouldCreate: toCreate.length, skipped, conflicts, refused }
      }
      try {
        const res = await backend.importExpectations(tenantId, toCreate.map((c) => c.expectation!), false)
        return { dryRun: false, created: res.created, wouldCreate: toCreate.length, skipped, conflicts, refused }
      } catch (err) {
        // keep parity with old behavior for unexpected constraint races
        if (err instanceof ConstraintError) throw new CliError(err.message)
        if (err instanceof ValidationError) throw new UsageError(err.message)
        throw err
      }
    })

    const created = report.created
    const skipped = report.skipped
    const conflicts = report.conflicts
    const refusedOut = report.refused
    const wrote = !report.dryRun && refusedOut.length === 0 && conflicts.length === 0

    if (flag(args, 'json')) {
      await write(
        io.stdout,
        json({
          dryRun: report.dryRun,
          created: wrote ? created : 0,
          wouldCreate: report.wouldCreate,
          skipped,
          conflicts: conflicts.map((c: any) => ({ line: c.line, reference: c.reference, reason: c.reason })),
          refused: refusedOut.map((r: any) => ({ line: r.line, error: r.error })),
        }),
      )
    } else {
      const problems = [
        ...refusedOut.map((r: any) => `line ${r.line}: ${clean(r.error)}`),
        ...conflicts.map((c: any) => `line ${c.line}: ${clean(c.reference)} ${clean(c.reason ?? '')}`),
      ]
      const summary = report.dryRun
        ? `Dry run: ${report.wouldCreate} would be created, ${skipped} already recorded, ${conflicts.length} conflict(s), ${refusedOut.length} refused. Nothing was written.`
        : refusedOut.length > 0 || conflicts.length > 0
          ? (created > 0
            ? `Imported ${created} before an error; ${skipped} already recorded, ${conflicts.length} conflict(s), ${refusedOut.length} refused. Run again; already recorded rows will be skipped.`
            : `Refused ${refusedOut.length} row(s); nothing was written.`)
          : `Imported: ${created} created, ${skipped} already recorded, ${conflicts.length} conflict(s).`
      await write(io.stdout, `${summary}\n${problems.slice(0, 10).map((p) => `${p}\n`).join('')}`)
      if (problems.length > 10) await write(io.stdout, `... and ${problems.length - 10} more (use --json for all)\n`)
    }
    return refusedOut.length > 0 || conflicts.length > 0 ? 1 : 0
  },
}
