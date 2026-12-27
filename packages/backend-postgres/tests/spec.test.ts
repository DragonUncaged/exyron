import { randomUUID } from 'node:crypto'
import { readFileSync } from 'node:fs'
import { Pool } from 'pg'
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest'
import { POSTGRES_BIGINT, POSTGRES_REFUSAL_CODES, POSTGRES_ROW, fromVector, play, postgresRow, settle, toVector } from '../../../spec/vectors.mjs'
import { PostgresBackendAdapter, deserializeJobRow, serializeJobParams } from '../src/adapter.js'
import { SCHEMA_SQL } from '../src/schema.js'

// Real Postgres tests run only against a server named explicitly in POSTGRES_URL.
const POSTGRES_URL = process.env['POSTGRES_URL']

const root = new URL('../../../', import.meta.url)
const all: any[] = JSON.parse(readFileSync(new URL('spec/vectors/jobs.json', root), 'utf8'))
const vectors = all.filter(({ stored }) => stored.postgres)

describe('Postgres: the storage format in spec/', () => {
  it('uses the schema bytes in spec/sql/postgres.sql', () => {
    expect(Buffer.from(SCHEMA_SQL), 'run `pnpm spec`').toEqual(readFileSync(new URL('spec/sql/postgres.sql', root)))
  })

  it.each(vectors)('reads: $name', ({ stored, read }) => {
    expect(toVector(deserializeJobRow(postgresRow(stored.postgres)))).toEqual(read)
  })

  it.each(vectors.filter(({ job, steps }) => steps.length === 1 && job.status === 'pending'))('writes: $name', ({ job, stored }) => {
    // The parameters follow the columns, except for what a new job does not have and what Postgres fills in
    const { completion_token: token, confirmed_at: confirmed, seq, ...row } = postgresRow(stored.postgres)
    expect([token, confirmed]).toEqual([null, null])
    for (const column of POSTGRES_BIGINT) if (row[column] !== null) row[column] = Number(row[column])
    const params = serializeJobParams(fromVector(job))
    const columns = Object.keys(row)
    expect(params).toHaveLength(columns.length)
    const written = Object.fromEntries(columns.map((column, i) => [column, params[i]]))
    for (const column of ['payload', 'error', 'meta']) {
      if (written[column] !== null) written[column] = JSON.parse(written[column] as string)
    }
    expect(written).toEqual(row)
  })
})

describe.skipIf(!POSTGRES_URL)('Postgres: the storage format in spec/, on a server', () => {
  const schema = `spec_${randomUUID().replaceAll('-', '')}`
  let pool: Pool
  let adapter: PostgresBackendAdapter
  const cleanup: Array<() => Promise<unknown>> = []

  beforeAll(async () => {
    const url = new URL(POSTGRES_URL!)
    url.searchParams.set('options', `-c search_path=${schema}`)
    pool = new Pool({ connectionString: url.toString(), max: 1 })
    cleanup.push(() => pool.end())
    await pool.query(`CREATE SCHEMA ${schema}`)
    cleanup.push(() => pool.query(`DROP SCHEMA ${schema} CASCADE`))
    adapter = new PostgresBackendAdapter({ connectionString: url.toString(), max: 1 })
    cleanup.push(() => adapter.disconnect())
    await adapter.connect()
  })

  afterAll(async () => {
    const errors: unknown[] = []
    for (const release of cleanup.reverse()) {
      try {
        await release()
      } catch (error) {
        errors.push(error)
      }
    }
    if (errors.length) throw new AggregateError(errors, 'Postgres vector test cleanup failed')
  })

  beforeEach(async () => { await pool.query(`DELETE FROM ${schema}.exyron_jobs`) })

  it.each(vectors)('stores: $name', async vector => {
    const windows = await play(adapter, vector)
    const { rows: [row] } = await pool.query(POSTGRES_ROW, [vector.job.id])
    expect(settle('postgres', row, vector, windows)).toEqual(vector.stored.postgres)
  })

  it.each(all.filter(({ stored }) => !stored.postgres))('refuses: $name', async vector => {
    const code = POSTGRES_REFUSAL_CODES.get(vector.name)
    expect(code).toBeDefined()
    await expect(play(adapter, vector)).rejects.toMatchObject({ code })
  })
})
