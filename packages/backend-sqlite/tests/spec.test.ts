import { readFileSync } from 'node:fs'
import type Database from 'better-sqlite3'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { SQLITE_ROW, play, settle, toVector } from '../../../spec/vectors.mjs'
import { SQLiteBackendAdapter } from '../src/adapter.js'
import { SCHEMA_SQL } from '../src/schema.js'

const root = new URL('../../../', import.meta.url)
const vectors: any[] = JSON.parse(readFileSync(new URL('spec/vectors/jobs.json', root), 'utf8'))

describe('SQLite: the storage format in spec/', () => {
  let adapter: SQLiteBackendAdapter
  let db: Database.Database

  beforeEach(async () => {
    adapter = new SQLiteBackendAdapter({ path: ':memory:' })
    await adapter.connect()
    db = (adapter as unknown as { db: Database.Database }).db
  })

  afterEach(async () => {
    await adapter.disconnect()
  })

  it('uses the schema bytes in spec/sql/sqlite.sql', () => {
    expect(Buffer.from(SCHEMA_SQL), 'run `pnpm spec`').toEqual(readFileSync(new URL('spec/sql/sqlite.sql', root)))
  })

  it.each(vectors)('reads: $name', async ({ stored, read }) => {
    const columns = Object.keys(stored.sqlite)
    db.prepare(`INSERT INTO exyron_jobs (${columns.join(', ')}) VALUES (${columns.map(column => `@${column}`).join(', ')})`).run(stored.sqlite)
    expect(toVector(await adapter.getJob(read.id))).toEqual(read)
  })

  it.each(vectors)('stores: $name', async vector => {
    const windows = await play(adapter, vector)
    expect(settle('sqlite', db.prepare(SQLITE_ROW).get(vector.job.id), vector, windows)).toEqual(vector.stored.sqlite)
  })
})
