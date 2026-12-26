import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import Database from 'better-sqlite3'
import { expect, it, vi } from 'vitest'
import { describeFormat } from '../../core/tests/support/format-suite.js'
import { SQLiteBackendAdapter, sqlite } from '../src/index.js'
import { FORMAT } from '../src/schema.js'

const TABLE = 'CREATE TABLE IF NOT EXISTS exyron_meta (id INTEGER PRIMARY KEY CHECK (id = 1), major INTEGER NOT NULL, minor INTEGER NOT NULL)'

describeFormat('SQLite', FORMAT, async () => {
  const directory = mkdtempSync(join(tmpdir(), 'exyron-format-'))
  const path = join(directory, 'jobs.db')
  const raw = <T>(use: (db: Database.Database) => T): T => {
    const db = new Database(path)
    try {
      return use(db)
    } finally {
      db.close()
    }
  }
  const spoil = (sql: string) => async () => raw(db => db.exec(`DROP TABLE IF EXISTS exyron_meta; ${sql}`))
  return {
    plugin: () => sqlite({ path }),
    adapter: more => new SQLiteBackendAdapter({ path, ...more }),
    process: { module: new URL('../dist/index.js', import.meta.url).href, adapterClass: 'SQLiteBackendAdapter', opts: { path } },
    marker: async () => raw(db => {
      const table = db.prepare("SELECT 1 FROM sqlite_schema WHERE name = 'exyron_meta'").get()
      return table && db.prepare('SELECT major, minor FROM exyron_meta').get()
    }),
    setMarker: async ({ major, minor }) => {
      raw(db => db.exec(`${TABLE}; DELETE FROM exyron_meta; INSERT INTO exyron_meta VALUES (1, ${major}, ${minor})`))
    },
    removeMarker: async () => { raw(db => db.exec('DROP TABLE IF EXISTS exyron_meta')) },
    spoil: {
      'other columns': spoil("CREATE TABLE exyron_meta (version TEXT); INSERT INTO exyron_meta VALUES ('1.0')"),
      'a version in text': spoil("CREATE TABLE exyron_meta (major INTEGER, minor INTEGER); INSERT INTO exyron_meta VALUES ('one', 0)"),
      'a fraction': spoil('CREATE TABLE exyron_meta (major INTEGER, minor INTEGER); INSERT INTO exyron_meta VALUES (1.5, 0)'),
      'two rows': spoil('CREATE TABLE exyron_meta (major INTEGER, minor INTEGER); INSERT INTO exyron_meta VALUES (1, 0), (2, 0)'),
    },
    dump: async () => raw(db => {
      const schema = db.prepare('SELECT * FROM sqlite_schema ORDER BY name').all() as Array<{ type: string; name: string }>
      const tables = schema.filter(({ type }) => type === 'table').map(({ name }) => [name, db.prepare(`SELECT rowid, * FROM ${name}`).all()])
      return { journal: db.pragma('journal_mode'), changes: db.pragma('user_version'), schema, tables }
    }),
    cut: async adapter => {
      const { db } = adapter as unknown as { db: Database.Database }
      const prepare = vi.spyOn(db, 'prepare').mockImplementation(() => { throw new Error('disk I/O error') })
      return async () => { prepare.mockRestore() }
    },
    close: async () => { rmSync(directory, { recursive: true, force: true }) },
  }
})

it.each(['delete', 'wal'])('SQLite: a file with another major version and journal mode %s keeps every byte', async journal => {
  const directory = mkdtempSync(join(tmpdir(), 'exyron-format-'))
  const path = join(directory, 'app.db')
  try {
    const db = new Database(path)
    db.pragma(`journal_mode = ${journal}`)
    db.pragma('user_version = 41')
    db.exec(`CREATE TABLE notes (text TEXT); INSERT INTO notes VALUES ('mine'); ${TABLE}; INSERT INTO exyron_meta VALUES (1, 2, 0)`)
    db.close()
    const before = readFileSync(path)
    for (const skipSchemaSetup of [false, true]) {
      await expect(new SQLiteBackendAdapter({ path, skipSchemaSetup }).connect()).rejects.toMatchObject({ code: 'FORMAT_MISMATCH' })
      expect(readFileSync(path).equals(before)).toBe(true)
    }
    expect(existsSync(`${path}-wal`)).toBe(false)
  } finally {
    rmSync(directory, { recursive: true, force: true })
  }
})

it('SQLite: the version number of the application that owns the file is left alone', async () => {
  const directory = mkdtempSync(join(tmpdir(), 'exyron-format-'))
  const path = join(directory, 'app.db')
  const db = new Database(path)
  const adapter = new SQLiteBackendAdapter({ path })
  try {
    db.pragma('user_version = 41')
    await adapter.connect()
    expect(db.pragma('user_version', { simple: true })).toBe(41)
  } finally {
    await adapter.disconnect()
    db.close()
    rmSync(directory, { recursive: true, force: true })
  }
})
