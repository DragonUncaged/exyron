import { randomUUID } from 'node:crypto'
import { Pool } from 'pg'
import { expect, it, vi } from 'vitest'
import { FORMAT_CHECK_INTERVAL, createJob } from '../../core/src/index.js'
import type { Job } from '../../core/src/index.js'
import { breakableProxy, describeFormat } from '../../core/tests/support/format-suite.js'
import { gate, until } from '../../core/tests/support/lifecycle-suite.js'
import { PostgresBackendAdapter, postgres } from '../src/index.js'
import { FORMAT } from '../src/schema.js'

// Real Postgres tests run only against a server named explicitly in POSTGRES_URL.
const POSTGRES_URL = process.env['POSTGRES_URL']

const TABLE = 'CREATE TABLE IF NOT EXISTS exyron_meta (id INTEGER PRIMARY KEY CHECK (id = 1), major INTEGER NOT NULL, minor INTEGER NOT NULL)'

describeFormat('Postgres', FORMAT, async () => {
  const schema = `format_${randomUUID().replaceAll('-', '')}`
  const direct = new URL(POSTGRES_URL!)
  direct.searchParams.set('options', `-c search_path=${schema}`)
  const raw = new Pool({ connectionString: direct.toString(), max: 1 })
  await raw.query(`CREATE SCHEMA ${schema}`)
  const proxy = await breakableProxy(direct, 5432)
  const opts = { connectionString: proxy.url.toString(), max: 4 }
  const spoil = (sql: string) => () => raw.query(`DROP TABLE IF EXISTS exyron_meta; ${sql}`)
  return {
    plugin: () => postgres(opts),
    adapter: more => new PostgresBackendAdapter({ ...opts, ...more }),
    process: { module: new URL('../dist/index.js', import.meta.url).href, adapterClass: 'PostgresBackendAdapter', opts: { ...opts, max: 1 } },
    marker: async () => {
      const { rows: [table] } = await raw.query(`SELECT to_regclass('exyron_meta') AS name`)
      return table.name === null ? undefined : (await raw.query('SELECT major, minor FROM exyron_meta')).rows[0]
    },
    setMarker: async ({ major, minor }) => {
      await raw.query(`${TABLE}; DELETE FROM exyron_meta; INSERT INTO exyron_meta VALUES (1, ${major}, ${minor})`)
    },
    removeMarker: async () => { await raw.query('DROP TABLE IF EXISTS exyron_meta') },
    spoil: {
      'other columns': spoil(`CREATE TABLE exyron_meta (version TEXT); INSERT INTO exyron_meta VALUES ('1.0')`),
      'a version in text': spoil(`CREATE TABLE exyron_meta (major TEXT, minor TEXT); INSERT INTO exyron_meta VALUES ('1', '0')`),
      'no value': spoil('CREATE TABLE exyron_meta (major INTEGER, minor INTEGER); INSERT INTO exyron_meta VALUES (1, NULL)'),
      'two rows': spoil('CREATE TABLE exyron_meta (major INTEGER, minor INTEGER); INSERT INTO exyron_meta VALUES (1, 0), (2, 0)'),
    },
    dump: async () => {
      const { rows: objects } = await raw.query(
        'SELECT relname, relkind, relfilenode, relnatts FROM pg_class WHERE relnamespace = $1::regnamespace ORDER BY relname', [schema])
      const tables = objects.filter(object => object.relkind === 'r').map(object => object.relname)
      const rows = []
      // xmin and ctid differ after any write to a row, even one that changes no value
      for (const table of tables) rows.push([table, (await raw.query(`SELECT xmin, ctid, * FROM ${table} ORDER BY ctid`)).rows])
      return { objects, rows }
    },
    cut: () => proxy.cut(),
    close: async () => {
      await raw.query(`DROP SCHEMA ${schema} CASCADE`)
      await raw.end()
      await proxy.close()
    },
  }
}, { skip: !POSTGRES_URL })

const refusal = { code: 'FORMAT_MISMATCH' }
type UnderWay = {
  call: string
  prepare?: (adapter: PostgresBackendAdapter, job: Job) => Promise<unknown>
  run: (adapter: PostgresBackendAdapter, job: Job) => Promise<unknown>
  answer: object
  left?: Job['status']
}

it.skipIf(!POSTGRES_URL).each<UnderWay>([
  { call: 'an add', run: (adapter, job) => adapter.enqueueBulk([job]), answer: refusal },
  { call: 'a group with an add', run: (adapter, job) => adapter.atomic([{ type: 'enqueue', job }]), answer: refusal },
  {
    call: 'a claim',
    prepare: (adapter, job) => adapter.enqueue(job),
    run: (adapter, job) => adapter.dequeue(job.queue, 1),
    answer: refusal,
    left: 'pending',
  },
  {
    call: 'a promotion',
    prepare: (adapter, job) => adapter.scheduleAt(job, new Date(Date.now() - 1000)),
    run: adapter => adapter.pollScheduled(new Date(), 1),
    answer: [],
    left: 'scheduled',
  },
])('Postgres rolls back $call already in progress when the marker changes', async ({ prepare, run, answer, left }) => {
  const schema = `format_${randomUUID().replaceAll('-', '')}`
  const url = new URL(POSTGRES_URL!)
  url.searchParams.set('options', `-c search_path=${schema}`)
  const raw = new Pool({ connectionString: url.toString(), max: 2 })
  const adapter = new PostgresBackendAdapter({ connectionString: url.toString() })
  const refused = gate()
  adapter.onFormatMismatch(() => refused.open())
  vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] })
  try {
    await raw.query(`CREATE SCHEMA ${schema}`)
    await adapter.connect()
    const job = createJob('work', {})
    await prepare?.(adapter, job)
    const locker = await raw.connect()
    let result: Promise<unknown>
    try {
      await locker.query('BEGIN; LOCK TABLE exyron_jobs IN SHARE MODE')
      result = run(adapter, job).catch((error: unknown) => error)
      await until(async () => (await locker.query(
        'SELECT 1 FROM pg_stat_activity WHERE pg_backend_pid() = ANY(pg_blocking_pids(pid))',
      )).rows.length > 0, 'the call is blocked on the jobs table')
      await raw.query(`UPDATE exyron_meta SET major = ${FORMAT.major + 1} WHERE id = 1`)
      vi.advanceTimersByTime(FORMAT_CHECK_INTERVAL)
      await refused.opened
    } finally {
      await locker.query('ROLLBACK').finally(() => locker.release())
    }

    expect(await result).toMatchObject(answer)
    expect((await adapter.getJob(job.id))?.status).toBe(left)
  } finally {
    vi.useRealTimers()
    await adapter.disconnect()
    await raw.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`)
    await raw.end()
  }
})
