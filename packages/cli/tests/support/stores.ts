import { randomUUID } from 'node:crypto'
import { mkdtempSync, rmSync } from 'node:fs'
import { createRequire } from 'node:module'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import type { ExyronPlugin, JobStatus } from '@exyron/core'

/** One empty store for a test, and what the tool is told to find it. */
export interface TestStore {
  /** What `--store` is given */
  store: string
  /** The other options the tool needs to reach the same data */
  options: string[]
  plugin(): ExyronPlugin
  remove(): Promise<void>
  schemaObjects?(): Promise<unknown[]>
}

export interface StoreKind {
  name: 'SQLite' | 'Redis' | 'Postgres'
  skip: boolean
  /** The states the store counts for `exyron queues` */
  counts: JobStatus[]
  open(): Promise<TestStore>
}

// Real Redis and Postgres tests run only against servers named explicitly
const REDIS_URL = process.env['REDIS_URL']
const POSTGRES_URL = process.env['POSTGRES_URL']

/** The driver a storage package uses, for setting up and clearing away what a test needs. */
function driverOf<T>(storagePackage: string, driver: string): T {
  return createRequire(new URL(`../../../${storagePackage}/package.json`, import.meta.url))(driver) as T
}

interface RedisClient {
  keys(pattern: string): Promise<string[]>
  del(...keys: string[]): Promise<number>
  quit(): Promise<unknown>
}

interface PgPool {
  query(sql: string, params?: string[]): Promise<{ rows: unknown[] }>
  end(): Promise<void>
}

const ALL: JobStatus[] = ['pending', 'scheduled', 'active', 'completed', 'failed', 'dead']

export const KINDS: StoreKind[] = [
  {
    name: 'SQLite',
    skip: false,
    counts: ALL,
    async open() {
      const { sqlite } = await import('@exyron/backend-sqlite')
      const directory = mkdtempSync(join(tmpdir(), 'exyron-cli-'))
      const path = join(directory, 'queue.db')
      return {
        store: path,
        options: [],
        plugin: () => sqlite({ path }),
        remove: async () => { rmSync(directory, { recursive: true, force: true }) },
      }
    },
  },
  {
    name: 'Redis',
    skip: !REDIS_URL,
    counts: ['pending', 'active', 'dead'],
    async open() {
      const { redis } = await import('@exyron/backend-redis')
      const { Redis } = driverOf<{ Redis: new (url: string) => RedisClient }>('backend-redis', 'ioredis')
      const keyPrefix = `cli-${randomUUID()}`
      return {
        store: REDIS_URL!,
        options: ['--prefix', keyPrefix],
        plugin: () => redis({ url: REDIS_URL!, keyPrefix }),
        remove: async () => {
          const client = new Redis(REDIS_URL!)
          const keys = await client.keys(`${keyPrefix}*`)
          if (keys.length > 0) await client.del(...keys)
          await client.quit()
        },
      }
    },
  },
  {
    name: 'Postgres',
    skip: !POSTGRES_URL,
    counts: ALL,
    async open() {
      const { postgres } = await import('@exyron/backend-postgres')
      const { Pool } = driverOf<{ Pool: new (opts: { connectionString: string; max: number }) => PgPool }>('backend-postgres', 'pg')
      // A schema of its own, so tables can be dropped without disturbing other test files
      const schema = `cli_${randomUUID().replaceAll('-', '')}`
      const admin = new Pool({ connectionString: POSTGRES_URL!, max: 1 })
      await admin.query(`CREATE SCHEMA ${schema}`)
      const url = new URL(POSTGRES_URL!)
      url.searchParams.set('options', `-c search_path=${schema}`)
      const connectionString = url.toString()
      return {
        store: connectionString,
        options: [],
        plugin: () => postgres({ connectionString, max: 2 }),
        schemaObjects: async () => (await admin.query(
          'SELECT relname FROM pg_class WHERE relnamespace = $1::regnamespace',
          [schema],
        )).rows,
        remove: async () => {
          await admin.query(`DROP SCHEMA ${schema} CASCADE`)
          await admin.end()
        },
      }
    },
  },
]
