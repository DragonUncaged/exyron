// Makes spec/vectors/*.json by running the built packages, and holds what their tests need to run the
// vectors again. `pnpm spec:vectors` needs `pnpm build` first, and a Redis and a Postgres server that may be
// written to, named in REDIS_URL and POSTGRES_URL. It uses a key prefix and a schema of its own and removes both.
import { randomUUID } from 'node:crypto'
import { mkdirSync, realpathSync, writeFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { isDeepStrictEqual } from 'node:util'
import { fileURLToPath } from 'node:url'

// ─── Jobs ────────────────────────────────────────────────────────────────────

const DATES = ['createdAt', 'startedAt', 'completedAt', 'runAt', 'deadline']

/** A job as the vectors write it: times as text, and nothing for a field that is not set. */
export const toVector = job => JSON.parse(JSON.stringify(job))

/** The job a vector describes. */
export function fromVector(vector) {
  const job = structuredClone(vector)
  for (const field of DATES) if (job[field] !== undefined) job[field] = new Date(job[field])
  if (job.backoff === 'custom') job.backoff = () => 0 // a function has no form in JSON
  return job
}

/** What the stores are asked to do with a job, one entry for each kind of step. */
const STEPS = {
  enqueue: (store, { job }) => store.enqueue(job),
  schedule: (store, { job }) => store.scheduleAt(job, job.runAt),
  promote: (store, { job }) => store.pollScheduled(job.runAt, 1),
  claim: async (store, held) => {
    [held.claim] = await store.dequeue(held.job.queue, 1)
    const { completionToken, ...claimed } = held.claim ?? {}
    if (!completionToken || !isDeepStrictEqual(toVector(claimed), toVector(await store.getJob(held.job.id)))) {
      throw new Error(`the claim did not hand out job ${held.job.id}`)
    }
  },
  complete: (store, { claim }, { result }) => store.ack(claim.id, claim.completionToken, result),
  retry: (store, { claim }, { reason, delay }) =>
    store.nack(claim.id, { requeue: true, reason, delay, completionToken: claim.completionToken }),
  dead: (store, { claim }, { reason }) =>
    store.nack(claim.id, { deadLetter: true, reason, completionToken: claim.completionToken }),
  fail: (store, { claim }, { reason }) =>
    store.nack(claim.id, { requeue: false, reason, completionToken: claim.completionToken }),
  return: (store, { claim }, { countAttempt }) => store.returnJobs([claim], { countAttempt }),
  update: (store, { claim }, { updates }) =>
    store.atomic([{ type: 'update', jobId: claim.id, updates, completionToken: claim.completionToken }]),
}

/** Take a job through its steps on a store, starting from an empty one. */
export async function play(store, { job, steps }) {
  const held = { job: fromVector(job) }
  const windows = {}
  for (const { do: step, ...args } of steps) {
    const start = Date.now()
    await STEPS[step](store, held, args)
    const end = Date.now()
    if (step === 'claim') windows.started_at = [start, end]
    if (step === 'complete') windows.completed_at = [start, end]
    if (step === 'return') windows.started_at = null
    if (step === 'retry') {
      const delay = args.delay ?? 0
      windows.run_at = delay > 0 ? [start + delay, end + delay] : null
    }
  }
  return windows
}

const TIME = /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$/
const UUID = /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/
const TOKEN = { redis: /^.+:\d{11,16}$/, postgres: UUID, sqlite: UUID }
const FIXED = {
  completion_token: 'token',
  started_at: '2026-01-02T03:05:00.000Z',
  completed_at: '2026-01-02T03:06:00.000Z',
  run_at: '2026-01-02T03:07:00.000Z',
}

/** Check stored times before fixing the values that differ from run to run. */
export function settle(kind, stored, { job, steps }, windows) {
  const redis = kind === 'redis'
  const packed = redis ? JSON.parse(stored._ext) : null
  const clear = redis ? '' : null
  const expected = {
    created_at: job.createdAt,
    started_at: job.startedAt ?? clear,
    completed_at: job.completedAt ?? clear,
    deadline: job.deadline ?? null,
    run_at: job.runAt ?? null,
  }
  if (redis) {
    for (const [field, value] of [['run_at', job.runAt], ['deadline', job.deadline]]) {
      if (packed[field] !== value) throw new Error(`${kind}: packed ${field} must equal ${value}`)
    }
    delete expected.deadline
    expected.run_at = steps.some(step => step.do === 'schedule') ? String(Date.parse(job.runAt)) : undefined
  }

  const settled = {}
  const fields = redis ? Object.keys(stored).sort() : Object.keys(stored)
  for (const field of fields) {
    const value = stored[field]
    settled[field] = value instanceof Date ? value.toISOString() : value
  }
  for (const [field, value] of Object.entries(expected)) {
    const actual = settled[field]
    const window = windows[field]
    if (window) {
      const milliseconds = redis && field === 'run_at'
      const time = (milliseconds ? /^\d{13}$/ : TIME).test(actual)
        ? (milliseconds ? Number(actual) : Date.parse(actual))
        : NaN
      if (!(time >= window[0] && time <= window[1])) {
        throw new Error(`${kind}: ${field} ${actual} is outside the expected window [${window.join(', ')}]`)
      }
      settled[field] = milliseconds ? String(Date.parse(FIXED[field])) : FIXED[field]
    } else if (actual !== (window === null ? clear : value)) {
      throw new Error(`${kind}: ${field} has an unexpected value: ${actual}`)
    }
  }
  // The clock of the server writes this one on Postgres, so it can lie outside the window of the claim
  if (settled.confirmed_at) {
    if (!TIME.test(settled.confirmed_at)) throw new Error(`${kind}: confirmed_at has an unexpected form`)
    settled.confirmed_at = FIXED.started_at
  }
  if (settled.seq) settled.seq = 1
  if (settled._nack) {
    if (!UUID.test(settled._nack)) throw new Error(`${kind}: _nack has an unexpected form`)
    settled._nack = 'call'
  }
  if (settled.completion_token) {
    if (!TOKEN[kind].test(settled.completion_token)) throw new Error(`${kind}: completion_token has an unexpected form`)
    settled.completion_token = FIXED.completion_token
  }
  return settled
}

export async function settleRedis(redis, prefix, stored, vector, windows) {
  const settled = settle('redis', stored, vector, windows)
  let delayed = false
  for (const step of vector.steps) {
    if (step.do === 'schedule') delayed = true
    if (step.do === 'promote') delayed = false
    if (step.do === 'retry') delayed = step.delay > 0
  }
  // The job is alone in the store, so after a promotion nothing may be left
  const waiting = await redis.zcard(`${prefix}:scheduled`)
  if (waiting !== (delayed ? 1 : 0)) throw new Error(`redis: ${waiting} members in the delayed set`)
  const member = stored._scheduled_member
  if (delayed || member !== undefined) {
    if (!member) throw new Error('redis: missing _scheduled_member for a delayed job')
    const score = await redis.zscore(`${prefix}:scheduled`, member)
    if (score === null || !stored.run_at || Number(score) !== Number(stored.run_at)) {
      throw new Error(`redis: delayed member ${member} has score ${score}, expected run_at ${stored.run_at}`)
    }
  }
  return settled
}

/** The columns the Postgres driver gives as text, because a number may not hold their largest values. */
export const POSTGRES_BIGINT = ['timeout', 'backoff_base', 'backoff_cap']
/** JSON columns as their text, and the times in milliseconds as numbers. */
export const POSTGRES_ROW = `SELECT *, payload::text, error::text, meta::text, ${POSTGRES_BIGINT.map(column => `${column}::float8`).join(', ')} FROM exyron_jobs WHERE id = $1`
export const SQLITE_ROW = 'SELECT * FROM exyron_jobs WHERE id = ?'
export const POSTGRES_REFUSAL_CODES = new Map([
  ['a NUL character in the name', '22021'],
])

const base = {
  id: '01KE0000000000000000000000',
  queue: 'mail',
  name: 'mail.send',
  payload: { to: 'a@example.com', count: 2 },
  priority: 0,
  maxRetries: 3,
  attempt: 1,
  backoff: 'exponential',
  timeout: 30000,
  status: 'pending',
  createdAt: '2026-01-02T03:04:05.678Z',
  meta: {},
}
const enqueue = { do: 'enqueue' }
const claim = { do: 'claim' }
const everyField = {
  ...base,
  schemaVersion: 2,
  priority: 7,
  deadline: '2026-02-01T00:00:00.000Z',
  runAt: '2026-01-02T03:04:05.000Z',
  cron: '*/5 * * * *',
  tenantId: 'tenant-1',
  idempotencyKey: 'order-42',
  maxRetries: 5,
  attempt: 2,
  backoff: 'linear',
  backoffBase: 500,
  backoffCap: 60000,
  backoffJitter: false,
  timeout: 0,
  workflowId: 'workflow-1',
  stepId: 'step-1',
  parentJobId: 'parent-1',
  traceId: '4bf92f3577b34da6a3ce929d0e0e4736',
  spanId: '00f067aa0ba902b7',
  result: { sent: true },
  error: { message: 'first try failed', code: 'SMTP_421', stack: 'Error: first try failed\n    at send', category: 'transient', retryable: true },
  startedAt: '2026-01-02T03:04:06.000Z',
  completedAt: '2026-01-02T03:04:07.010Z',
  meta: { source: 'test', nested: { list: [1, 'two', null] } },
}

/** `without` names the stores that refuse the job. */
const JOBS = [
  { name: 'ordinary job', job: base, steps: [enqueue] },
  { name: 'every optional field', job: everyField, steps: [enqueue] },
  {
    name: 'empty text in every optional text field, and zero in every number',
    job: {
      ...base, tenantId: '', idempotencyKey: '', cron: '', workflowId: '', stepId: '', parentJobId: '', traceId: '',
      spanId: '', schemaVersion: 0, backoffBase: 0, backoffCap: 0, maxRetries: 0, attempt: 0, timeout: 0,
    },
    steps: [enqueue],
  },
  { name: 'payload null', job: { ...base, payload: null }, steps: [enqueue] },
  { name: 'payload false', job: { ...base, payload: false }, steps: [enqueue] },
  { name: 'payload of empty text', job: { ...base, payload: '' }, steps: [enqueue] },
  { name: 'payload of an empty list', job: { ...base, payload: [] }, steps: [enqueue] },
  {
    name: 'text that needs escaping, and names outside ASCII',
    job: { ...base, id: 'id:with:colons', queue: 'post:é 日本', name: 'näme "q"', payload: { text: 'quote " backslash \\ newline \n tab \t slash / 日本 😀 \u2028 <&>' } },
    steps: [enqueue],
  },
  {
    name: 'numbers at the edge',
    job: { ...base, payload: { max: 9007199254740991, min: -9007199254740991, fraction: 0.1, small: 1e-7, large: 1e21, negative: -1.5 } },
    steps: [enqueue],
  },
  { name: 'payload keys in an order of their own', job: { ...base, payload: { zebra: 1, a: { d: 1, c: 2 }, bb: 3 } }, steps: [enqueue] },
  { name: 'a NUL character in the payload and the metadata', job: { ...base, payload: { text: 'a\u0000b' }, meta: { text: '\u0000' } }, steps: [enqueue] },
  { name: 'a NUL character in the name', job: { ...base, name: 'a\u0000b' }, steps: [enqueue], without: ['postgres'] },
  { name: 'negative priority', job: { ...base, priority: -3 }, steps: [enqueue] },
  { name: 'highest priority', job: { ...base, priority: 2147483647 }, steps: [enqueue] },
  { name: 'times above 32 bits', job: { ...base, timeout: 2147483648, backoffBase: 5000000000, backoffCap: 9007199254740991 }, steps: [enqueue] },
  { name: 'jitter switched on', job: { ...base, backoffJitter: true }, steps: [enqueue] },
  { name: 'a backoff function', job: { ...base, backoff: 'custom' }, steps: [enqueue] },
  { name: 'scheduled', job: { ...base, status: 'scheduled', runAt: '2026-01-03T00:00:00.000Z' }, steps: [{ do: 'schedule' }] },
  { name: 'scheduled, then promoted', job: { ...base, status: 'scheduled', runAt: '2026-01-03T00:00:00.000Z' }, steps: [{ do: 'schedule' }, { do: 'promote' }] },
  { name: 'claimed', job: base, steps: [enqueue, claim] },
  { name: 'completed with a result', job: base, steps: [enqueue, claim, { do: 'complete', result: '{"sent":true}' }] },
  { name: 'completed with a result of null', job: base, steps: [enqueue, claim, { do: 'complete', result: 'null' }] },
  { name: 'completed with a result of false', job: base, steps: [enqueue, claim, { do: 'complete', result: 'false' }] },
  { name: 'completed with a result of empty text', job: base, steps: [enqueue, claim, { do: 'complete', result: '""' }] },
  { name: 'completed without a result', job: base, steps: [enqueue, claim, { do: 'complete' }] },
  { name: 'waiting for a retry', job: base, steps: [enqueue, claim, { do: 'retry', reason: 'connection lost', delay: 5000 }] },
  { name: 'retried at once', job: base, steps: [enqueue, claim, { do: 'retry', reason: 'connection lost' }] },
  { name: 'retried without a reason', job: base, steps: [enqueue, claim, { do: 'retry' }] },
  {
    name: 'a retry at once of a job that was enqueued with a run time and an error',
    job: { ...base, runAt: '2026-01-02T03:04:05.000Z', error: { message: 'older', code: 'OLD', retryable: false } },
    steps: [enqueue, claim, { do: 'retry', reason: 'newer' }],
  },
  { name: 'dead', job: base, steps: [enqueue, claim, { do: 'dead', reason: 'gave up' }] },
  { name: 'failed', job: base, steps: [enqueue, claim, { do: 'fail', reason: 'refused' }] },
  { name: 'failed with empty text as the reason', job: base, steps: [enqueue, claim, { do: 'fail', reason: '' }] },
  { name: 'handed back', job: base, steps: [enqueue, claim, { do: 'return', countAttempt: false }] },
  { name: 'handed back, with the attempt counted', job: base, steps: [enqueue, claim, { do: 'return', countAttempt: true }] },
  {
    name: 'result, error with a code, and meta changed while it runs',
    job: { ...base, meta: { source: 'test' }, error: { message: 'older', retryable: true } },
    steps: [enqueue, claim, { do: 'update', updates: { result: { part: 1 }, error: { message: 'slow', code: 'E_SLOW', retryable: true }, meta: { progress: 50 } } }],
  },
  { name: 'result set to null while it runs', job: base, steps: [enqueue, claim, { do: 'update', updates: { result: null } }] },
]

// ─── Backoff ─────────────────────────────────────────────────────────────────

export const backoffDelay = (Exyron, vector) => new Exyron().calculateBackoff({ ...vector, backoffJitter: false })

const BACKOFF = ['fixed', 'linear', 'exponential'].flatMap(backoff => [
  ...[1, 2, 3, 4, 9, 10, 301, 2000].map(attempt => ({ backoff, attempt })),
  ...[1, 2, 5, 6].map(attempt => ({ backoff, backoffBase: 250, backoffCap: 4000, attempt })),
  { backoff, backoffBase: 5000, backoffCap: 1000, attempt: 1 },
  { backoff, backoffBase: 0, attempt: 3 },
  { backoff, backoffBase: 1000, backoffCap: 0, attempt: 3 },
  ...[1, 3].map(attempt => ({ backoff, backoffBase: 0.5, attempt })),
])

// ─── Failures ────────────────────────────────────────────────────────────────

/** What the library asks its store to do about a job, and the outcome that has: retry, dead or fail. */
export async function decide(Exyron, { status = 'active', attempt, maxRetries, event }) {
  const job = { ...fromVector(base), status, attempt, maxRetries, backoff: 'fixed', backoffBase: 5000, backoffJitter: false }
  let decision
  const store = {
    name: 'vectors', type: 'vectors', connect: async () => {}, disconnect: async () => {}, pollScheduled: async () => [],
    dequeue: async () => [{ ...job, completionToken: 'token' }],
    listJobs: async () => ({ data: [job], total: 1, limit: 1, offset: 0, hasMore: false }),
    nack: async (_id, opts) => { decision = opts; return true },
  }
  const queue = new Exyron()
  queue.use({ name: 'vectors', version: '0', provides: 'backend', init: kernel => kernel.expose('backend', store) })
  if (event.kind !== 'no handler') {
    queue.handle(job.name, async ctx => {
      if (event.kind === 'throw') throw Object.assign(new Error(event.message), event.category && { category: event.category })
      if (event.kind === 'dead letter') ctx.deadLetter(event.reason)
      if (event.kind === 'requeue') ctx.requeue({ delay: event.delay })
    })
  }
  await queue.start()
  try {
    if (event.kind === 'purge') await queue.deadLetter.purge()
    else await queue.processNext(job.queue)
  } finally {
    await queue.stop()
  }
  const outcome = decision.deadLetter ? 'dead' : decision.requeue === false ? 'fail' : 'retry'
  return {
    outcome,
    ...(outcome === 'retry' && { delay: decision.delay ?? 0 }),
    ...(decision.reason !== undefined && { reason: decision.reason }),
  }
}

const thrown = (message, category) => ({ kind: 'throw', message, ...(category && { category }) })
const FAILURES = [
  { name: 'first of three runs', attempt: 1, maxRetries: 3, event: thrown('boom') },
  { name: 'second of three runs', attempt: 2, maxRetries: 3, event: thrown('boom') },
  { name: 'last of three runs', attempt: 3, maxRetries: 3, event: thrown('boom') },
  { name: 'past the last run', attempt: 4, maxRetries: 3, event: thrown('boom') },
  { name: 'a single run', attempt: 1, maxRetries: 1, event: thrown('boom') },
  { name: 'no runs allowed', attempt: 1, maxRetries: 0, event: thrown('boom') },
  ...['transient', 'rate-limit', 'unknown', 'validation', 'fatal', 'another'].map(category =>
    ({ name: `category ${category}`, attempt: 1, maxRetries: 3, event: thrown('boom', category) })),
  ...['connect ECONNREFUSED', 'ECONNRESET', 'Rate limit reached', 'Request TIMEOUT', 'Invalid address', 'Validation failed', 'timeout while checking an invalid address'].map(message =>
    ({ name: `no category, message "${message}"`, attempt: 1, maxRetries: 3, event: thrown(message) })),
  { name: 'the category goes before the message', attempt: 1, maxRetries: 3, event: thrown('Invalid address', 'transient') },
  { name: 'a message of empty text', attempt: 1, maxRetries: 3, event: thrown('') },
  { name: 'no handler for the job', attempt: 1, maxRetries: 3, event: { kind: 'no handler' } },
  { name: 'the handler asks for the dead letters', attempt: 1, maxRetries: 3, event: { kind: 'dead letter', reason: 'not wanted' } },
  { name: 'the handler asks for another run', attempt: 3, maxRetries: 3, event: { kind: 'requeue' } },
  { name: 'the handler asks for another run later', attempt: 3, maxRetries: 3, event: { kind: 'requeue', delay: 700 } },
  { name: 'a dead job is purged', status: 'dead', attempt: 3, maxRetries: 3, event: { kind: 'purge' } },
]

// ─── Writing the files ───────────────────────────────────────────────────────

/** Fails unless every store reads its own stored form as the same job. */
function agreed(name, jobs) {
  const [first, ...others] = jobs.map(toVector)
  if (!others.every(job => isDeepStrictEqual(job, first))) throw new Error(`the stores read "${name}" differently`)
  return first
}

async function jobVectors({ redisUrl, postgresUrl }) {
  const packages = new URL('../packages/', import.meta.url)
  const driver = (store, name) => createRequire(new URL(`backend-${store}/package.json`, packages))(name)
  const { RedisBackendAdapter, deserializeJobFromHash } = await import(new URL('backend-redis/dist/index.js', packages))
  const { PostgresBackendAdapter } = await import(new URL('backend-postgres/dist/index.js', packages))
  const { deserializeJobRow } = await import(new URL('backend-postgres/dist/adapter.js', packages))
  const { SQLiteBackendAdapter } = await import(new URL('backend-sqlite/dist/index.js', packages))

  const area = `vectors_${randomUUID().replaceAll('-', '')}`
  const cleanup = []
  const errors = []
  try {
    const redis = new (driver('redis', 'ioredis'))(redisUrl)
    cleanup.push(() => redis.disconnect())
    const admin = new (driver('postgres', 'pg').Pool)({ connectionString: postgresUrl, max: 1 })
    cleanup.push(() => admin.end())
    await admin.query(`CREATE SCHEMA ${area}`)
    cleanup.push(() => admin.query(`DROP SCHEMA ${area} CASCADE`))
    const url = new URL(postgresUrl)
    url.searchParams.set('options', `-c search_path=${area}`)
    const postgres = new PostgresBackendAdapter({ connectionString: url.toString(), max: 1 })
    cleanup.push(() => postgres.disconnect())
    await postgres.connect()

    const runs = {
      async redis(vector) {
        const store = new RedisBackendAdapter({ url: redisUrl, keyPrefix: area })
        try {
          await store.connect()
          const windows = await play(store, vector)
          const hash = await redis.hgetall(`${area}:job:${vector.job.id}`)
          const stored = await settleRedis(redis, area, hash, vector, windows)
          return [stored, deserializeJobFromHash(stored)]
        } finally {
          try {
            await store.disconnect()
          } finally {
            for await (const keys of redis.scanStream({ match: `${area}:*`, count: 1000 })) {
              if (keys.length > 0) await redis.del(keys)
            }
          }
        }
      },
      async postgres(vector) {
        await admin.query(`TRUNCATE ${area}.exyron_jobs`)
        const windows = await play(postgres, vector)
        const { rows: [row] } = await admin.query(POSTGRES_ROW.replace('FROM ', `FROM ${area}.`), [vector.job.id])
        const stored = settle('postgres', row, vector, windows)
        return [stored, deserializeJobRow(postgresRow(stored))]
      },
      async sqlite(vector) {
        const store = new SQLiteBackendAdapter({ path: ':memory:' })
        try {
          await store.connect()
          const windows = await play(store, vector)
          const stored = settle('sqlite', store.db.prepare(SQLITE_ROW).get(vector.job.id), vector, windows)
          store.db.prepare('UPDATE exyron_jobs SET started_at = @started_at, completed_at = @completed_at, run_at = @run_at').run(stored)
          return [stored, await store.getJob(vector.job.id)]
        } finally {
          await store.disconnect()
        }
      },
    }

    const vectors = []
    for (const { without = [], ...vector } of JOBS) {
      const stored = {}
      const read = []
      for (const [kind, run] of Object.entries(runs)) {
        if (without.includes(kind)) {
          const code = kind === 'postgres' ? POSTGRES_REFUSAL_CODES.get(vector.name) : undefined
          if (!code) throw new Error(`No expected ${kind} refusal for "${vector.name}"`)
          try {
            await run(vector)
          } catch (error) {
            if (error?.code !== code) throw error
            stored[kind] = null
            continue
          }
          throw new Error(`${kind} takes "${vector.name}" after all`)
        }
        const [form, job] = await run(vector)
        stored[kind] = form
        read.push(job)
      }
      vectors.push({ ...vector, stored, read: agreed(vector.name, read) })
    }
    return vectors
  } catch (error) {
    errors.push(error)
  } finally {
    for (const release of cleanup.reverse()) {
      try {
        await release()
      } catch (error) {
        errors.push(error)
      }
    }
    if (errors.length === 1) throw errors[0]
    if (errors.length > 1) throw new AggregateError(errors, 'Vector generation or cleanup failed')
  }
}

/** A stored row as the Postgres driver hands it over: times as dates, JSON columns read, and BIGINT as text. */
export function postgresRow(stored) {
  const row = { ...stored }
  for (const field of ['created_at', 'started_at', 'completed_at', 'run_at', 'deadline']) if (row[field]) row[field] = new Date(row[field])
  for (const field of ['payload', 'error', 'meta']) if (row[field] !== null) row[field] = JSON.parse(row[field])
  for (const field of POSTGRES_BIGINT) if (row[field] !== null) row[field] = String(row[field])
  return row
}

async function main() {
  const { REDIS_URL: redisUrl, POSTGRES_URL: postgresUrl } = process.env
  if (!redisUrl || !postgresUrl) throw new Error('Name the servers to use in REDIS_URL and POSTGRES_URL')
  const { Exyron } = await import(new URL('../packages/core/dist/index.js', import.meta.url))
  const files = {
    jobs: await jobVectors({ redisUrl, postgresUrl }),
    backoff: BACKOFF.map(vector => ({ ...vector, delay: backoffDelay(Exyron, vector) })),
    failures: await Promise.all(FAILURES.map(async vector => ({ ...vector, decision: await decide(Exyron, vector) }))),
  }
  mkdirSync(new URL('vectors/', import.meta.url), { recursive: true })
  for (const [name, vectors] of Object.entries(files)) {
    writeFileSync(new URL(`vectors/${name}.json`, import.meta.url), JSON.stringify(vectors, null, 2) + '\n')
  }
}

if (process.argv[1] && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)) await main()
