// eslint-disable-next-line @typescript-eslint/no-require-imports
import RedisModule, { type Redis as RedisClient } from 'ioredis'
import { randomUUID } from 'node:crypto'
// Handle ESM/CJS interop — ioredis exports differently depending on context
const Redis = (RedisModule as any).default ?? RedisModule
import type {
  BackendAdapter,
  Job,
  DequeuedJob,
  AckResult,
  NackOpts,
  JobCounts,
  JobFilter,
  PaginatedResult,
  AtomicOp,
  JobError,
  BackoffStrategy,
} from '@exyron/core'
import { FormatGuard, checkJob, checkQueue, checkUpdates, isSameJob, jobExists, readJson } from '@exyron/core'
import { FORMAT, SCRIPTS } from './scripts.js'

export interface RedisAdapterOpts {
  host?: string
  port?: number
  password?: string
  db?: number
  url?: string
  keyPrefix?: string
  /** Read and check the format marker, and never write it. */
  skipSchemaSetup?: boolean
}

// Flat string map stored as Redis hash
type JobHash = Record<string, string>

export function serializeJobToHash(job: Job): JobHash {
  // Hot fields stay as individual hash fields for Lua script access
  const hash: JobHash = {
    id: job.id,
    queue: job.queue,
    name: job.name,
    payload: JSON.stringify(job.payload),
    status: job.status,
    priority: String(job.priority),
    attempt: String(job.attempt),
    max_retries: String(job.maxRetries),
    completion_token: '',
    created_at: job.createdAt.toISOString(),
    started_at: job.startedAt ? job.startedAt.toISOString() : '',
    completed_at: job.completedAt ? job.completedAt.toISOString() : '',
  }
  checkJob(job, hash['payload'])

  // Cold fields packed into a single _ext JSON blob
  const ext: Record<string, unknown> = {}
  if (job.tenantId != null) ext.tenant_id = job.tenantId
  if (job.idempotencyKey != null) ext.idempotency_key = job.idempotencyKey
  if (job.schemaVersion != null) ext.schema_version = job.schemaVersion
  ext.backoff = typeof job.backoff === 'function' ? 'custom' : job.backoff
  if (job.backoffBase != null) ext.backoff_base = job.backoffBase
  if (job.backoffCap != null) ext.backoff_cap = job.backoffCap
  if (job.backoffJitter != null) ext.backoff_jitter = job.backoffJitter
  ext.timeout = job.timeout
  if (job.workflowId != null) ext.workflow_id = job.workflowId
  if (job.stepId != null) ext.step_id = job.stepId
  if (job.parentJobId != null) ext.parent_job_id = job.parentJobId
  if (job.traceId != null) ext.trace_id = job.traceId
  if (job.spanId != null) ext.span_id = job.spanId
  if (job.runAt) ext.run_at = job.runAt.toISOString()
  if (job.cron != null) ext.cron = job.cron
  if (job.deadline) ext.deadline = job.deadline.toISOString()
  if (job.result != null) ext.result = job.result
  if (job.error != null) ext.error = job.error
  ext.meta = job.meta ?? {}

  hash['_ext'] = JSON.stringify(ext)
  return hash
}

/** A time written by a Lua script (milliseconds) or by the serializer (ISO string). */
function parseTime(value: string): Date {
  return new Date(/^\d+$/.test(value) ? Number(value) : value)
}

/** Throws on a field that is no JSON, unless `lenient`: then the field reads as not set. */
export function deserializeJobFromHash(hash: JobHash, lenient = false): Job {
  // Unpack _ext blob if present (new packed format), fall back to individual fields (legacy)
  const ext: Record<string, unknown> | null = hash['_ext'] ? readJson(hash['_ext'], '_ext', lenient) ?? null : null

  let backoff: BackoffStrategy
  let backoffJitter: boolean | undefined
  let backoffBase: number | undefined
  let backoffCap: number | undefined
  let timeout: number

  if (ext) {
    // New packed format
    const backoffRaw = (ext.backoff as string) ?? 'exponential'
    backoff = (backoffRaw === 'fixed' || backoffRaw === 'exponential' || backoffRaw === 'linear')
      ? backoffRaw : 'exponential'
    backoffJitter = ext.backoff_jitter != null ? Boolean(ext.backoff_jitter) : undefined
    backoffBase = ext.backoff_base != null ? Number(ext.backoff_base) : undefined
    backoffCap = ext.backoff_cap != null ? Number(ext.backoff_cap) : undefined
    timeout = Number(ext.timeout ?? 30000)
  } else {
    // Legacy individual fields
    const backoffRaw = hash['backoff'] ?? 'exponential'
    backoff = (backoffRaw === 'fixed' || backoffRaw === 'exponential' || backoffRaw === 'linear')
      ? backoffRaw : 'exponential'
    const backoffJitterRaw = hash['backoff_jitter']
    backoffJitter = backoffJitterRaw === '1' ? true : backoffJitterRaw === '0' ? false : undefined
    backoffBase = hash['backoff_base'] ? parseInt(hash['backoff_base'], 10) : undefined
    backoffCap = hash['backoff_cap'] ? parseInt(hash['backoff_cap'], 10) : undefined
    timeout = parseInt(hash['timeout'] ?? '30000', 10)
  }

  // run_at, result, error and meta change after the job is enqueued. The scripts cannot
  // rewrite the _ext blob, so they write a field of the same name, which is the newer value.
  const runAtField = hash['run_at']
  const extRunAt = ext?.run_at as string | undefined

  return {
    id: hash['id'] ?? '',
    queue: hash['queue'] ?? '',
    name: hash['name'] ?? '',
    payload: readJson(hash['payload'] ?? 'null', 'payload', lenient),
    status: (hash['status'] ?? 'pending') as Job['status'],
    priority: Number(hash['priority'] ?? '0'),
    tenantId: ext ? (ext.tenant_id as string | undefined) : (hash['tenant_id'] || undefined),
    idempotencyKey: ext ? (ext.idempotency_key as string | undefined) : (hash['idempotency_key'] || undefined),
    schemaVersion: ext
      ? (ext.schema_version != null ? Number(ext.schema_version) : undefined)
      : (hash['schema_version'] ? parseInt(hash['schema_version'], 10) : undefined),
    maxRetries: parseInt(hash['max_retries'] ?? '3', 10),
    attempt: parseInt(hash['attempt'] ?? '1', 10),
    backoff,
    backoffBase,
    backoffCap,
    backoffJitter,
    timeout,
    workflowId: ext ? (ext.workflow_id as string | undefined) : (hash['workflow_id'] || undefined),
    stepId: ext ? (ext.step_id as string | undefined) : (hash['step_id'] || undefined),
    parentJobId: ext ? (ext.parent_job_id as string | undefined) : (hash['parent_job_id'] || undefined),
    traceId: ext ? (ext.trace_id as string | undefined) : (hash['trace_id'] || undefined),
    spanId: ext ? (ext.span_id as string | undefined) : (hash['span_id'] || undefined),
    // An empty run_at field means a retry that no longer waits
    runAt: runAtField !== undefined
      ? (runAtField ? parseTime(runAtField) : undefined)
      : (extRunAt ? new Date(extRunAt) : undefined),
    cron: ext ? (ext.cron as string | undefined) : (hash['cron'] || undefined),
    deadline: ext
      ? (ext.deadline ? new Date(ext.deadline as string) : undefined)
      : (hash['deadline'] ? new Date(hash['deadline']) : undefined),
    result: hash['result'] ? readJson(hash['result'], 'result', lenient) : (ext?.result ?? undefined),
    error: hash['error'] ? readJson(hash['error'], 'error', lenient) as JobError : (ext?.error as JobError | undefined),
    meta: hash['meta']
      ? readJson(hash['meta'], 'meta', lenient) as Record<string, unknown> ?? {}
      : ((ext?.meta ?? {}) as Record<string, unknown>),
    createdAt: new Date(hash['created_at'] ?? new Date().toISOString()),
    startedAt: hash['started_at'] ? new Date(hash['started_at']) : undefined,
    completedAt: hash['completed_at'] ? new Date(hash['completed_at']) : undefined,
  }
}

/** Text as a literal in a MATCH pattern: `*`, `?`, `[`, `]` and the backslash stand for themselves. */
function literalPattern(text: string): string {
  return text.replace(/[\\*?[\]]/g, '\\$&')
}

export function computePendingScore(priority: number, arrival: number | Date): number {
  return (-priority * 1e13) + Number(arrival)
}

/**
 * Whether a new job waits for its time in the delayed set. Claims do not look at the time, so a
 * job whose time has not come must not reach a ready index.
 */
function isDelayed(job: Job): boolean {
  return job.runAt != null && (job.status === 'scheduled' || job.runAt.getTime() > Date.now())
}

/** The scripts of the storage format, which are edited in spec/src, and how many keys each takes. */
const REDIS_SCRIPTS = {
  enqueueJob: { lua: SCRIPTS.enqueueJob, numberOfKeys: 5 },
  enqueueJobs: { lua: SCRIPTS.enqueueJobs, numberOfKeys: 5 },
  claimJobs: { lua: SCRIPTS.claimJobs, numberOfKeys: 5 },
  activateJob: { lua: SCRIPTS.activateJob, numberOfKeys: 6 },
  ackJob: { lua: SCRIPTS.ackJob, numberOfKeys: 2 },
  ackAndClaim: { lua: SCRIPTS.ackAndClaim, numberOfKeys: 7 },
  nackJob: { lua: SCRIPTS.nackJob, numberOfKeys: 2 },
  returnHeldJobs: { lua: SCRIPTS.returnHeldJobs, numberOfKeys: 4 },
  scheduleJob: { lua: SCRIPTS.scheduleJob, numberOfKeys: 4 },
  promoteJobs: { lua: SCRIPTS.promoteJobs, numberOfKeys: 3 },
  lookForJobs: { lua: SCRIPTS.lookForJobs, numberOfKeys: 4 },
  releaseOwnedLock: { lua: SCRIPTS.releaseOwnedLock, numberOfKeys: 1 },
  updateJob: { lua: SCRIPTS.updateJob, numberOfKeys: 2 },
  recoverJobs: { lua: SCRIPTS.recoverJobs, numberOfKeys: 5 },
  confirmJobs: { lua: SCRIPTS.confirmJobs, numberOfKeys: 2 },
}
const ENQUEUE_CHUNK_SIZE = 512

const DISCONNECT_TIMEOUT = 3000

/**
 * How often an adapter confirms the jobs it holds and reads the format marker again. The worker
 * recovers jobs that went unconfirmed for 60 seconds, so two rounds in a row may fail before a
 * job is at risk. The format fixes this interval for both.
 */
const ROUND_INTERVAL = 20_000

/** How often an adapter looks for what its blocking waits cannot see, while any is under way */
const LOOK_INTERVAL = 1000
const LOOK_BATCH_SIZE = 100

interface BlockingConnection {
  client: RedisClient
  ready: Promise<void>
  /** Settles once the last wait in line for the connection is over */
  line: Promise<void>
}

/** A blocking wait under way: on the connection, or in line for it. */
interface Wait {
  queue: string
  end: () => void
}

export class RedisBackendAdapter implements BackendAdapter {
  readonly name = 'redis'
  readonly type = 'redis'
  readonly supportsBlocking = true

  private client: any = null
  /**
   * How often the connection was lost. The client then sends the calls under way again, so
   * a call that saw this change may be refused because of its own first arrival.
   */
  private drops = 0
  /** Single blocking client -- created once, reused for all BRPOPLPUSH calls */
  private blockingClient: BlockingConnection | null = null
  /** Lets the command connection find the blocking one and interrupt its wait */
  private readonly blockingName = `exyron-blocking-${randomUUID()}`
  private canInterruptBlocking = true
  /** Jobs handed out through this adapter and not yet acked, nacked or returned */
  private readonly held = new Map<string, { queue: string; token: string }>()
  private roundTimer: ReturnType<typeof setInterval> | undefined
  private confirming = false
  private readonly format = new FormatGuard(FORMAT)
  /** Set until the store has been checked. No other call may reach it before. */
  private connecting: Promise<void> | undefined
  private readonly waits = new Set<Wait>()
  private lookTimer: ReturnType<typeof setTimeout> | undefined
  private lookedAt = 0
  private looking = false
  /** Queues whose name this connection has had stored while scheduling a job */
  private readonly listed = new Set<string>()
  private readonly opts: RedisAdapterOpts
  private readonly prefix: string

  constructor(opts: RedisAdapterOpts = {}) {
    this.opts = opts
    this.prefix = opts.keyPrefix ?? 'exyron'
    this.format.onMismatch(() => { for (const wait of this.waits) wait.end() })
  }

  private keyPrefix(): string {
    return `${this.prefix}:`
  }

  private jobKey(id: string): string {
    return `${this.prefix}:job:${id}`
  }

  /** Ready list — main dequeue source (LIST). The next job to leave is at its right end. */
  private readyKey(queue: string): string {
    return `${this.prefix}:${queue}:ready`
  }

  private priorityKey(queue: string): string {
    return `${this.prefix}:${queue}:priority`
  }

  private seqKey(queue: string): string {
    return `${this.prefix}:${queue}:seq`
  }

  /** @internal Kept for test key-naming assertions */
  // @ts-expect-error TS6133: pendingKey is accessed by tests via cast
  private pendingKey(queue: string): string {
    return `${this.prefix}:${queue}:pending`
  }

  /** Active sorted set — jobs handed out, scored with the time their holder last confirmed them */
  private activeKey(queue: string): string {
    return `${this.prefix}:${queue}:active`
  }

  /** Processing list — where BRPOPLPUSH leaves a job id until it is activated */
  private processingKey(queue: string): string {
    return `${this.prefix}:${queue}:processing`
  }

  /** Dead sorted set: ids of dead-lettered jobs, scored with the time they died */
  private deadKey(queue: string): string {
    return `${this.prefix}:${queue}:dead`
  }

  private scheduledKey(): string {
    return `${this.prefix}:scheduled`
  }

  /**
   * Set of the names of the queues that hold jobs. Like the set of paused queues, no
   * queue, job or lock name can produce this key.
   */
  private queuesKey(): string {
    return `${this.prefix}:queues`
  }

  /**
   * Set of the paused queues' names. Queue keys are `<prefix>:<queue>:<kind>`, so no
   * queue, job or lock name can produce this key.
   */
  private pausedKey(): string {
    return `${this.prefix}:paused`
  }

  /** The format marker. Like the two sets above, no queue, job or lock name can produce this key. */
  private formatKey(): string {
    return `${this.prefix}:format`
  }

  private lockKey(key: string): string {
    return `${this.prefix}:lock:${key}`
  }

  private jobHashPrefix(): string {
    return `${this.prefix}:job:`
  }

  async connect(): Promise<void> {
    if (this.connecting) return this.connecting
    if (this.client) return this.format.assertUsable()

    const connecting = this.connecting = this.open()
    try {
      await connecting
    } finally {
      if (this.connecting === connecting) this.connecting = undefined
    }
  }

  private async open(): Promise<void> {
    const client = this.client = this.opts.url
      ? new Redis(this.opts.url)
      : new Redis({
          host: this.opts.host ?? 'localhost',
          port: this.opts.port ?? 6379,
          password: this.opts.password,
          db: this.opts.db ?? 0,
        })

    client.on('close', () => { this.drops++ })
    for (const [name, script] of Object.entries(REDIS_SCRIPTS)) client.defineCommand(name, script)

    try {
      // Wait for ready
      await new Promise<void>((resolve, reject) => {
        const onReady = () => { client.off('error', onError); resolve() }
        const onError = (err: Error) => { client.off('ready', onReady); reject(err) }
        client.once('ready', onReady)
        client.once('error', onError)
        if (client.status === 'ready') resolve()
      })
      await this.checkFormat(client)
    } catch (error) {
      // Unconnected again: a client left behind would come back later and write without a check
      if (this.client === client) this.client = null
      client.disconnect()
      throw error
    }
    if (this.client !== client) return // disconnected in the meantime

    this.format.accept()
    this.roundTimer = setInterval(() => {
      void this.confirmHeld()
      void this.format.recheck(() => this.checkFormat(client))
    }, ROUND_INTERVAL)
    this.roundTimer.unref?.()
  }

  /** Throw if the format marker names another major version, and write it if there is none. */
  private async checkFormat(client: any): Promise<void> {
    const read = async (): Promise<unknown> => {
      let text: string | null
      try {
        text = await client.get(this.formatKey())
      } catch (error) {
        // A key of another type is a marker that cannot be read, not a read that failed
        if ((error as Error).message.startsWith('WRONGTYPE')) return (error as Error).message
        throw error
      }
      if (text === null) return undefined
      try {
        return JSON.parse(text)
      } catch {
        return text
      }
    }
    let marker = await read()
    if (marker === undefined && !this.opts.skipSchemaSetup) {
      await client.set(this.formatKey(), JSON.stringify(this.format.version), 'NX')
      marker = await read() // another process may have been first
    }
    this.format.check(marker)
  }

  onFormatMismatch(listener: (error: Error) => void): void {
    this.format.onMismatch(listener)
  }

  async disconnect(): Promise<void> {
    const { client, blockingClient } = this
    this.client = null
    this.connecting = undefined
    this.blockingClient = null
    // Whatever is still active under this adapter is recovered once it goes unconfirmed
    clearInterval(this.roundTimer)
    this.roundTimer = undefined
    clearTimeout(this.lookTimer)
    this.lookTimer = undefined
    this.held.clear()
    this.listed.clear()

    // Close the single blocking client first
    if (blockingClient) {
      if (blockingClient.client.status === 'ready') await quitOrDrop(blockingClient.client).catch(() => {})
      else blockingClient.client.disconnect()
    }
    if (client) await quitOrDrop(client)
  }

  async healthCheck(): Promise<boolean> {
    if (!this.client) return false
    try {
      const result = await this.client.ping()
      return result === 'PONG'
    } catch {
      return false
    }
  }

  private enqueueArgs(jobs: Job[]): string[] {
    const first = jobs[0]!
    const firstHash = serializeJobToHash(first)
    const fields = Object.keys(firstHash)
    const args = [
      this.jobHashPrefix(), this.seqKey(first.queue), this.readyKey(first.queue), this.priorityKey(first.queue),
      this.queuesKey(), String(fields.length), ...fields,
    ]
    for (let i = 0; i < jobs.length; i++) {
      const job = jobs[i]!
      const hash = i === 0 ? firstHash : serializeJobToHash(job)
      args.push(job.id, hash['priority']!)
      for (const field of fields) args.push(hash[field]!)
    }
    return args
  }

  async enqueue(job: Job): Promise<string> {
    if (isDelayed(job)) return this.addDelayed(job)
    const client = this.getClient()
    this.format.assertUsable()
    const hash = serializeJobToHash(job)
    const args = [job.id, hash['priority']!]
    for (const field in hash) args.push(field, hash[field]!)
    const drops = this.drops
    let added: number
    try {
      added = await client.enqueueJob(
        this.jobKey(job.id), this.seqKey(job.queue), this.readyKey(job.queue), this.priorityKey(job.queue),
        this.queuesKey(), ...args,
      )
    } catch (error) {
      throw new Error(`Failed to enqueue job "${job.id}": ${(error as Error).message}`, { cause: error })
    }
    if (added === 0) await this.settleRefused([job], drops)
    return job.id
  }

  /**
   * Throw for a job whose id is taken. If the connection dropped during the call, the record may
   * be the job itself, stored by the same call before it was sent again.
   */
  private async settleRefused(refused: Job[], drops: number): Promise<void> {
    if (this.drops !== drops) {
      const records = this.getClient().pipeline()
      for (const job of refused) records.hmget(this.jobKey(job.id), 'id', 'queue', 'name', 'created_at')
      const replies = await records.exec() as [Error | null, string[]][]
      refused = refused.filter((job, i) => {
        const [error, fields] = replies[i]!
        if (error) throw error
        const [id, queue, name, createdAt] = fields as [string, string, string, string]
        return !isSameJob({ id, queue, name, createdAt: new Date(createdAt) }, job)
      })
    }
    if (refused[0]) throw jobExists(refused[0].id)
  }

  async enqueueBulk(jobs: Job[]): Promise<string[]> {
    if (jobs.length === 0) return []
    this.format.assertUsable()
    const byQueue = new Map<string, Job[]>()
    for (const job of jobs) {
      const queue = byQueue.get(job.queue)
      if (queue) queue.push(job)
      else byQueue.set(job.queue, [job])
    }

    const client = this.getClient()
    const pipeline = client.pipeline()
    const chunks: Job[][] = []
    for (const queue of byQueue.values()) {
      const delayed: Job[] = []
      const ready = queue.filter(job => !isDelayed(job) || !delayed.push(job))
      for (let offset = 0; offset < ready.length; offset += ENQUEUE_CHUNK_SIZE) {
        const chunk = ready.slice(offset, offset + ENQUEUE_CHUNK_SIZE)
        pipeline.enqueueJobs(...this.enqueueArgs(chunk))
        chunks.push(chunk)
      }
      for (const job of delayed) {
        pipeline.scheduleJob(...this.scheduleArgs(job))
        chunks.push([job])
      }
    }

    const drops = this.drops
    const replies = await pipeline.exec() as [Error | null, (number | string)[] | number][] | null
    const refused: Job[] = []
    const seen = this.drops !== drops ? new Set<string>() : undefined
    let firstDuplicate: Job | undefined
    for (const [index, chunk] of chunks.entries()) {
      const reply = replies?.[index]
      const jobId = chunk[0]!.id
      if (!reply) throw new Error(`Failed to enqueue job "${jobId}": Redis did not return a reply`)
      const [error, result] = reply
      if (error) throw new Error(`Failed to enqueue job "${jobId}": ${error.message}`, { cause: error })
      if (result === 1 && this.client === client) this.listed.add(chunk[0]!.queue)
      // scheduleJob takes one job and answers 0 if its id is taken
      const failed = typeof result !== 'number' ? result : result === 0 ? [1, 'EXISTS'] : []
      const duplicates = seen && chunk.map(job => {
        const duplicate = seen.has(job.id)
        seen.add(job.id)
        return duplicate
      })
      for (let i = 0; i < failed.length; i += 2) {
        const position = Number(failed[i]) - 1
        const job = chunk[position]!
        if (failed[i + 1] !== 'EXISTS') throw new Error(`Failed to enqueue job "${job.id}": ${failed[i + 1]}`)
        if (firstDuplicate) continue
        if (duplicates?.[position]) firstDuplicate = job
        else refused.push(job)
      }
    }
    if (refused.length > 0) await this.settleRefused(refused, drops)
    if (firstDuplicate) throw jobExists(firstDuplicate.id)
    return jobs.map(job => job.id)
  }

  async dequeue(queue: string, count: number): Promise<DequeuedJob[]> {
    checkQueue(queue)
    const client = this.getClient()
    this.format.assertUsable()
    const startedAt = new Date().toISOString()

    const results = await client.claimJobs(
      this.readyKey(queue),
      this.activeKey(queue),
      this.jobHashPrefix(),
      this.priorityKey(queue),
      this.pausedKey(),
      String(count),
      startedAt,
      queue,
    ) as string[] | null

    return this.decodeClaims(queue, results)
  }

  /** The jobs of a claim. One that cannot be read goes to the dead letters. */
  private async decodeClaims(queue: string, results: string[] | null): Promise<DequeuedJob[]> {
    if (!results) return []
    const dequeued: DequeuedJob[] = []
    // Results come in triplets: [id, token, jsonEncodedHashData, id, token, ...]
    for (let i = 0; i < results.length; i += 3) {
      const id = results[i]
      const token = results[i + 1]
      const rawData = results[i + 2]
      if (!id || !token || !rawData) continue

      // Parse the HGETALL result returned inline from Lua (array of key,value pairs)
      const dataArray: string[] = JSON.parse(rawData)
      const hashData: Record<string, string> = {}
      for (let j = 0; j < dataArray.length; j += 2) {
        hashData[dataArray[j]!] = dataArray[j + 1]!
      }

      let job: Job
      try {
        if (hashData['id'] !== id) throw new Error('The stored id does not match the claimed id')
        if (hashData['payload'] === undefined) throw new Error('The stored payload is missing')
        job = deserializeJobFromHash(hashData)
      } catch (error) {
        // Should this fail too, the job stays claimed and comes back through recovery
        await this.nack(id, { deadLetter: true, reason: (error as Error).message, completionToken: token }).catch(() => {})
        continue
      }
      this.held.set(id, { queue, token })
      dequeued.push({ ...job, completionToken: token })
    }

    return dequeued
  }

  async ack(jobId: string, completionToken?: string, resultJson?: string): Promise<AckResult> {
    const client = this.getClient()
    const completedAt = new Date().toISOString()
    this.letGo(jobId, completionToken)
    const drops = this.drops

    // Single Lua call — reads queue from hash, persists result, publishes event
    const result = await client.ackJob(
      this.jobKey(jobId),
      this.keyPrefix(),
      completionToken ?? '',
      completedAt,
      jobId,
      resultJson ?? '',
    ) as number

    return { alreadyCompleted: !this.applied(result, drops) }
  }

  async ackAndFetch(jobId: string, completionToken: string | undefined, queue: string, resultJson?: string): Promise<{ ackResult: AckResult; nextJob: DequeuedJob | null }> {
    checkQueue(queue)
    if (this.format.refused) return { ackResult: await this.ack(jobId, completionToken, resultJson), nextJob: null }
    const client = this.getClient()
    const completedAt = new Date().toISOString()
    this.letGo(jobId, completionToken)
    const drops = this.drops

    const result = await client.ackAndClaim(
      this.jobKey(jobId),
      this.keyPrefix(),
      this.readyKey(queue),
      this.activeKey(queue),
      this.jobHashPrefix(),
      this.priorityKey(queue),
      this.pausedKey(),
      completionToken ?? '',
      completedAt,
      jobId,
      resultJson ?? '',
      queue,
    ) as [number, ...string[]]

    if (!this.applied(result[0], drops)) {
      return { ackResult: { alreadyCompleted: true }, nextJob: null }
    }

    const [nextJob] = await this.decodeClaims(queue, result.slice(1) as string[])
    return { ackResult: { alreadyCompleted: false }, nextJob: nextJob ?? null }
  }

  /**
   * Whether a script changed the record. It answers 2 when it refuses a call whose effect the
   * record already shows: that is this very call if the connection dropped while it ran.
   */
  private applied(reply: number, drops: number): boolean {
    return reply === 1 || (reply === 2 && this.drops !== drops)
  }

  async nack(jobId: string, opts?: NackOpts): Promise<boolean> {
    const client = this.getClient()
    this.format.assertNack(opts)

    // Single Lua call handles all nack variants: requeue, dead-letter, or fail
    const mode = opts?.deadLetter ? 'dead' : (opts?.requeue === false ? 'fail' : 'requeue')
    const error = opts?.reason !== undefined ? JSON.stringify({ message: opts.reason, retryable: mode === 'requeue' }) : ''
    const delay = opts?.delay ?? 0
    const fromStatuses = opts?.fromStatuses
    // A caller that neither holds the job nor names the states it acts on gets no job with a token
    const token = opts?.completionToken ?? (fromStatuses === undefined ? '' : undefined)
    const heldToken = fromStatuses === undefined ? undefined : this.held.get(jobId)?.token
    if (fromStatuses === undefined) this.letGo(jobId, token)
    const drops = this.drops

    const reply = await client.nackJob(
      this.jobKey(jobId),
      this.keyPrefix(),
      jobId,
      mode,
      error,
      String(delay),
      String(Date.now()),
      fromStatuses === undefined ? '' : JSON.stringify(fromStatuses),
      ...(token === undefined ? [] : [token]),
    )
    const applied = this.applied(reply, drops)
    if (applied && heldToken) this.letGo(jobId, token ?? heldToken)
    return applied
  }

  async returnJobs(jobs: DequeuedJob[], opts?: { countAttempt?: boolean }): Promise<string[]> {
    const client = this.getClient()
    const byQueue = new Map<string, DequeuedJob[]>()
    for (const job of jobs) {
      this.letGo(job.id, job.completionToken)
      const batch = byQueue.get(job.queue)
      if (batch) batch.push(job)
      else byQueue.set(job.queue, [job])
    }

    const returned: string[] = []
    for (const [queue, held] of byQueue) {
      const args: string[] = []
      for (let i = held.length - 1; i >= 0; i--) args.push(held[i]!.id, held[i]!.completionToken)
      returned.push(...await client.returnHeldJobs(
        this.activeKey(queue),
        this.priorityKey(queue),
        this.jobHashPrefix(),
        this.seqKey(queue),
        opts?.countAttempt ? '1' : '0',
        ...args,
      ) as string[])
    }
    return returned
  }

  async pauseQueue(queue: string): Promise<boolean> {
    checkQueue(queue)
    this.format.assertUsable()
    return await this.getClient().sadd(this.pausedKey(), queue) === 1
  }

  async resumeQueue(queue: string): Promise<boolean> {
    this.format.assertUsable()
    return await this.getClient().srem(this.pausedKey(), queue) === 1
  }

  async isQueuePaused(queue: string): Promise<boolean> {
    const client = this.getClient()
    // Workers ask this about once a second. While one waits for jobs, the same call looks for them,
    // so that the look costs an idle process no command of its own.
    const looks = this.waits.size > 0 && !this.looking && !this.format.refused
    if (looks && Date.now() - this.lookedAt >= LOOK_INTERVAL / 2) return this.look(queue)
    return await client.sismember(this.pausedKey(), queue) === 1
  }

  async listQueues(): Promise<string[]> {
    return await this.getClient().smembers(this.queuesKey()) as string[]
  }

  /**
   * The sizes of the queue's own structures. Completed and failed jobs are in none,
   * and delayed jobs of all queues share one set, so those states are left out. A
   * retry that waits for its delay is among the delayed jobs and counts nowhere.
   */
  async countJobs(queue: string): Promise<JobCounts> {
    const replies = await this.getClient().multi()
      .llen(this.readyKey(queue))
      .zcard(this.priorityKey(queue))
      .llen(this.processingKey(queue))
      .zcard(this.activeKey(queue))
      .zcard(this.deadKey(queue))
      .exec() as Array<[Error | null, number]>
    const [ready, ordered, parked, active, dead] = replies.map(([error, size]) => {
      if (error) throw error
      return size
    }) as [number, number, number, number, number]
    return { pending: ready + ordered + parked, active, dead }
  }

  async getJob(jobId: string): Promise<Job | null> {
    const client = this.getClient()
    const hashData = await client.hgetall(this.jobKey(jobId))
    if (!hashData || Object.keys(hashData).length === 0) return null
    return deserializeJobFromHash(hashData, true)
  }

  async listJobs(filter: JobFilter): Promise<PaginatedResult<Job>> {
    const client = this.getClient()
    const limit = filter.limit ?? 50
    const offset = filter.offset ?? 0

    const sortBy = filter.sortBy ?? 'createdAt'
    const sortOrder = filter.sortOrder ?? 'desc'

    const compare = (a: Job, b: Job): number => {
      let aVal: number
      let bVal: number

      if (sortBy === 'priority') {
        aVal = a.priority
        bVal = b.priority
      } else if (sortBy === 'runAt') {
        aVal = a.runAt?.getTime() ?? 0
        bVal = b.runAt?.getTime() ?? 0
      } else {
        aVal = a.createdAt.getTime()
        bVal = b.createdAt.getTime()
      }

      // The id settles ties, so that one page starts exactly where the page before it ended
      const order = aVal - bVal || (a.id < b.id ? -1 : a.id > b.id ? 1 : 0)
      return sortOrder === 'asc' ? order : -order
    }
    const capacity = offset + limit
    const bounded = Number.isSafeInteger(capacity) && capacity >= 0 && offset >= 0 && limit >= 0
    let total = 0

    // SCAN all job keys and filter in memory. The pattern also matches the keys of a queue
    // named `job`, which are no hashes, and the jobs of a key space nested under this one.
    const allJobs: Job[] = []
    const hashPrefix = this.jobHashPrefix()
    const pattern = `${literalPattern(hashPrefix)}*`
    /** The keys counted so far: a scan may return a key more than once */
    const counted = new Set<string>()
    let cursor = '0'

    do {
      const [nextCursor, keys] = await client.scan(cursor, 'MATCH', pattern, 'COUNT', 100, 'TYPE', 'hash')
      cursor = nextCursor

      for (const key of keys) {
        if (counted.has(key)) continue
        const hashData = await client.hgetall(key)
        // A job record names the ID its key ends in
        if (!hashData || hashData['id'] !== key.slice(hashPrefix.length)) continue

        const job = deserializeJobFromHash(hashData, true)

        // Apply filters
        if (filter.queue && job.queue !== filter.queue) continue
        if (filter.tenantId && job.tenantId !== filter.tenantId) continue
        if (filter.name && job.name !== filter.name) continue
        if (filter.status) {
          if (Array.isArray(filter.status)) {
            if (!filter.status.includes(job.status)) continue
          } else {
            if (job.status !== filter.status) continue
          }
        }
        if (filter.from && job.createdAt < filter.from) continue
        if (filter.to && job.createdAt > filter.to) continue

        counted.add(key)
        total++
        if (bounded && capacity === 0) continue
        allJobs.push(job)
        if (bounded && allJobs.length >= capacity * 2) {
          allJobs.sort(compare)
          allJobs.length = capacity
        }
      }
    } while (cursor !== '0')

    allJobs.sort(compare)
    const data = allJobs.slice(offset, offset + limit)

    return {
      data,
      total,
      limit,
      offset,
      hasMore: offset + limit < total,
    }
  }

  async scheduleAt(job: Job, runAt: Date): Promise<string> {
    checkJob(job, '')
    return this.addDelayed({ ...job, status: 'scheduled', runAt })
  }

  private async addDelayed(job: Job): Promise<string> {
    const client = this.getClient()
    this.format.assertUsable()
    const drops = this.drops
    const added = await client.scheduleJob(...this.scheduleArgs(job))
    if (added === 0) await this.settleRefused([job], drops)
    if (added === 1 && this.client === client) this.listed.add(job.queue)

    return job.id
  }

  private scheduleArgs(job: Job): string[] {
    return [
      this.jobKey(job.id),
      this.scheduledKey(),
      `${this.prefix}:scheduled-seq`,
      this.queuesKey(),
      String(job.runAt!.getTime()),
      job.id,
      this.listed.has(job.queue) ? '' : job.queue,
      ...Object.entries(serializeJobToHash(job)).flat(),
    ]
  }

  async pollScheduled(now: Date, limit: number): Promise<Job[]> {
    return this._pollScheduledImpl(now, limit)
  }

  private async _pollScheduledImpl(now: Date, limit: number): Promise<Job[]> {
    const client = this.getClient()
    if (this.format.refused) return []

    const ids = await client.promoteJobs(
      this.scheduledKey(),
      this.jobHashPrefix(),
      this.keyPrefix(),
      String(now.getTime()),
      String(limit),
    ) as string[]

    if (!ids || ids.length === 0) return []

    // Fetch the updated job data for the return value
    const results: Job[] = []
    for (const id of ids) {
      const hashData = await client.hgetall(this.jobKey(id))
      if (!hashData || Object.keys(hashData).length === 0) continue
      results.push(deserializeJobFromHash(hashData, true))
    }

    return results
  }

  async acquireLock(key: string, ttlMs: number, token: string): Promise<boolean> {
    if (typeof token !== 'string' || !token) throw new Error('Lock token must be a nonempty string')
    const client = this.getClient()
    if (this.format.refused) return false
    const result = await client.set(this.lockKey(key), token, 'NX', 'PX', ttlMs)
    return result === 'OK'
  }

  /** Does nothing if the lock ran out or was taken under another token. */
  async releaseLock(key: string, token: string): Promise<void> {
    if (typeof token !== 'string' || !token) throw new Error('Lock token must be a nonempty string')
    const client = this.getClient()
    if (this.format.refused) return
    await client.releaseOwnedLock(this.lockKey(key), token)
  }

  async atomic(ops: AtomicOp[]): Promise<boolean[]> {
    checkUpdates(ops)
    this.format.assertOps(ops)
    const applied: boolean[] = []
    // Process ops sequentially — Redis pipelines don't support conditional logic
    // For true atomicity across complex ops, Lua scripts would be needed per use case
    for (const op of ops) {
      switch (op.type) {
        case 'enqueue':
          await this.enqueue(op.job)
          applied.push(true)
          break
        case 'ack':
          applied.push(!(await this.ack(op.jobId, op.completionToken)).alreadyCompleted)
          break
        case 'nack':
          applied.push(await this.nack(op.jobId, op.opts))
          break
        case 'update': {
          const updates: string[] = []
          const { updates: upd } = op

          if (upd.priority !== undefined) updates.push('priority', String(upd.priority))
          if (upd.attempt !== undefined) updates.push('attempt', String(upd.attempt))
          if (upd.result !== undefined) updates.push('result', JSON.stringify(upd.result))
          if (upd.error !== undefined) updates.push('error', JSON.stringify(upd.error))
          if (upd.meta !== undefined) updates.push('meta', JSON.stringify(upd.meta))

          applied.push(updates.length === 0 || (op.completionToken !== '' && await this.getClient().updateJob(
            this.jobKey(op.jobId), this.keyPrefix(),
            op.jobId, op.completionToken ?? '', upd.priority === undefined ? '' : String(upd.priority), ...updates,
          ) === 1))
          break
        }
      }
    }
    return applied
  }

  async blockingDequeue(queue: string, timeoutMs: number, signal?: AbortSignal, onClaim?: () => void): Promise<DequeuedJob[]> {
    if (signal?.aborted) return []
    const commandClient = this.getClient()
    const claim = async () => {
      const jobs = await this.dequeue(queue, 1)
      if (jobs.length > 0) onClaim?.()
      return jobs
    }

    const waitingJobs = await claim()
    if (waitingJobs.length > 0 || signal?.aborted || this.client !== commandClient) return waitingJobs

    const connection = this.blockingClient ??= this.createBlockingClient()
    await connection.ready
    if (signal?.aborted || this.blockingClient !== connection || this.format.refused) return []
    const blockingClient = connection.client
    const timeoutSec = Math.max(1, Math.ceil(timeoutMs / 1000))

    // The queues take turns on the one connection
    const turn = connection.line
    let leave!: () => void
    const left = new Promise<void>(resolve => { leave = resolve })
    connection.line = turn.then(() => left)

    let blocked = false
    let ended = false
    let endTurn!: () => void
    const cut = new Promise<void>(resolve => { endTurn = resolve })
    const wait: Wait = {
      queue,
      end: () => {
        if (ended) return
        ended = true
        endTurn()
        if (blocked && this.canInterruptBlocking) void this.interruptBlocking(commandClient, () => blocked)
      },
    }
    signal?.addEventListener('abort', wait.end)
    this.waits.add(wait)
    if (!this.lookTimer && !this.looking) this.scheduleLook()

    let jobId: string | null = null
    try {
      await Promise.race([turn, cut])
      if (!ended && this.blockingClient === connection) {
        blocked = true
        // BRPOPLPUSH: pop from ready list, push to processing list
        // Returns the job ID string (the value that was in the list), or null on timeout
        jobId = await blockingClient.brpoplpush(
          this.readyKey(queue),
          this.processingKey(queue),
          this.canInterruptBlocking ? timeoutSec : 1,
        )
      }
    } catch (err) {
      if (signal?.aborted || this.blockingClient !== connection) return [] // cut off by our own shutdown
      throw err
    } finally {
      blocked = false
      signal?.removeEventListener('abort', wait.end)
      this.waits.delete(wait)
      leave()
    }

    if (!jobId) return signal?.aborted || this.blockingClient !== connection || this.format.refused ? [] : claim()

    // Also once the store is refused: left in the processing list, the job would be lost to a conversion
    onClaim?.()
    const results = await commandClient.activateJob(
      this.activeKey(queue),
      this.jobHashPrefix(),
      this.pausedKey(),
      this.processingKey(queue),
      this.priorityKey(queue),
      this.seqKey(queue),
      `${jobId}:${randomUUID()}`,
      new Date().toISOString(),
      jobId,
      queue,
    ) as string[] | null

    return this.decodeClaims(queue, results)
  }

  /**
   * Look for what BRPOPLPUSH cannot see: delayed jobs that are due, jobs in the priority index, and
   * the jobs of queues in line for the connection. End the waits of the queues that have a job.
   * Returns whether the queue `asked` is paused.
   */
  private async look(asked = ''): Promise<boolean> {
    clearTimeout(this.lookTimer)
    this.lookTimer = undefined
    this.looking = true
    this.lookedAt = Date.now()
    let removed = 0
    try {
      const queues = new Set([...this.waits].map(wait => wait.queue))
      const [paused, count, ...found] = await this.getClient().lookForJobs(
        this.scheduledKey(), this.jobHashPrefix(), this.keyPrefix(), this.pausedKey(),
        String(this.lookedAt), String(LOOK_BATCH_SIZE), asked, ...queues,
      ) as [number, number, ...string[]]
      removed = count
      const ready = new Set(found)
      for (const wait of this.waits) if (ready.has(wait.queue)) wait.end()
      return paused === 1
    } finally {
      this.looking = false
      if (this.client) this.scheduleLook(removed === LOOK_BATCH_SIZE)
    }
  }

  /** The next look, unless a worker's question about a pause brings one first. */
  private scheduleLook(immediate = false): void {
    clearTimeout(this.lookTimer)
    this.lookTimer = setTimeout(() => {
      this.lookTimer = undefined
      if (this.waits.size > 0 && !this.looking && !this.format.refused) void this.look().catch(() => {}) // the next one tries again
    }, immediate ? 0 : Math.max(0, this.lookedAt + LOOK_INTERVAL + 100 - Date.now()))
    this.lookTimer.unref?.()
  }

  /**
   * End the BRPOPLPUSH under way as if it had timed out. Closing the connection
   * instead could lose a job Redis had just popped. The call can get ahead of the
   * BRPOPLPUSH, which is sent on the other connection, so repeat until the wait is over.
   */
  private async interruptBlocking(commandClient: any, isWaiting: () => boolean): Promise<void> {
    try {
      while (isWaiting()) {
        const clients: string = await commandClient.client('LIST')
        const id = clients.split('\n').find(line => line.includes(` name=${this.blockingName} `))?.match(/^id=(\d+)/)?.[1]
        if (id && isWaiting()) await commandClient.client('UNBLOCK', id, 'TIMEOUT')
        if (isWaiting()) await new Promise(r => setTimeout(r, 20))
      }
    } catch (error) {
      if (error instanceof Error && /^(NOPERM|ERR unknown (command|subcommand))/i.test(error.message)) {
        this.canInterruptBlocking = false
      }
    }
  }

  async batchDequeue(queue: string, count: number): Promise<DequeuedJob[]> {
    return this.dequeue(queue, count)
  }

  async ackBatch(items: Array<{ jobId: string; completionToken?: string }>): Promise<AckResult[]> {
    const client = this.getClient()
    const pipeline = client.pipeline()
    const drops = this.drops

    for (const item of items) {
      this.letGo(item.jobId, item.completionToken)
      pipeline.ackJob(
        this.jobKey(item.jobId),
        this.keyPrefix(),
        item.completionToken ?? '',
        new Date().toISOString(),
        item.jobId,
      )
    }

    const results = await pipeline.exec()
    return results!.map(([err, val]: [Error | null, unknown]) => ({
      alreadyCompleted: err != null || !this.applied(val as number, drops),
    }))
  }

  /**
   * Put back the jobs of workers that are gone: active jobs that no adapter has
   * confirmed holding for `maxAgeMs`, and ids a blocking fetch popped and never
   * activated. Adapters confirm their jobs every 20 seconds, so a smaller `maxAgeMs`
   * also takes jobs from workers that are alive.
   */
  async recoverStaleJobs(queue: string, maxAgeMs: number): Promise<string[]> {
    checkQueue(queue)
    const client = this.getClient()
    if (this.format.refused) return []

    const recovered = await client.recoverJobs(
      this.activeKey(queue),
      this.jobHashPrefix(),
      this.priorityKey(queue),
      this.processingKey(queue),
      this.seqKey(queue),
      String(maxAgeMs),
    ) as string[]

    return recovered ?? []
  }

  /** Stop confirming a job, if this is the token it is held under. */
  private letGo(jobId: string, token?: string): void {
    if (this.held.get(jobId)?.token === token) this.held.delete(jobId)
  }

  /**
   * Tell Redis this adapter is alive and still holds its jobs. A job that is not
   * confirmed, because the process died, lost its connection or never learned that the
   * job was handed to it, is put back by recoverStaleJobs.
   */
  private async confirmHeld(): Promise<void> {
    const client = this.client
    if (!client || this.confirming || this.held.size === 0) return
    this.confirming = true
    try {
      const asked = new Map(this.held)
      const byQueue = new Map<string, string[]>()
      for (const [id, { queue, token }] of asked) {
        const args = byQueue.get(queue)
        if (args) args.push(id, token)
        else byQueue.set(queue, [id, token])
      }
      for (const [queue, args] of byQueue) {
        const lost = await client.confirmJobs(this.activeKey(queue), this.jobHashPrefix(), ...args) as string[]
        // Someone else holds these by now, or their outcome is stored
        for (const id of lost) this.letGo(id, asked.get(id)!.token)
      }
    } catch {
      // Redis did not answer; the next round tries again
    } finally {
      this.confirming = false
    }
  }

  private createBlockingClient(): BlockingConnection {
    const options = { connectionName: this.blockingName, lazyConnect: true }
    const client = this.opts.url
      ? new Redis(this.opts.url, options)
      : new Redis({
          host: this.opts.host ?? 'localhost',
          port: this.opts.port ?? 6379,
          password: this.opts.password,
          db: this.opts.db ?? 0,
          ...options,
        })

    const connection = { client, ready: client.connect(), line: Promise.resolve() }
    void connection.ready.catch(() => {
      if (this.blockingClient === connection) this.blockingClient = null
      client.disconnect()
    })
    return connection
  }

  private getClient(): any {
    if (!this.client || this.connecting) {
      throw new Error('Redis backend not connected. Call connect() first.')
    }
    return this.client
  }
}

/** QUIT, or just close the connection if Redis does not answer. */
async function quitOrDrop(client: any): Promise<void> {
  let timer: NodeJS.Timeout | undefined
  const expired = new Promise<void>(resolve => { timer = setTimeout(resolve, DISCONNECT_TIMEOUT) })
  try {
    await Promise.race([client.quit(), expired])
  } finally {
    clearTimeout(timer)
    client.disconnect()
  }
}
