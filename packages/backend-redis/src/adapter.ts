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

export interface RedisAdapterOpts {
  host?: string
  port?: number
  password?: string
  db?: number
  url?: string
  keyPrefix?: string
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

export function deserializeJobFromHash(hash: JobHash): Job {
  // Unpack _ext blob if present (new packed format), fall back to individual fields (legacy)
  const ext: Record<string, unknown> | null = hash['_ext'] ? JSON.parse(hash['_ext']) : null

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
    payload: JSON.parse(hash['payload'] ?? 'null'),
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
    result: hash['result'] ? JSON.parse(hash['result']) : (ext?.result ?? undefined),
    error: hash['error'] ? JSON.parse(hash['error']) as JobError : (ext?.error as JobError | undefined),
    meta: hash['meta']
      ? JSON.parse(hash['meta']) as Record<string, unknown>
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

// ─── Lua Scripts ──────────────────────────────────────────────────────────────

/** `now_ms`: the server's clock in milliseconds. */
const LUA_NOW = `
local time = redis.call('TIME')
local now_ms = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
`

const LUA_ARRIVAL = `
local function next_arrival(seq_key)
  local next = redis.call('INCRBY', seq_key, 1)
  if next < 9007199254740992 then return string.format('%019d', next) end
  local seq = redis.call('GET', seq_key)
  return string.rep('0', 19 - #seq) .. seq
end

local function ordered_member(arrival, id)
  return arrival .. ':' .. id
end
`

/** The arrival number of the first job a queue takes in. */
const LUA_FIRST_ARRIVAL = `
local FIRST_ARRIVAL = '0000000000000000001'
`

const LUA_MEMBER_ID = `
local function member_id(member)
  return string.sub(member, 21)
end
`

const LUA_TYPES = `
local function require_type(key, expected)
  local actual = redis.call('TYPE', key).ok
  if actual ~= 'none' and actual ~= expected then
    error('WRONGTYPE ' .. key .. ' must be a ' .. expected)
  end
end
`

const LUA_READY = `
${LUA_ARRIVAL}
${LUA_TYPES}
local function job_priority(value)
  local priority = tonumber(value) or 0
  if priority ~= priority then return 0 end
  return priority
end

local function add_ordered(priority_key, priority, arrival, id)
  redis.call('ZADD', priority_key, string.format('%.17g', -priority), ordered_member(arrival, id))
end

local function remove_previous_ready(ready_key, priority_key, id, previous)
  if previous[1] and previous[2] == 'pending' and not previous[3] then
    local removed = redis.call('ZREM', priority_key, ordered_member(previous[1], id))
    if removed == 0 then redis.call('LREM', ready_key, 0, id) end
  end
end

local function leave_scheduled(hash_key, scheduled_key, member)
  if member then
    redis.call('ZREM', scheduled_key, member)
    redis.call('HDEL', hash_key, '_scheduled_member')
  end
end

local function arrive(hash_key, seq_key, ready_key, priority_key, priority, id, scheduled_key)
  local previous = redis.call('HMGET', hash_key, '_arrival', 'status', '_scheduled_member')
  local arrival = next_arrival(seq_key)
  require_type(ready_key, 'list')
  require_type(priority_key, 'zset')
  if scheduled_key then leave_scheduled(hash_key, scheduled_key, previous[3]) end
  remove_previous_ready(ready_key, priority_key, id, previous)
  if priority == 0 then
    redis.call('LPUSH', ready_key, id)
  else
    add_ordered(priority_key, priority, arrival, id)
  end
  redis.call('HSET', hash_key, '_arrival', arrival)
end
`

const LUA_PUT_BACK = `
${LUA_READY}
local function put_back(hash_key, id, priority_key, seq_key, attempts)
  local job = redis.call('HMGET', hash_key, 'priority', '_arrival', 'status')
  if not job[3] then return false end
  local arrival = job[2] or next_arrival(seq_key)
  if attempts and attempts ~= '0' then
    require_type(priority_key, 'zset')
    redis.call('HINCRBY', hash_key, 'attempt', attempts)
  end
  add_ordered(priority_key, job_priority(job[1]), arrival, id)
  redis.call('HSET', hash_key, 'status', 'pending', 'started_at', '', 'completion_token', '', '_arrival', arrival)
  return true
end
`

const LUA_HASH = `
local function hash_field(data, field)
  for i = 1, #data, 2 do
    if data[i] == field then return data[i + 1] end
  end
end
`

const LUA_ACTIVATION_DATA = `
local function activation_data(data, started_at, token)
  local size = #data
  data[size + 1], data[size + 2] = 'status', 'active'
  data[size + 3], data[size + 4] = 'started_at', started_at
  data[size + 5], data[size + 6] = 'completion_token', token
  return cjson.encode(data)
end
`

const LUA_ACTIVATE = `
${LUA_NOW}
${LUA_HASH}
${LUA_ACTIVATION_DATA}
local function activate(active_key, hash_key, id, started_at, token, data)
  if #data == 0 then return nil end

  local result = activation_data(data, started_at, token)
  redis.call('ZADD', active_key, now_ms, id)
  redis.call('HSET', hash_key, 'status', 'active', 'started_at', started_at, 'completion_token', token)
  return {id, token, result}
end
`

const LUA_CLAIM = `
${LUA_ACTIVATE}
${LUA_MEMBER_ID}
local function remove_ready(ready_key, priority_key, member, cursor)
  if member then
    redis.call('ZREM', priority_key, member)
    cursor.ordered = nil
  else
    redis.call('RPOP', ready_key)
    if cursor.ready then cursor.ready[#cursor.ready] = nil end
  end
end

local function peek_next(ready_key, priority_key, hash_prefix, cursor, limit)
  while true do
    if not cursor.ordered then cursor.ordered = redis.call('ZRANGE', priority_key, 0, 0, 'WITHSCORES') end
    local member = cursor.ordered[1]
    local score = tonumber(cursor.ordered[2])
    local ready_id, data
    if not member and (cursor.ready or limit > 1) then
      if not cursor.ready or #cursor.ready == 0 then
        cursor.ready = redis.call('LRANGE', ready_key, -limit, -1)
      end
      ready_id = cursor.ready[#cursor.ready]
    elseif not member or score >= 0 then
      ready_id = redis.call('LINDEX', ready_key, -1)
    end
    if ready_id and score == 0 then
      data = redis.call('HGETALL', hash_prefix .. ready_id)
      local arrival = hash_field(data, '_arrival')
      if arrival and arrival >= string.sub(member, 1, 19) then ready_id, data = nil, nil end
    end
    local id = ready_id or (member and member_id(member))
    if not id then return nil end
    if ready_id then member = nil end

    data = data or redis.call('HGETALL', hash_prefix .. id)
    if hash_field(data, 'id') then return id, member, data end
    remove_ready(ready_key, priority_key, member, cursor)
  end
end

local function claim_ready(ready_key, priority_key, active_key, hash_prefix, started_at, id, member, data, cursor)
  local job = activate(active_key, hash_prefix .. id, id, started_at, id .. ':' .. time[1] .. time[2], data)
  remove_ready(ready_key, priority_key, member, cursor)
  return job
end
`

// Claim up to the requested number of jobs in priority and arrival order.
// KEYS: ready list, active sorted set, job hash prefix, priority sorted set, paused queues set
// ARGV: count, started_at, queue name
// Returns: array of [id, token, jsonEncodedHashData, ...] triplets
export const DEQUEUE_SCRIPT = `
if redis.call('SISMEMBER', KEYS[5], ARGV[3]) == 1 then return {} end
${LUA_CLAIM}
local results, cursor = {}, {}
local count = math.floor(tonumber(ARGV[1]))
for i = 1, count do
  local id, member, data = peek_next(KEYS[1], KEYS[4], KEYS[3], cursor, count - i + 1)
  if not id then break end
  local job = claim_ready(KEYS[1], KEYS[4], KEYS[2], KEYS[3], ARGV[2], id, member, data, cursor)
  for _, value in ipairs(job) do table.insert(results, value) end
end
return results
`

// Activate a parked blocking claim or return it to the queue.
// KEYS: active sorted set, job hash prefix, paused queues set, processing list,
// priority sorted set, arrival counter
// ARGV: completion token, started_at, job id, queue name
export const ACTIVATE_SCRIPT = `
local job_id = ARGV[3]
local processing_key = KEYS[4]
local priority_key = KEYS[5]
local hash_key = KEYS[2] .. job_id
if not redis.call('LPOS', processing_key, job_id) then return nil end

local arrival = redis.call('HGET', hash_key, '_arrival')
if not arrival and redis.call('EXISTS', hash_key) == 0 then
  redis.call('LREM', processing_key, 1, job_id)
  return nil
end

${LUA_PUT_BACK}
${LUA_ACTIVATE}
${LUA_MEMBER_ID}
if redis.call('SISMEMBER', KEYS[3], ARGV[4]) == 1 then
  put_back(hash_key, job_id, priority_key, KEYS[6])
  redis.call('LREM', processing_key, 1, job_id)
  return nil
end

while true do
  local ordered = redis.call('ZRANGE', priority_key, 0, 0, 'WITHSCORES')
  local member = ordered[1]
  if not member then break end
  local score = tonumber(ordered[2])
  if score > 0 or (score == 0 and (not arrival or member >= ordered_member(arrival, job_id))) then break end

  local first_id = member_id(member)
  local first_hash = KEYS[2] .. first_id
  local data = redis.call('HGETALL', first_hash)
  if hash_field(data, 'id') then
    require_type(KEYS[1], 'zset')
    put_back(hash_key, job_id, priority_key, KEYS[6])
    redis.call('LREM', processing_key, 1, job_id)
    local job = activate(KEYS[1], first_hash, first_id, ARGV[2], first_id .. ':' .. time[1] .. time[2], data)
    redis.call('ZREM', priority_key, member)
    return job
  end
  redis.call('ZREM', priority_key, member)
end

local job = activate(KEYS[1], hash_key, job_id, ARGV[2], ARGV[1], redis.call('HGETALL', hash_key))
redis.call('LREM', processing_key, 1, job_id)
return job
`

const LUA_ACK = `
local function ack_queue(hash_key, token)
  local job = redis.call('HMGET', hash_key, 'completion_token', 'queue')
  if token ~= '' and job[1] ~= token then return nil end
  return job[2]
end

local function acknowledge(hash_key, queue_prefix, job_id, completed_at, result_arg, ts, keep_lease)
  local channel = queue_prefix .. ':events'
  local result_json = result_arg ~= '' and result_arg or (redis.call('HGET', hash_key, 'result') or '')
  local event = cjson.encode({event='completed', jobId=job_id, result=result_json, ts=ts})
  if not keep_lease then
    local removed = redis.pcall('ZREM', queue_prefix .. ':active', job_id)
    if type(removed) == 'table' then return removed end
  end
  redis.call('XADD', channel .. ':stream', 'MAXLEN', '~', 500, '*', 'event', 'completed', 'jobId', job_id, 'result', result_json)
  if result_arg ~= '' then
    redis.call('HSET', hash_key, 'status', 'completed', 'completed_at', completed_at, 'result', result_arg)
  else
    redis.call('HSET', hash_key, 'status', 'completed', 'completed_at', completed_at)
  end
  redis.call('PUBLISH', channel, event)
  return 1
end
`

// Runs only when an acknowledgement stopped part-way. The job has left the active set but is
// still recorded as running, so it gets its lease back.
const LUA_STILL_HELD = `
if redis.call('HGET', KEYS[1], 'status') == 'active' then
  redis.call('ZADD', queue_prefix .. ':active', 'NX', tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000), ARGV[3])
end
`

// Acknowledge a job and publish completion.
// KEYS: job hash, key prefix
// ARGV: completion token, completed_at, job ID, optional result JSON
export const ACK_SCRIPT = `
${LUA_ACK}
local queue = ack_queue(KEYS[1], ARGV[1])
if not queue then return 0 end
local time = redis.call('TIME')
local queue_prefix = KEYS[2] .. queue
local ok, result = pcall(acknowledge, KEYS[1], queue_prefix, ARGV[3], ARGV[2], ARGV[4] or '', time[1])
if ok then return result end
${LUA_STILL_HELD}
return redis.error_reply(result)
`

// Acknowledge a job and claim the next one in the same call.
// KEYS: job hash, key prefix, ready list, fetch queue active set, job hash prefix,
// priority sorted set, paused queues set
// ARGV: completion token, completed_at, job ID, optional result JSON, fetch queue
export const ACK_AND_FETCH_SCRIPT = `
${LUA_ACK}
${LUA_ACTIVATION_DATA}
local queue = ack_queue(KEYS[1], ARGV[1])
if not queue then return {0} end

local ready_key, active_key, hash_prefix, priority_key = KEYS[3], KEYS[4], KEYS[5], KEYS[6]
local id, member, data
if redis.call('SISMEMBER', KEYS[7], ARGV[5]) == 0 then
  local ordered = redis.call('ZRANGE', priority_key, 0, 0, 'WITHSCORES')
  if not ordered[1] then
    while true do
      id = redis.call('RPOP', ready_key)
      if not id then break end
      data = redis.pcall('HGETALL', hash_prefix .. id)
      if data.err then
        redis.call('RPUSH', ready_key, id)
        return data
      end
      if #data > 0 then break end
    end
  else
    ${LUA_HASH}
    ${LUA_MEMBER_ID}
    while true do
      member = ordered[1]
      local score = tonumber(ordered[2])
      local tail
      if not member or score >= 0 then tail = redis.call('LINDEX', ready_key, -1) end
      if tail then
        local ready_data = redis.call('HGETALL', hash_prefix .. tail)
        local arrival = hash_field(ready_data, '_arrival')
        if score ~= 0 or not arrival or arrival < string.sub(member, 1, 19) then
          id, data, member = tail, ready_data, nil
          redis.call('RPOP', ready_key)
          if #data > 0 then break end
        end
      end
      if member then
        id = member_id(member)
        data = redis.call('HGETALL', hash_prefix .. id)
        if hash_field(data, 'id') then break end
        redis.call('ZREM', priority_key, member)
        ordered = redis.call('ZRANGE', priority_key, 0, 0, 'WITHSCORES')
      elseif not tail then
        id = nil
        break
      end
    end
  end
end

local time = redis.call('TIME')
local queue_prefix = KEYS[2] .. queue
local same_claim = id and id == ARGV[3] and queue == ARGV[5]
if id then
  local now_ms = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
  local lease = redis.pcall('ZADD', active_key, now_ms, id)
  if type(lease) == 'table' then
    if not member then redis.call('RPUSH', ready_key, id) end
    return lease
  end
end

local ok, result = pcall(acknowledge, KEYS[1], queue_prefix, ARGV[3], ARGV[2], ARGV[4] or '', time[1], same_claim)
if not ok or type(result) == 'table' then
  if id then
    if not same_claim then redis.call('ZREM', active_key, id) end
    if not member then redis.call('RPUSH', ready_key, id) end
  end
  if not ok then
    ${LUA_STILL_HELD}
    return redis.error_reply(result)
  end
  return result
end
if not id then return {1} end

local token = id .. ':' .. time[1] .. time[2]
redis.call('HSET', hash_prefix .. id, 'status', 'active', 'started_at', ARGV[2], 'completion_token', token)
if member then redis.call('ZREM', priority_key, member) end
return {1, id, token, activation_data(data, ARGV[2], token)}
`

/**
 * The dead set that lists a record about to be replaced, if that record is dead.
 * `previous` is its `_arrival`, `status`, `_scheduled_member` and `queue`.
 */
const LUA_REPLACED = `
local function replaced_dead_key(prefix, previous)
  if previous[2] == 'dead' and previous[4] then return prefix .. previous[4] .. ':dead' end
end
`

// With `replacing`, returns the dead set the caller takes the job out of once it has
// stored the new record.
const LUA_SCHEDULE = `
${LUA_REPLACED}
local function schedule(hash_key, scheduled_key, seq_key, prefix, run_at, id, replacing)
  local previous = redis.call('HMGET', hash_key, '_arrival', 'status', '_scheduled_member', 'queue')
  local dead_key = replacing and replaced_dead_key(prefix, previous)
  if dead_key then require_type(dead_key, 'zset') end
  local member = ordered_member(next_arrival(seq_key), id)
  redis.call('ZADD', scheduled_key, run_at, member)
  if previous[3] then
    redis.call('ZREM', scheduled_key, previous[3])
  elseif previous[4] then
    local queue_prefix = prefix .. previous[4]
    remove_previous_ready(queue_prefix .. ':ready', queue_prefix .. ':priority', id, previous)
  end
  redis.call('HSET', hash_key, '_scheduled_member', member)
  return dead_key
end
`

// Nack Lua: handles requeue, dead-letter, fail in one call
// For requeue: the job goes behind the waiting jobs of its priority, or to the scheduled
// sorted set if delayed
// KEYS[1] = hash key, KEYS[2] = key prefix
// ARGV[1] = jobId, ARGV[2] = mode (requeue|dead|fail), ARGV[3] = error json
// ARGV[4] = delay ms, ARGV[5] = now ms, ARGV[6] = allowed statuses JSON or empty
// ARGV[7] = optional completion token
export const NACK_SCRIPT = `
local hash_key = KEYS[1]
local prefix = KEYS[2]
local job_id = ARGV[1]
local mode = ARGV[2]
local error_json = ARGV[3]
local delay_ms = tonumber(ARGV[4])
local now_ms = tonumber(ARGV[5])
${LUA_READY}
${LUA_SCHEDULE}

local job = redis.call('HMGET', hash_key, 'queue', 'status', 'completion_token', '_arrival', '_scheduled_member')
if not job[1] then return 0 end
local token = ARGV[7]
if token and (token == '' or job[2] ~= 'active' or job[3] ~= token) then return 0 end
if ARGV[6] and ARGV[6] ~= '' then
  local matches = false
  for _, status in ipairs(cjson.decode(ARGV[6])) do
    if status == job[2] then matches = true break end
  end
  if not matches then return 0 end
end

local queue_prefix = prefix .. job[1]
local active_key = queue_prefix .. ':active'
require_type(active_key, 'zset')

local dead_key = queue_prefix .. ':dead'
local leaving_dead = job[2] == 'dead' and mode ~= 'dead'
if leaving_dead or mode == 'dead' then require_type(dead_key, 'zset') end

if mode == 'dead' then
  require_type(queue_prefix .. ':events:stream', 'stream')
  local ts = redis.call('TIME')[1]
  local event = cjson.encode({event='failed', jobId=job_id, error=error_json, ts=ts})
  redis.call('XADD', queue_prefix .. ':events:stream', 'MAXLEN', '~', 500, '*', 'event', 'failed', 'jobId', job_id, 'error', error_json)
  redis.call('ZADD', dead_key, now_ms, job_id)
  redis.call('HSET', hash_key, 'status', 'dead', 'error', error_json)
  redis.call('ZREM', active_key, job_id)
  redis.call('PUBLISH', queue_prefix .. ':events', event)
  return 1
end

if mode == 'fail' then
  redis.call('HSET', hash_key, 'status', 'failed', 'error', error_json)
  if leaving_dead then redis.call('ZREM', dead_key, job_id) end
  redis.call('ZREM', active_key, job_id)
  return 1
end

local attempt = tonumber(redis.call('HGET', hash_key, 'attempt') or '1') + 1
local priority = job_priority(redis.call('HGET', hash_key, 'priority'))
local ready_key = queue_prefix .. ':ready'
local priority_key = queue_prefix .. ':priority'
local scheduled_key = prefix .. 'scheduled'
local run_at = ''
if delay_ms > 0 then
  require_type(scheduled_key, 'zset')
  require_type(prefix .. 'scheduled-seq', 'string')
  if job[4] and job[2] == 'pending' and not job[5] then
    require_type(ready_key, 'list')
    require_type(priority_key, 'zset')
  end
  run_at = string.format('%.0f', now_ms + delay_ms)
  schedule(hash_key, scheduled_key, prefix .. 'scheduled-seq', prefix, run_at, job_id)
else
  require_type(queue_prefix .. ':seq', 'string')
  require_type(ready_key, 'list')
  require_type(priority_key, 'zset')
  if job[5] then require_type(scheduled_key, 'zset') end
  arrive(hash_key, queue_prefix .. ':seq', ready_key, priority_key, priority, job_id, scheduled_key)
end
redis.call('HSET', hash_key, 'status', 'pending', 'attempt', tostring(attempt), 'run_at', run_at)
if error_json ~= '' then redis.call('HSET', hash_key, 'error', error_json) end
if leaving_dead then redis.call('ZREM', dead_key, job_id) end
redis.call('ZREM', active_key, job_id)
return 1
`

// Store one job and append it to the ready queue. The first job of a queue also puts the
// queue's name, which is one of the job's fields, in the set of queue names. A dead record
// stored under the same ID leaves the dead set of its queue.
// KEYS: job hash, arrival counter, ready list, priority sorted set, scheduled sorted set,
// set of queue names, key prefix
// ARGV: job ID, priority, then hash field/value pairs
const ENQUEUE_ONE_SCRIPT = `
${LUA_READY}
${LUA_FIRST_ARRIVAL}
${LUA_REPLACED}
local key, seq_key, ready_key, priority_key, scheduled_key, queues_key, prefix = unpack(KEYS)
local id = ARGV[1]
local priority = job_priority(ARGV[2])
local arrival = next_arrival(seq_key)
if arrival == FIRST_ARRIVAL then
  for i = 3, #ARGV, 2 do
    if ARGV[i] == 'queue' then
      local registration = redis.pcall('SADD', queues_key, ARGV[i + 1])
      if type(registration) == 'table' and registration.err then
        redis.call('INCRBY', seq_key, -1)
        return registration
      end
    end
  end
end
local previous, dead_key
if redis.call('EXISTS', key) == 1 then
  previous = redis.call('HMGET', key, '_arrival', 'status', '_scheduled_member', 'queue')
  require_type(ready_key, 'list')
  require_type(priority_key, 'zset')
  dead_key = replaced_dead_key(prefix, previous)
  if dead_key then require_type(dead_key, 'zset') end
elseif priority == 0 then
  require_type(ready_key, 'list')
else
  require_type(priority_key, 'zset')
end
redis.call('HSET', key, '_arrival', arrival, unpack(ARGV, 3))
if previous then
  leave_scheduled(key, scheduled_key, previous[3])
  remove_previous_ready(ready_key, priority_key, id, previous)
end
if priority == 0 then
  redis.call('LPUSH', ready_key, id)
else
  add_ordered(priority_key, priority, arrival, id)
end
if dead_key then redis.call('ZREM', dead_key, id) end
return 1
`

// Store a chunk of jobs and append them to the ready indexes. The first jobs of a queue also
// put the queue's name, which is one of the fields of each job, in the set of queue names. A
// dead record stored under the ID of one of the jobs leaves the dead set of its queue.
// KEYS: job hash prefix, arrival counter, ready list, priority sorted set, scheduled sorted set,
// set of queue names, key prefix
// ARGV: hash field count and names, then repeated job ID, priority and hash values
export const ENQUEUE_SCRIPT = `
${LUA_READY}
${LUA_REPLACED}
local hash_prefix, seq_key, ready_key, priority_key, scheduled_key, queues_key, prefix = unpack(KEYS)
local field_count = tonumber(ARGV[1])
local stride = field_count + 2
local count = (#ARGV - field_count - 1) / stride
local fields = {'_arrival', ''}
for j = 1, field_count do fields[2 * j + 1] = ARGV[j + 1] end
require_type(ready_key, 'list')
require_type(priority_key, 'zset')
if redis.call('INCRBY', seq_key, count) == count then
  for j = 1, field_count do
    if ARGV[j + 1] == 'queue' then
      local registration = redis.pcall('SADD', queues_key, ARGV[field_count + j + 3])
      if type(registration) == 'table' and registration.err then
        redis.call('INCRBY', seq_key, -count)
        return registration
      end
    end
  end
end
local last = redis.call('GET', seq_key)
local high = tonumber(string.sub(last, 1, -10)) or 0
local low = tonumber(string.sub(last, -9)) - count
local ready = {}
local ordered = {}

local function flush()
  if #ready > 0 then redis.call('LPUSH', ready_key, unpack(ready)) end
  if #ordered > 0 then redis.call('ZADD', priority_key, unpack(ordered)) end
  ready, ordered = {}, {}
end

local failures = {}
for i = field_count + 2, #ARGV, stride do
  local id = ARGV[i]
  local key = hash_prefix .. id
  local priority = job_priority(ARGV[i + 1])
  local kind = redis.call('TYPE', key).ok
  local arrival
  low = low + 1
  if low < 0 then
    arrival = string.format('%010d%09d', high - 1, low + 1000000000)
  else
    arrival = string.format('%010d%09d', high, low)
  end

  local previous, dead_key, wrong
  if kind == 'hash' then
    flush()
    previous = redis.call('HMGET', key, '_arrival', 'status', '_scheduled_member', 'queue')
    dead_key = replaced_dead_key(prefix, previous)
    local dead_kind = dead_key and redis.call('TYPE', dead_key).ok
    if dead_kind and dead_kind ~= 'zset' and dead_kind ~= 'none' then wrong = dead_key .. ' must be a zset' end
  elseif kind ~= 'none' then
    wrong = key .. ' must be a hash'
  end

  if wrong then
    table.insert(failures, id)
    table.insert(failures, 'WRONGTYPE ' .. wrong)
  else
    fields[2] = arrival
    for j = 1, field_count do fields[2 * j + 2] = ARGV[i + j + 1] end
    redis.call('HSET', key, unpack(fields))
    if previous then
      leave_scheduled(key, scheduled_key, previous[3])
      remove_previous_ready(ready_key, priority_key, id, previous)
      if dead_key then redis.call('ZREM', dead_key, id) end
    end
    if priority == 0 then
      table.insert(ready, id)
    else
      table.insert(ordered, string.format('%.17g', -priority))
      table.insert(ordered, ordered_member(arrival, id))
    end
  end
end
flush()
return failures
`

// Store a delayed job and register it for promotion. A queue has no counter that tells its
// first delayed job apart, so the caller says when the queue's name is to go in the set of
// queue names. A dead record stored under the same ID leaves the dead set of its queue.
// KEYS: job hash, scheduled sorted set, scheduled arrival counter, key prefix, set of queue names
// ARGV: due time (ms), job ID, the queue's name or an empty string once the caller has had
// it stored, then job hash field/value pairs
const SCHEDULE_SCRIPT = `
${LUA_READY}
${LUA_SCHEDULE}
if ARGV[3] ~= '' then redis.call('SADD', KEYS[5], ARGV[3]) end
local dead_key = schedule(KEYS[1], KEYS[2], KEYS[3], KEYS[4], ARGV[1], ARGV[2], true)
redis.call('HSET', KEYS[1], 'run_at', ARGV[1], unpack(ARGV, 4))
if dead_key then redis.call('ZREM', dead_key, ARGV[2]) end
return 1
`

// Poll scheduled: move due jobs behind the waiting jobs of their priority, in due-time order
// KEYS: scheduled sorted set, hash prefix, key prefix
// ARGV: current timestamp (ms), limit
export const POLL_SCHEDULED_SCRIPT = `
local scheduled_key = KEYS[1]
local hash_prefix = KEYS[2]
local prefix = KEYS[3]
${LUA_READY}
${LUA_MEMBER_ID}

local members = redis.call('ZRANGEBYSCORE', scheduled_key, '-inf', ARGV[1], 'LIMIT', 0, ARGV[2])
local ids = {}
for _, member in ipairs(members) do
  local id = member_id(member)
  local hash_key = hash_prefix .. id
  local job = redis.call('HMGET', hash_key, 'queue', 'priority')
  if job[1] then
    local queue_prefix = prefix .. job[1]
    arrive(hash_key, queue_prefix .. ':seq', queue_prefix .. ':ready', queue_prefix .. ':priority', job_priority(job[2]), id)
    redis.call('HSET', hash_key, 'status', 'pending')
    redis.call('HDEL', hash_key, '_scheduled_member')
    table.insert(ids, id)
  end
  redis.call('ZREM', scheduled_key, member)
end
return ids
`

// Return parked claims and jobs with expired leases to the queue.
// KEYS: active sorted set, hash prefix, priority sorted set, processing list, arrival counter
// ARGV: how long a job may go unconfirmed, in ms
export const RECOVER_STALE_SCRIPT = `
local active_key = KEYS[1]
local hash_prefix = KEYS[2]
local recovered = {}
${LUA_NOW}
${LUA_PUT_BACK}

local stale = redis.call('ZRANGEBYSCORE', active_key, '-inf', now_ms - tonumber(ARGV[1]))
local processing_key = KEYS[4]
local count = redis.call('LLEN', processing_key)
for i = 1, count do
  local id = redis.call('LINDEX', processing_key, 0)
  local ok, returned = pcall(put_back, hash_prefix .. id, id, KEYS[3], KEYS[5])
  if not ok then
    redis.call('RPUSH', processing_key, id)
  elseif returned then
    table.insert(recovered, id)
  end
  redis.call('LPOP', processing_key)
end

for _, id in ipairs(stale) do
  local hash_key = hash_prefix .. id
  local ok, status = pcall(redis.call, 'HGET', hash_key, 'status')
  if ok and status == 'active' then
    local returned
    ok, returned = pcall(put_back, hash_key, id, KEYS[3], KEYS[5])
    if ok and returned then table.insert(recovered, id) end
  end
  if ok then redis.call('ZREM', active_key, id) end
end

return recovered
`

// Return jobs still held under the supplied completion tokens.
// KEYS: active sorted set, priority sorted set, hash prefix, arrival counter
// ARGV: attempts used up (0 or 1), then repeated pairs of job id and completion token
export const RETURN_JOBS_SCRIPT = `
local returned = {}
${LUA_PUT_BACK}
for i = 2, #ARGV, 2 do
  local id = ARGV[i]
  local hash_key = KEYS[3] .. id
  local held = redis.call('HMGET', hash_key, 'status', 'completion_token')
  if held[1] == 'active' and held[2] == ARGV[i + 1] then
    require_type(KEYS[1], 'zset')
    put_back(hash_key, id, KEYS[2], KEYS[4], ARGV[1])
    redis.call('ZREM', KEYS[1], id)
    table.insert(returned, id)
  end
end
return returned
`

// Confirm that the caller still holds its jobs, so that recovery leaves them alone
// KEYS[1] = active sorted set key, KEYS[2] = hash prefix
// ARGV = job id, completion token, repeated
// Returns: array of the job IDs the caller no longer holds
export const CONFIRM_HELD_SCRIPT = `
local lost = {}
${LUA_NOW}
for i = 1, #ARGV, 2 do
  local held = redis.call('HMGET', KEYS[2] .. ARGV[i], 'status', 'completion_token')
  if held[1] == 'active' and held[2] == ARGV[i + 1] then
    redis.call('ZADD', KEYS[1], now_ms, ARGV[i])
  else
    table.insert(lost, ARGV[i])
  end
end
return lost
`

// Release a lock only if the caller holds it
// KEYS[1] = lock key, ARGV[1] = lease token
const RELEASE_LOCK_SCRIPT = `
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
`

// Update a job only while the caller holds its completion token.
// KEYS: job hash
// ARGV: completion token, then field/value pairs
const UPDATE_HELD_JOB_SCRIPT = `
local held = redis.call('HMGET', KEYS[1], 'status', 'completion_token')
if held[1] == 'active' and held[2] == ARGV[1] then
  redis.call('HSET', KEYS[1], unpack(ARGV, 2))
end
`

const REDIS_SCRIPTS = {
  enqueueJob: { lua: ENQUEUE_ONE_SCRIPT, numberOfKeys: 7 },
  enqueueJobs: { lua: ENQUEUE_SCRIPT, numberOfKeys: 7 },
  claimJobs: { lua: DEQUEUE_SCRIPT, numberOfKeys: 5 },
  activateJob: { lua: ACTIVATE_SCRIPT, numberOfKeys: 6 },
  ackJob: { lua: ACK_SCRIPT, numberOfKeys: 2 },
  ackAndClaim: { lua: ACK_AND_FETCH_SCRIPT, numberOfKeys: 7 },
  nackJob: { lua: NACK_SCRIPT, numberOfKeys: 2 },
  returnHeldJobs: { lua: RETURN_JOBS_SCRIPT, numberOfKeys: 4 },
  scheduleJob: { lua: SCHEDULE_SCRIPT, numberOfKeys: 5 },
  promoteJobs: { lua: POLL_SCHEDULED_SCRIPT, numberOfKeys: 3 },
  releaseOwnedLock: { lua: RELEASE_LOCK_SCRIPT, numberOfKeys: 1 },
  updateHeldJob: { lua: UPDATE_HELD_JOB_SCRIPT, numberOfKeys: 1 },
  recoverJobs: { lua: RECOVER_STALE_SCRIPT, numberOfKeys: 5 },
  confirmJobs: { lua: CONFIRM_HELD_SCRIPT, numberOfKeys: 2 },
}
const ENQUEUE_CHUNK_SIZE = 512

const DISCONNECT_TIMEOUT = 3000

/**
 * How often an adapter confirms the jobs it holds. The worker recovers jobs that went
 * unconfirmed for 60 seconds, so two rounds in a row may fail before a job is at risk.
 */
const CONFIRM_HELD_INTERVAL = 20_000

export class RedisBackendAdapter implements BackendAdapter {
  readonly name = 'redis'
  readonly type = 'redis'
  readonly supportsBlocking = true

  private client: any = null
  /** Single blocking client -- created once, reused for all BRPOPLPUSH calls */
  private blockingClient: { client: RedisClient; ready: Promise<void> } | null = null
  /** Lets the command connection find the blocking one and interrupt its wait */
  private readonly blockingName = `exyron-blocking-${randomUUID()}`
  /** Jobs handed out through this adapter and not yet acked, nacked or returned */
  private readonly held = new Map<string, { queue: string; token: string }>()
  private confirmTimer: ReturnType<typeof setInterval> | undefined
  private confirming = false
  /** Queues whose name this connection has had stored while scheduling a job */
  private readonly listed = new Set<string>()
  private readonly opts: RedisAdapterOpts
  private readonly prefix: string

  constructor(opts: RedisAdapterOpts = {}) {
    this.opts = opts
    this.prefix = opts.keyPrefix ?? 'exyron'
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

  private lockKey(key: string): string {
    return `${this.prefix}:lock:${key}`
  }

  private jobHashPrefix(): string {
    return `${this.prefix}:job:`
  }

  async connect(): Promise<void> {
    if (this.client) return

    if (this.opts.url) {
      this.client = new Redis(this.opts.url)
    } else {
      this.client = new Redis({
        host: this.opts.host ?? 'localhost',
        port: this.opts.port ?? 6379,
        password: this.opts.password,
        db: this.opts.db ?? 0,
      })
    }

    for (const [name, script] of Object.entries(REDIS_SCRIPTS)) this.client.defineCommand(name, script)

    // Wait for ready
    await new Promise<void>((resolve, reject) => {
      const client = this.client!
      const onReady = () => { client.off('error', onError); resolve() }
      const onError = (err: Error) => { client.off('ready', onReady); reject(err) }
      client.once('ready', onReady)
      client.once('error', onError)
      if (client.status === 'ready') resolve()
    })

    this.confirmTimer = setInterval(() => { void this.confirmHeld() }, CONFIRM_HELD_INTERVAL)
    this.confirmTimer.unref?.()
  }

  async disconnect(): Promise<void> {
    const { client, blockingClient } = this
    this.client = null
    this.blockingClient = null
    // Whatever is still active under this adapter is recovered once it goes unconfirmed
    clearInterval(this.confirmTimer)
    this.confirmTimer = undefined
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
      this.scheduledKey(), this.queuesKey(), this.keyPrefix(), String(fields.length), ...fields,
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
    const client = this.getClient()
    const hash = serializeJobToHash(job)
    const args = [job.id, hash['priority']!]
    for (const field in hash) args.push(field, hash[field]!)
    try {
      await client.enqueueJob(
        this.jobKey(job.id), this.seqKey(job.queue), this.readyKey(job.queue), this.priorityKey(job.queue),
        this.scheduledKey(), this.queuesKey(), this.keyPrefix(), ...args,
      )
    } catch (error) {
      throw new Error(`Failed to enqueue job "${job.id}": ${(error as Error).message}`, { cause: error })
    }
    return job.id
  }

  async enqueueBulk(jobs: Job[]): Promise<string[]> {
    if (jobs.length === 0) return []
    const byQueue = new Map<string, Job[]>()
    for (const job of jobs) {
      const queue = byQueue.get(job.queue)
      if (queue) queue.push(job)
      else byQueue.set(job.queue, [job])
    }

    const pipeline = this.getClient().pipeline()
    const chunks: Job[][] = []
    for (const queue of byQueue.values()) {
      for (let offset = 0; offset < queue.length; offset += ENQUEUE_CHUNK_SIZE) {
        const chunk = queue.slice(offset, offset + ENQUEUE_CHUNK_SIZE)
        pipeline.enqueueJobs(...this.enqueueArgs(chunk))
        chunks.push(chunk)
      }
    }

    const replies = await pipeline.exec() as [Error | null, string[]][] | null
    for (const [index, chunk] of chunks.entries()) {
      const reply = replies?.[index]
      const jobId = chunk[0]!.id
      if (!reply) throw new Error(`Failed to enqueue job "${jobId}": Redis did not return a reply`)
      const [error, failed] = reply
      if (error) throw new Error(`Failed to enqueue job "${jobId}": ${error.message}`, { cause: error })
      if (failed[0]) throw new Error(`Failed to enqueue job "${failed[0]}": ${failed[1]}`)
    }
    return jobs.map(job => job.id)
  }

  async dequeue(queue: string, count: number): Promise<DequeuedJob[]> {
    const client = this.getClient()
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

  private decodeClaims(queue: string, results: string[] | null): DequeuedJob[] {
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

      const job = deserializeJobFromHash(hashData)
      this.held.set(id, { queue, token })
      dequeued.push({ ...job, completionToken: token })
    }

    return dequeued
  }

  async ack(jobId: string, completionToken?: string, resultJson?: string): Promise<AckResult> {
    const client = this.getClient()
    const completedAt = new Date().toISOString()
    this.letGo(jobId, completionToken)

    // Single Lua call — reads queue from hash, persists result, publishes event
    const result = await client.ackJob(
      this.jobKey(jobId),
      this.keyPrefix(),
      completionToken ?? '',
      completedAt,
      jobId,
      resultJson ?? '',
    ) as number

    return { alreadyCompleted: result === 0 }
  }

  async ackAndFetch(jobId: string, completionToken: string | undefined, queue: string, resultJson?: string): Promise<{ ackResult: AckResult; nextJob: DequeuedJob | null }> {
    const client = this.getClient()
    const completedAt = new Date().toISOString()
    this.letGo(jobId, completionToken)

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

    if (!result || result[0] === 0) {
      return { ackResult: { alreadyCompleted: true }, nextJob: null }
    }

    const [nextJob] = this.decodeClaims(queue, result.slice(1) as string[])
    return { ackResult: { alreadyCompleted: false }, nextJob: nextJob ?? null }
  }

  async nack(jobId: string, opts?: NackOpts): Promise<boolean | void> {
    const client = this.getClient()
    const token = opts?.completionToken
    if (token === '') return false

    // Single Lua call handles all nack variants: requeue, dead-letter, or fail
    const mode = opts?.deadLetter ? 'dead' : (opts?.requeue === false ? 'fail' : 'requeue')
    const error = opts?.reason !== undefined ? JSON.stringify({ message: opts.reason, retryable: mode === 'requeue' }) : ''
    const delay = opts?.delay ?? 0
    const fromStatuses = opts?.fromStatuses
    const heldToken = fromStatuses === undefined ? undefined : this.held.get(jobId)?.token
    if (fromStatuses === undefined) this.letGo(jobId, token)

    const applied = await client.nackJob(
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
    if (fromStatuses !== undefined && applied === 1 && heldToken) this.letGo(jobId, token ?? heldToken)
    if (token !== undefined || fromStatuses !== undefined) return applied === 1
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
    return await this.getClient().sadd(this.pausedKey(), queue) === 1
  }

  async resumeQueue(queue: string): Promise<boolean> {
    return await this.getClient().srem(this.pausedKey(), queue) === 1
  }

  async isQueuePaused(queue: string): Promise<boolean> {
    return await this.getClient().sismember(this.pausedKey(), queue) === 1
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
    return deserializeJobFromHash(hashData)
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

        const job = deserializeJobFromHash(hashData)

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
    const client = this.getClient()
    const scheduled = {
      ...job,
      status: 'scheduled' as const,
      runAt,
    }

    const unlisted = !this.listed.has(job.queue)
    await client.scheduleJob(
      this.jobKey(job.id),
      this.scheduledKey(),
      `${this.prefix}:scheduled-seq`,
      this.keyPrefix(),
      this.queuesKey(),
      String(runAt.getTime()),
      job.id,
      unlisted ? job.queue : '',
      ...Object.entries(serializeJobToHash(scheduled)).flat(),
    )
    if (unlisted && this.client === client) this.listed.add(job.queue)

    return job.id
  }

  async pollScheduled(now: Date, limit: number): Promise<Job[]> {
    return this._pollScheduledImpl(now, limit)
  }

  private async _pollScheduledImpl(now: Date, limit: number): Promise<Job[]> {
    const client = this.getClient()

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
      results.push(deserializeJobFromHash(hashData))
    }

    return results
  }

  async acquireLock(key: string, ttlMs: number, token: string): Promise<boolean> {
    if (typeof token !== 'string' || !token) throw new Error('Lock token must be a nonempty string')
    const client = this.getClient()
    const result = await client.set(this.lockKey(key), token, 'NX', 'PX', ttlMs)
    return result === 'OK'
  }

  /** Does nothing if the lock ran out or was taken under another token. */
  async releaseLock(key: string, token: string): Promise<void> {
    if (typeof token !== 'string' || !token) throw new Error('Lock token must be a nonempty string')
    const client = this.getClient()
    await client.releaseOwnedLock(this.lockKey(key), token)
  }

  async atomic(ops: AtomicOp[]): Promise<void> {
    // Process ops sequentially — Redis pipelines don't support conditional logic
    // For true atomicity across complex ops, Lua scripts would be needed per use case
    for (const op of ops) {
      switch (op.type) {
        case 'enqueue':
          await this.enqueue(op.job)
          break
        case 'ack':
          await this.ack(op.jobId)
          break
        case 'nack':
          await this.nack(op.jobId, op.opts)
          break
        case 'update': {
          const client = this.getClient()
          const updates: string[] = []
          const { updates: upd } = op

          if (upd.status !== undefined) updates.push('status', upd.status)
          if (upd.priority !== undefined) updates.push('priority', String(upd.priority))
          if (upd.attempt !== undefined) updates.push('attempt', String(upd.attempt))
          if (upd.result !== undefined) updates.push('result', JSON.stringify(upd.result))
          if (upd.error !== undefined) updates.push('error', JSON.stringify(upd.error))
          if (upd.meta !== undefined) updates.push('meta', JSON.stringify(upd.meta))

          if (updates.length > 0) {
            const key = this.jobKey(op.jobId)
            if (op.completionToken === undefined) await client.hset(key, ...updates)
            else await client.updateHeldJob(key, op.completionToken, ...updates)
          }
          break
        }
      }
    }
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
    if (signal?.aborted || this.blockingClient !== connection) return []
    const blockingClient = connection.client
    const timeoutSec = Math.max(1, Math.ceil(timeoutMs / 1000))

    let waiting = true
    const interrupt = () => { void this.interruptBlocking(commandClient, () => waiting) }
    signal?.addEventListener('abort', interrupt)

    let jobId: string | null = null
    try {
      // BRPOPLPUSH: pop from ready list, push to processing list
      // Returns the job ID string (the value that was in the list), or null on timeout
      jobId = await blockingClient.brpoplpush(
        this.readyKey(queue),
        this.processingKey(queue),
        timeoutSec,
      )
    } catch (err) {
      if (signal?.aborted || this.blockingClient !== connection) return [] // cut off by our own shutdown
      throw err
    } finally {
      waiting = false
      signal?.removeEventListener('abort', interrupt)
    }

    if (!jobId) return signal?.aborted || this.blockingClient !== connection ? [] : claim()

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
   * End the BRPOPLPUSH under way as if it had timed out. Closing the connection
   * instead could lose a job Redis had just popped. Several queues can be waiting in
   * line on the one connection, so repeat until this caller's wait is over.
   */
  private async interruptBlocking(commandClient: any, isWaiting: () => boolean): Promise<void> {
    try {
      while (isWaiting()) {
        const clients: string = await commandClient.client('LIST')
        const id = clients.split('\n').find(line => line.includes(` name=${this.blockingName} `))?.match(/^id=(\d+)/)?.[1]
        if (id && isWaiting()) await commandClient.client('UNBLOCK', id, 'TIMEOUT')
        if (isWaiting()) await new Promise(r => setTimeout(r, 20))
      }
    } catch {
      // Not allowed or not supported here: the wait ends by itself after its timeout
    }
  }

  async batchDequeue(queue: string, count: number): Promise<DequeuedJob[]> {
    return this.dequeue(queue, count)
  }

  async ackBatch(items: Array<{ jobId: string; completionToken?: string }>): Promise<AckResult[]> {
    const client = this.getClient()
    const pipeline = client.pipeline()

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
      alreadyCompleted: err != null || val === 0,
    }))
  }

  /**
   * Put back the jobs of workers that are gone: active jobs that no adapter has
   * confirmed holding for `maxAgeMs`, and ids a blocking fetch popped and never
   * activated. Adapters confirm their jobs every 20 seconds, so a smaller `maxAgeMs`
   * also takes jobs from workers that are alive.
   */
  async recoverStaleJobs(queue: string, maxAgeMs: number): Promise<string[]> {
    const client = this.getClient()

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

  /** Stop confirming a job. With a token, only if it is the token the job is held under. */
  private letGo(jobId: string, token?: string): void {
    if (!token || this.held.get(jobId)?.token === token) this.held.delete(jobId)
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

  private createBlockingClient(): { client: RedisClient; ready: Promise<void> } {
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

    const connection = { client, ready: client.connect() }
    void connection.ready.catch(() => {
      if (this.blockingClient === connection) this.blockingClient = null
      client.disconnect()
    })
    return connection
  }

  private getClient(): any {
    if (!this.client) {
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
