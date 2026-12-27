// Made by spec/build.mjs from spec/src. Do not edit it here: edit the source and run `pnpm spec`.
/** The version of the storage format this package reads and writes, from spec/VERSION. */
export const FORMAT = { major: 1, minor: 0 }
export const SCRIPTS = {
  ackAndClaim: `

local function ack_queue(hash_key, token)
  local job = redis.call('HMGET', hash_key, 'completion_token', 'queue', 'status')
  if not job[2] or (job[1] or '') ~= token then return nil, 0 end
  if job[3] == 'active' then return job[2] end
  return nil, job[3] == 'completed' and token ~= '' and 2 or 0
end

local function acknowledge(hash_key, queue_prefix, job_id, completed_at, result, ts, keep_lease)
  local channel = queue_prefix .. ':events'
  if not keep_lease then
    local removed = redis.pcall('ZREM', queue_prefix .. ':active', job_id)
    if type(removed) == 'table' then return removed end
  end
  local entry = redis.call('XADD', channel .. ':stream', 'MAXLEN', '~', 500, '*', 'event', 'completed', 'jobId', job_id)
  if result ~= '' then
    redis.call('HSET', hash_key, 'status', 'completed', 'completed_at', completed_at, 'result', result)
  else
    redis.call('HSET', hash_key, 'status', 'completed', 'completed_at', completed_at)
  end
  redis.call('PUBLISH', channel, cjson.encode({event='completed', jobId=job_id, ts=ts, streamId=entry}))
  return 1
end


local function activation_data(data, started_at, token)
  local size = #data
  data[size + 1], data[size + 2] = 'status', 'active'
  data[size + 3], data[size + 4] = 'started_at', started_at
  data[size + 5], data[size + 6] = 'completion_token', token
  return cjson.encode(data)
end

local queue, refusal = ack_queue(KEYS[1], ARGV[1])
if not queue then return {refusal} end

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
    
local function hash_field(data, field)
  for i = 1, #data, 2 do
    if data[i] == field then return data[i + 1] end
  end
end

    
local function member_id(member)
  return string.sub(member, 21)
end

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
    
if redis.call('HGET', KEYS[1], 'status') == 'active' then
  redis.call('ZADD', queue_prefix .. ':active', 'NX', tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000), ARGV[3])
end

    return redis.error_reply(result)
  end
  return result
end
if not id then return {1} end

local token = id .. ':' .. time[1] .. time[2]
redis.call('HSET', hash_prefix .. id, 'status', 'active', 'started_at', ARGV[2], 'completion_token', token)
if member then redis.call('ZREM', priority_key, member) end
return {1, id, token, activation_data(data, ARGV[2], token)}
`,
  ackJob: `

local function ack_queue(hash_key, token)
  local job = redis.call('HMGET', hash_key, 'completion_token', 'queue', 'status')
  if not job[2] or (job[1] or '') ~= token then return nil, 0 end
  if job[3] == 'active' then return job[2] end
  return nil, job[3] == 'completed' and token ~= '' and 2 or 0
end

local function acknowledge(hash_key, queue_prefix, job_id, completed_at, result, ts, keep_lease)
  local channel = queue_prefix .. ':events'
  if not keep_lease then
    local removed = redis.pcall('ZREM', queue_prefix .. ':active', job_id)
    if type(removed) == 'table' then return removed end
  end
  local entry = redis.call('XADD', channel .. ':stream', 'MAXLEN', '~', 500, '*', 'event', 'completed', 'jobId', job_id)
  if result ~= '' then
    redis.call('HSET', hash_key, 'status', 'completed', 'completed_at', completed_at, 'result', result)
  else
    redis.call('HSET', hash_key, 'status', 'completed', 'completed_at', completed_at)
  end
  redis.call('PUBLISH', channel, cjson.encode({event='completed', jobId=job_id, ts=ts, streamId=entry}))
  return 1
end

local queue, refusal = ack_queue(KEYS[1], ARGV[1])
if not queue then return refusal end
local time = redis.call('TIME')
local queue_prefix = KEYS[2] .. queue
local ok, result = pcall(acknowledge, KEYS[1], queue_prefix, ARGV[3], ARGV[2], ARGV[4] or '', time[1])
if ok then return result end

if redis.call('HGET', KEYS[1], 'status') == 'active' then
  redis.call('ZADD', queue_prefix .. ':active', 'NX', tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000), ARGV[3])
end

return redis.error_reply(result)
`,
  activateJob: `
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




local function next_arrival(seq_key)
  local next = redis.call('INCRBY', seq_key, 1)
  if next < 9007199254740992 then return string.format('%019d', next) end
  local seq = redis.call('GET', seq_key)
  return string.rep('0', 19 - #seq) .. seq
end

local function ordered_member(arrival, id)
  return arrival .. ':' .. id
end


local function require_type(key, expected)
  local actual = redis.call('TYPE', key).ok
  if actual ~= 'none' and actual ~= expected then
    error('WRONGTYPE ' .. key .. ' must be a ' .. expected)
  end
end

local function job_priority(value)
  local priority = tonumber(value) or 0
  if priority ~= priority then return 0 end
  return priority
end

local function add_ordered(priority_key, priority, arrival, id)
  redis.call('ZADD', priority_key, string.format('%.17g', -priority), ordered_member(arrival, id))
end

local function leave_ready(queue_prefix, id, arrival)
  return redis.call('ZREM', queue_prefix .. ':priority', ordered_member(arrival, id)) > 0
    or redis.call('LREM', queue_prefix .. ':ready', 0, id) > 0
end

local function arrive(hash_key, ready_key, priority_key, priority, id, arrival)
  if priority == 0 then
    redis.call('LPUSH', ready_key, id)
  else
    add_ordered(priority_key, priority, arrival, id)
  end
  redis.call('HSET', hash_key, '_arrival', arrival)
end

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



local time = redis.call('TIME')
local now_ms = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)


local function hash_field(data, field)
  for i = 1, #data, 2 do
    if data[i] == field then return data[i + 1] end
  end
end


local function activation_data(data, started_at, token)
  local size = #data
  data[size + 1], data[size + 2] = 'status', 'active'
  data[size + 3], data[size + 4] = 'started_at', started_at
  data[size + 5], data[size + 6] = 'completion_token', token
  return cjson.encode(data)
end

local function activate(active_key, hash_key, id, started_at, token, data)
  if #data == 0 then return nil end

  local result = activation_data(data, started_at, token)
  redis.call('ZADD', active_key, now_ms, id)
  redis.call('HSET', hash_key, 'status', 'active', 'started_at', started_at, 'completion_token', token)
  return {id, token, result}
end


local function member_id(member)
  return string.sub(member, 21)
end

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
`,
  claimJobs: `
if redis.call('SISMEMBER', KEYS[5], ARGV[3]) == 1 then return {} end



local time = redis.call('TIME')
local now_ms = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)


local function hash_field(data, field)
  for i = 1, #data, 2 do
    if data[i] == field then return data[i + 1] end
  end
end


local function activation_data(data, started_at, token)
  local size = #data
  data[size + 1], data[size + 2] = 'status', 'active'
  data[size + 3], data[size + 4] = 'started_at', started_at
  data[size + 5], data[size + 6] = 'completion_token', token
  return cjson.encode(data)
end

local function activate(active_key, hash_key, id, started_at, token, data)
  if #data == 0 then return nil end

  local result = activation_data(data, started_at, token)
  redis.call('ZADD', active_key, now_ms, id)
  redis.call('HSET', hash_key, 'status', 'active', 'started_at', started_at, 'completion_token', token)
  return {id, token, result}
end


local function member_id(member)
  return string.sub(member, 21)
end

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

local results, cursor = {}, {}
local count = math.floor(tonumber(ARGV[1]))
for i = 1, count do
  local id, member, data = peek_next(KEYS[1], KEYS[4], KEYS[3], cursor, count - i + 1)
  if not id then break end
  local job = claim_ready(KEYS[1], KEYS[4], KEYS[2], KEYS[3], ARGV[2], id, member, data, cursor)
  for _, value in ipairs(job) do table.insert(results, value) end
end
return results
`,
  confirmJobs: `
local lost = {}

local time = redis.call('TIME')
local now_ms = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)

for i = 1, #ARGV, 2 do
  local held = redis.call('HMGET', KEYS[2] .. ARGV[i], 'status', 'completion_token')
  if held[1] == 'active' and held[2] == ARGV[i + 1] then
    redis.call('ZADD', KEYS[1], now_ms, ARGV[i])
  else
    table.insert(lost, ARGV[i])
  end
end
return lost
`,
  enqueueJob: `


local function next_arrival(seq_key)
  local next = redis.call('INCRBY', seq_key, 1)
  if next < 9007199254740992 then return string.format('%019d', next) end
  local seq = redis.call('GET', seq_key)
  return string.rep('0', 19 - #seq) .. seq
end

local function ordered_member(arrival, id)
  return arrival .. ':' .. id
end


local function require_type(key, expected)
  local actual = redis.call('TYPE', key).ok
  if actual ~= 'none' and actual ~= expected then
    error('WRONGTYPE ' .. key .. ' must be a ' .. expected)
  end
end

local function job_priority(value)
  local priority = tonumber(value) or 0
  if priority ~= priority then return 0 end
  return priority
end

local function add_ordered(priority_key, priority, arrival, id)
  redis.call('ZADD', priority_key, string.format('%.17g', -priority), ordered_member(arrival, id))
end

local function leave_ready(queue_prefix, id, arrival)
  return redis.call('ZREM', queue_prefix .. ':priority', ordered_member(arrival, id)) > 0
    or redis.call('LREM', queue_prefix .. ':ready', 0, id) > 0
end

local function arrive(hash_key, ready_key, priority_key, priority, id, arrival)
  if priority == 0 then
    redis.call('LPUSH', ready_key, id)
  else
    add_ordered(priority_key, priority, arrival, id)
  end
  redis.call('HSET', hash_key, '_arrival', arrival)
end


local FIRST_ARRIVAL = '0000000000000000001'

local key, seq_key, ready_key, priority_key, queues_key = unpack(KEYS)
if redis.call('HLEN', key) > 0 then return 0 end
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
if priority == 0 then
  require_type(ready_key, 'list')
else
  require_type(priority_key, 'zset')
end
redis.call('HSET', key, unpack(ARGV, 3))
arrive(key, ready_key, priority_key, priority, id, arrival)
return 1
`,
  enqueueJobs: `


local function next_arrival(seq_key)
  local next = redis.call('INCRBY', seq_key, 1)
  if next < 9007199254740992 then return string.format('%019d', next) end
  local seq = redis.call('GET', seq_key)
  return string.rep('0', 19 - #seq) .. seq
end

local function ordered_member(arrival, id)
  return arrival .. ':' .. id
end


local function require_type(key, expected)
  local actual = redis.call('TYPE', key).ok
  if actual ~= 'none' and actual ~= expected then
    error('WRONGTYPE ' .. key .. ' must be a ' .. expected)
  end
end

local function job_priority(value)
  local priority = tonumber(value) or 0
  if priority ~= priority then return 0 end
  return priority
end

local function add_ordered(priority_key, priority, arrival, id)
  redis.call('ZADD', priority_key, string.format('%.17g', -priority), ordered_member(arrival, id))
end

local function leave_ready(queue_prefix, id, arrival)
  return redis.call('ZREM', queue_prefix .. ':priority', ordered_member(arrival, id)) > 0
    or redis.call('LREM', queue_prefix .. ':ready', 0, id) > 0
end

local function arrive(hash_key, ready_key, priority_key, priority, id, arrival)
  if priority == 0 then
    redis.call('LPUSH', ready_key, id)
  else
    add_ordered(priority_key, priority, arrival, id)
  end
  redis.call('HSET', hash_key, '_arrival', arrival)
end

local hash_prefix, seq_key, ready_key, priority_key, queues_key = unpack(KEYS)
local field_count = tonumber(ARGV[1])
local stride = field_count + 2
local count = (#ARGV - field_count - 1) / stride
local fields = {'_arrival', ''}
for j = 1, field_count do fields[2 * j + 1] = ARGV[j + 1] end
require_type(ready_key, 'list')
require_type(priority_key, 'zset')
local unlisted = redis.call('INCRBY', seq_key, count) == count
local last = redis.call('GET', seq_key)
local high = tonumber(string.sub(last, 1, -10)) or 0
local low = tonumber(string.sub(last, -9)) - count
local ready = {}
local ordered = {}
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

  if kind ~= 'none' then
    table.insert(failures, (i - field_count - 2) / stride + 1)
    table.insert(failures, kind == 'hash' and 'EXISTS' or 'WRONGTYPE ' .. key .. ' must be a hash')
  else
    fields[2] = arrival
    for j = 1, field_count do
      fields[2 * j + 2] = ARGV[i + j + 1]
      if unlisted and ARGV[j + 1] == 'queue' then
        local registration = redis.pcall('SADD', queues_key, ARGV[i + j + 1])
        if type(registration) == 'table' and registration.err then
          redis.call('INCRBY', seq_key, -count)
          return registration
        end
      end
    end
    unlisted = false
    redis.call('HSET', key, unpack(fields))
    if priority == 0 then
      table.insert(ready, id)
    else
      table.insert(ordered, string.format('%.17g', -priority))
      table.insert(ordered, ordered_member(arrival, id))
    end
  end
end
if unlisted then redis.call('INCRBY', seq_key, -count) end
if #ready > 0 then redis.call('LPUSH', ready_key, unpack(ready)) end
if #ordered > 0 then redis.call('ZADD', priority_key, unpack(ordered)) end
return failures
`,
  lookForJobs: `


local time = redis.call('TIME')
local now_ms = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)



local function next_arrival(seq_key)
  local next = redis.call('INCRBY', seq_key, 1)
  if next < 9007199254740992 then return string.format('%019d', next) end
  local seq = redis.call('GET', seq_key)
  return string.rep('0', 19 - #seq) .. seq
end

local function ordered_member(arrival, id)
  return arrival .. ':' .. id
end


local function require_type(key, expected)
  local actual = redis.call('TYPE', key).ok
  if actual ~= 'none' and actual ~= expected then
    error('WRONGTYPE ' .. key .. ' must be a ' .. expected)
  end
end

local function job_priority(value)
  local priority = tonumber(value) or 0
  if priority ~= priority then return 0 end
  return priority
end

local function add_ordered(priority_key, priority, arrival, id)
  redis.call('ZADD', priority_key, string.format('%.17g', -priority), ordered_member(arrival, id))
end

local function leave_ready(queue_prefix, id, arrival)
  return redis.call('ZREM', queue_prefix .. ':priority', ordered_member(arrival, id)) > 0
    or redis.call('LREM', queue_prefix .. ':ready', 0, id) > 0
end

local function arrive(hash_key, ready_key, priority_key, priority, id, arrival)
  if priority == 0 then
    redis.call('LPUSH', ready_key, id)
  else
    add_ordered(priority_key, priority, arrival, id)
  end
  redis.call('HSET', hash_key, '_arrival', arrival)
end


local function member_id(member)
  return string.sub(member, 21)
end

local function promote_due(scheduled_key, hash_prefix, prefix, limit)
  local members = redis.call('ZRANGEBYSCORE', scheduled_key, '-inf', now_ms, 'LIMIT', 0, limit)
  local ids = {}
  for _, member in ipairs(members) do
    local id = member_id(member)
    local hash_key = hash_prefix .. id
    local job = redis.call('HMGET', hash_key, 'queue', 'priority', '_scheduled_member')
    if job[1] and job[3] == member then
      local queue_prefix = prefix .. job[1]
      local ready_key, priority_key = queue_prefix .. ':ready', queue_prefix .. ':priority'
      local arrival = next_arrival(queue_prefix .. ':seq')
      require_type(ready_key, 'list')
      require_type(priority_key, 'zset')
      arrive(hash_key, ready_key, priority_key, job_priority(job[2]), id, arrival)
      redis.call('HSET', hash_key, 'status', 'pending')
      redis.call('HDEL', hash_key, '_scheduled_member')
      table.insert(ids, id)
    end
    redis.call('ZREM', scheduled_key, member)
  end
  return ids, #members
end

local moved, _, removed = pcall(promote_due, KEYS[1], KEYS[2], KEYS[3], ARGV[1])
local found = {redis.call('SISMEMBER', KEYS[4], ARGV[2]), moved and removed or 0}
local indexes = {}
for i = 3, #ARGV do
  table.insert(indexes, KEYS[3] .. ARGV[i] .. ':ready')
  table.insert(indexes, KEYS[3] .. ARGV[i] .. ':priority')
end
for first = 1, #indexes, 1000 do
  local last = math.min(first + 999, #indexes)
  if redis.call('EXISTS', unpack(indexes, first, last)) > 0 then
    for i = first, last, 2 do
      if redis.call('EXISTS', indexes[i], indexes[i + 1]) > 0 then
        table.insert(found, ARGV[(i + 5) / 2])
      end
    end
  end
end
return found
`,
  nackJob: `
local hash_key = KEYS[1]
local prefix = KEYS[2]
local job_id = ARGV[1]
local mode = ARGV[2]
local error_json = ARGV[3]
local delay_ms = tonumber(ARGV[4])
local call_id = ARGV[5]

local time = redis.call('TIME')
local now_ms = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)



local function next_arrival(seq_key)
  local next = redis.call('INCRBY', seq_key, 1)
  if next < 9007199254740992 then return string.format('%019d', next) end
  local seq = redis.call('GET', seq_key)
  return string.rep('0', 19 - #seq) .. seq
end

local function ordered_member(arrival, id)
  return arrival .. ':' .. id
end


local function require_type(key, expected)
  local actual = redis.call('TYPE', key).ok
  if actual ~= 'none' and actual ~= expected then
    error('WRONGTYPE ' .. key .. ' must be a ' .. expected)
  end
end

local function job_priority(value)
  local priority = tonumber(value) or 0
  if priority ~= priority then return 0 end
  return priority
end

local function add_ordered(priority_key, priority, arrival, id)
  redis.call('ZADD', priority_key, string.format('%.17g', -priority), ordered_member(arrival, id))
end

local function leave_ready(queue_prefix, id, arrival)
  return redis.call('ZREM', queue_prefix .. ':priority', ordered_member(arrival, id)) > 0
    or redis.call('LREM', queue_prefix .. ':ready', 0, id) > 0
end

local function arrive(hash_key, ready_key, priority_key, priority, id, arrival)
  if priority == 0 then
    redis.call('LPUSH', ready_key, id)
  else
    add_ordered(priority_key, priority, arrival, id)
  end
  redis.call('HSET', hash_key, '_arrival', arrival)
end

local run_at = mode == 'requeue' and delay_ms > 0 and string.format('%.0f', now_ms + delay_ms) or ''

local job = redis.call('HMGET', hash_key, 'queue', 'status', 'completion_token', '_arrival', '_scheduled_member', '_nack')
if not job[1] then return 0 end
if job[6] == call_id then return 2 end
local token = ARGV[7]
local statuses = ARGV[6]
if not token and (not statuses or statuses == '') then return 0 end
if token and (job[2] ~= 'active' or (job[3] or '') ~= token) then return 0 end
if statuses and statuses ~= '' then
  local matches = false
  for _, status in ipairs(cjson.decode(statuses)) do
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

local ready_key = queue_prefix .. ':ready'
local priority_key = queue_prefix .. ':priority'
local processing_key = queue_prefix .. ':processing'
local scheduled_key = prefix .. 'scheduled'
local waiting = job[4] and not job[5] and (job[2] == 'pending' or job[2] == 'scheduled')
if job[5] then require_type(scheduled_key, 'zset') end
if waiting then
  require_type(ready_key, 'list')
  require_type(priority_key, 'zset')
  require_type(processing_key, 'list')
end

local function leave_state()
  if not token then redis.call('HSET', hash_key, 'completion_token', '') end
  if job[5] then
    redis.call('ZREM', scheduled_key, job[5])
    redis.call('HDEL', hash_key, '_scheduled_member')
  elseif waiting and not leave_ready(queue_prefix, job_id, job[4]) then
    redis.call('LREM', processing_key, 0, job_id)
  end
end

if mode == 'dead' then
  require_type(queue_prefix .. ':events:stream', 'stream')
  local entry = redis.call('XADD', queue_prefix .. ':events:stream', 'MAXLEN', '~', 500, '*', 'event', 'failed', 'jobId', job_id, 'error', error_json)
  leave_state()
  redis.call('ZADD', dead_key, now_ms, job_id)
  redis.call('HSET', hash_key, 'status', 'dead', 'error', error_json, '_nack', call_id)
  redis.call('ZREM', active_key, job_id)
  redis.call('PUBLISH', queue_prefix .. ':events', cjson.encode({event='failed', jobId=job_id, error=error_json, ts=time[1], streamId=entry}))
  return 1
end

if mode == 'fail' then
  leave_state()
  redis.call('HSET', hash_key, 'status', 'failed', 'error', error_json, '_nack', call_id)
  if leaving_dead then redis.call('ZREM', dead_key, job_id) end
  redis.call('ZREM', active_key, job_id)
  return 1
end

local attempt = tonumber(redis.call('HGET', hash_key, 'attempt') or '1') + 1
local priority = job_priority(redis.call('HGET', hash_key, 'priority'))
if delay_ms > 0 then
  local seq_key = prefix .. 'scheduled-seq'
  require_type(scheduled_key, 'zset')
  require_type(seq_key, 'string')
  local member = ordered_member(next_arrival(seq_key), job_id)
  leave_state()
  redis.call('ZADD', scheduled_key, run_at, member)
  redis.call('HSET', hash_key, '_scheduled_member', member)
else
  local seq_key = queue_prefix .. ':seq'
  require_type(seq_key, 'string')
  require_type(ready_key, 'list')
  require_type(priority_key, 'zset')
  local arrival = next_arrival(seq_key)
  leave_state()
  arrive(hash_key, ready_key, priority_key, priority, job_id, arrival)
end
redis.call('HSET', hash_key, 'status', 'pending', 'attempt', tostring(attempt), 'run_at', run_at, '_nack', call_id)
if error_json ~= '' then redis.call('HSET', hash_key, 'error', error_json) end
if leaving_dead then redis.call('ZREM', dead_key, job_id) end
redis.call('ZREM', active_key, job_id)
return 1
`,
  promoteJobs: `


local time = redis.call('TIME')
local now_ms = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)



local function next_arrival(seq_key)
  local next = redis.call('INCRBY', seq_key, 1)
  if next < 9007199254740992 then return string.format('%019d', next) end
  local seq = redis.call('GET', seq_key)
  return string.rep('0', 19 - #seq) .. seq
end

local function ordered_member(arrival, id)
  return arrival .. ':' .. id
end


local function require_type(key, expected)
  local actual = redis.call('TYPE', key).ok
  if actual ~= 'none' and actual ~= expected then
    error('WRONGTYPE ' .. key .. ' must be a ' .. expected)
  end
end

local function job_priority(value)
  local priority = tonumber(value) or 0
  if priority ~= priority then return 0 end
  return priority
end

local function add_ordered(priority_key, priority, arrival, id)
  redis.call('ZADD', priority_key, string.format('%.17g', -priority), ordered_member(arrival, id))
end

local function leave_ready(queue_prefix, id, arrival)
  return redis.call('ZREM', queue_prefix .. ':priority', ordered_member(arrival, id)) > 0
    or redis.call('LREM', queue_prefix .. ':ready', 0, id) > 0
end

local function arrive(hash_key, ready_key, priority_key, priority, id, arrival)
  if priority == 0 then
    redis.call('LPUSH', ready_key, id)
  else
    add_ordered(priority_key, priority, arrival, id)
  end
  redis.call('HSET', hash_key, '_arrival', arrival)
end


local function member_id(member)
  return string.sub(member, 21)
end

local function promote_due(scheduled_key, hash_prefix, prefix, limit)
  local members = redis.call('ZRANGEBYSCORE', scheduled_key, '-inf', now_ms, 'LIMIT', 0, limit)
  local ids = {}
  for _, member in ipairs(members) do
    local id = member_id(member)
    local hash_key = hash_prefix .. id
    local job = redis.call('HMGET', hash_key, 'queue', 'priority', '_scheduled_member')
    if job[1] and job[3] == member then
      local queue_prefix = prefix .. job[1]
      local ready_key, priority_key = queue_prefix .. ':ready', queue_prefix .. ':priority'
      local arrival = next_arrival(queue_prefix .. ':seq')
      require_type(ready_key, 'list')
      require_type(priority_key, 'zset')
      arrive(hash_key, ready_key, priority_key, job_priority(job[2]), id, arrival)
      redis.call('HSET', hash_key, 'status', 'pending')
      redis.call('HDEL', hash_key, '_scheduled_member')
      table.insert(ids, id)
    end
    redis.call('ZREM', scheduled_key, member)
  end
  return ids, #members
end

return (promote_due(KEYS[1], KEYS[2], KEYS[3], ARGV[1]))
`,
  recoverJobs: `
local active_key = KEYS[1]
local hash_prefix = KEYS[2]
local recovered = {}

local time = redis.call('TIME')
local now_ms = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)




local function next_arrival(seq_key)
  local next = redis.call('INCRBY', seq_key, 1)
  if next < 9007199254740992 then return string.format('%019d', next) end
  local seq = redis.call('GET', seq_key)
  return string.rep('0', 19 - #seq) .. seq
end

local function ordered_member(arrival, id)
  return arrival .. ':' .. id
end


local function require_type(key, expected)
  local actual = redis.call('TYPE', key).ok
  if actual ~= 'none' and actual ~= expected then
    error('WRONGTYPE ' .. key .. ' must be a ' .. expected)
  end
end

local function job_priority(value)
  local priority = tonumber(value) or 0
  if priority ~= priority then return 0 end
  return priority
end

local function add_ordered(priority_key, priority, arrival, id)
  redis.call('ZADD', priority_key, string.format('%.17g', -priority), ordered_member(arrival, id))
end

local function leave_ready(queue_prefix, id, arrival)
  return redis.call('ZREM', queue_prefix .. ':priority', ordered_member(arrival, id)) > 0
    or redis.call('LREM', queue_prefix .. ':ready', 0, id) > 0
end

local function arrive(hash_key, ready_key, priority_key, priority, id, arrival)
  if priority == 0 then
    redis.call('LPUSH', ready_key, id)
  else
    add_ordered(priority_key, priority, arrival, id)
  end
  redis.call('HSET', hash_key, '_arrival', arrival)
end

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
`,
  releaseOwnedLock: `
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
`,
  returnHeldJobs: `
local returned = {}



local function next_arrival(seq_key)
  local next = redis.call('INCRBY', seq_key, 1)
  if next < 9007199254740992 then return string.format('%019d', next) end
  local seq = redis.call('GET', seq_key)
  return string.rep('0', 19 - #seq) .. seq
end

local function ordered_member(arrival, id)
  return arrival .. ':' .. id
end


local function require_type(key, expected)
  local actual = redis.call('TYPE', key).ok
  if actual ~= 'none' and actual ~= expected then
    error('WRONGTYPE ' .. key .. ' must be a ' .. expected)
  end
end

local function job_priority(value)
  local priority = tonumber(value) or 0
  if priority ~= priority then return 0 end
  return priority
end

local function add_ordered(priority_key, priority, arrival, id)
  redis.call('ZADD', priority_key, string.format('%.17g', -priority), ordered_member(arrival, id))
end

local function leave_ready(queue_prefix, id, arrival)
  return redis.call('ZREM', queue_prefix .. ':priority', ordered_member(arrival, id)) > 0
    or redis.call('LREM', queue_prefix .. ':ready', 0, id) > 0
end

local function arrive(hash_key, ready_key, priority_key, priority, id, arrival)
  if priority == 0 then
    redis.call('LPUSH', ready_key, id)
  else
    add_ordered(priority_key, priority, arrival, id)
  end
  redis.call('HSET', hash_key, '_arrival', arrival)
end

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
`,
  scheduleJob: `

local time = redis.call('TIME')
local now_ms = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)



local function next_arrival(seq_key)
  local next = redis.call('INCRBY', seq_key, 1)
  if next < 9007199254740992 then return string.format('%019d', next) end
  local seq = redis.call('GET', seq_key)
  return string.rep('0', 19 - #seq) .. seq
end

local function ordered_member(arrival, id)
  return arrival .. ':' .. id
end


local function require_type(key, expected)
  local actual = redis.call('TYPE', key).ok
  if actual ~= 'none' and actual ~= expected then
    error('WRONGTYPE ' .. key .. ' must be a ' .. expected)
  end
end

local function job_priority(value)
  local priority = tonumber(value) or 0
  if priority ~= priority then return 0 end
  return priority
end

local function add_ordered(priority_key, priority, arrival, id)
  redis.call('ZADD', priority_key, string.format('%.17g', -priority), ordered_member(arrival, id))
end

local function leave_ready(queue_prefix, id, arrival)
  return redis.call('ZREM', queue_prefix .. ':priority', ordered_member(arrival, id)) > 0
    or redis.call('LREM', queue_prefix .. ':ready', 0, id) > 0
end

local function arrive(hash_key, ready_key, priority_key, priority, id, arrival)
  if priority == 0 then
    redis.call('LPUSH', ready_key, id)
  else
    add_ordered(priority_key, priority, arrival, id)
  end
  redis.call('HSET', hash_key, '_arrival', arrival)
end

if redis.call('HLEN', KEYS[1]) > 0 then return 0 end
if ARGV[3] ~= '' then redis.call('SADD', KEYS[4], ARGV[3]) end
if ARGV[4] ~= '' and tonumber(ARGV[1]) <= now_ms then
  require_type(KEYS[6], 'list')
  require_type(KEYS[7], 'zset')
  local arrival = next_arrival(KEYS[5])
  redis.call('HSET', KEYS[1], unpack(ARGV, 5))
  arrive(KEYS[1], KEYS[6], KEYS[7], job_priority(ARGV[4]), ARGV[2], arrival)
  return 1
end
local member = ordered_member(next_arrival(KEYS[3]), ARGV[2])
redis.call('ZADD', KEYS[2], ARGV[1], member)
redis.call('HSET', KEYS[1], 'run_at', ARGV[1], '_scheduled_member', member, unpack(ARGV, 5))
return 1
`,
  updateJob: `


local function next_arrival(seq_key)
  local next = redis.call('INCRBY', seq_key, 1)
  if next < 9007199254740992 then return string.format('%019d', next) end
  local seq = redis.call('GET', seq_key)
  return string.rep('0', 19 - #seq) .. seq
end

local function ordered_member(arrival, id)
  return arrival .. ':' .. id
end


local function require_type(key, expected)
  local actual = redis.call('TYPE', key).ok
  if actual ~= 'none' and actual ~= expected then
    error('WRONGTYPE ' .. key .. ' must be a ' .. expected)
  end
end

local function job_priority(value)
  local priority = tonumber(value) or 0
  if priority ~= priority then return 0 end
  return priority
end

local function add_ordered(priority_key, priority, arrival, id)
  redis.call('ZADD', priority_key, string.format('%.17g', -priority), ordered_member(arrival, id))
end

local function leave_ready(queue_prefix, id, arrival)
  return redis.call('ZREM', queue_prefix .. ':priority', ordered_member(arrival, id)) > 0
    or redis.call('LREM', queue_prefix .. ':ready', 0, id) > 0
end

local function arrive(hash_key, ready_key, priority_key, priority, id, arrival)
  if priority == 0 then
    redis.call('LPUSH', ready_key, id)
  else
    add_ordered(priority_key, priority, arrival, id)
  end
  redis.call('HSET', hash_key, '_arrival', arrival)
end

local job = redis.call('HMGET', KEYS[1], 'status', 'completion_token', 'queue', '_arrival', '_scheduled_member')
if not job[1] or (ARGV[2] ~= '' and (job[1] ~= 'active' or job[2] ~= ARGV[2])) then return 0 end
if ARGV[3] ~= '' and job[3] and job[4] and not job[5] and (job[1] == 'pending' or job[1] == 'scheduled') then
  local queue_prefix = KEYS[2] .. job[3]
  require_type(queue_prefix .. ':ready', 'list')
  require_type(queue_prefix .. ':priority', 'zset')
  if leave_ready(queue_prefix, ARGV[1], job[4]) then
    add_ordered(queue_prefix .. ':priority', job_priority(ARGV[3]), job[4], ARGV[1])
  end
end
redis.call('HSET', KEYS[1], unpack(ARGV, 4))
return 1
`,
}
