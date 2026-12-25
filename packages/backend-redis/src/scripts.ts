// Made by spec/build.mjs from spec/src. Do not edit it here: edit the source and run `pnpm spec`.
export const SCRIPTS = {
  ackAndClaim: `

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


local function activation_data(data, started_at, token)
  local size = #data
  data[size + 1], data[size + 2] = 'status', 'active'
  data[size + 3], data[size + 4] = 'started_at', started_at
  data[size + 5], data[size + 6] = 'completion_token', token
  return cjson.encode(data)
end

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

local queue = ack_queue(KEYS[1], ARGV[1])
if not queue then return 0 end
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


local FIRST_ARRIVAL = '0000000000000000001'


local function replaced_dead_key(prefix, previous)
  if previous[2] == 'dead' and previous[4] then return prefix .. previous[4] .. ':dead' end
end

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


local function replaced_dead_key(prefix, previous)
  if previous[2] == 'dead' and previous[4] then return prefix .. previous[4] .. ':dead' end
end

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
`,
  nackJob: `
local hash_key = KEYS[1]
local prefix = KEYS[2]
local job_id = ARGV[1]
local mode = ARGV[2]
local error_json = ARGV[3]
local delay_ms = tonumber(ARGV[4])
local now_ms = tonumber(ARGV[5])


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



local function replaced_dead_key(prefix, previous)
  if previous[2] == 'dead' and previous[4] then return prefix .. previous[4] .. ':dead' end
end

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
`,
  promoteJobs: `
local scheduled_key = KEYS[1]
local hash_prefix = KEYS[2]
local prefix = KEYS[3]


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


local function member_id(member)
  return string.sub(member, 21)
end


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



local function replaced_dead_key(prefix, previous)
  if previous[2] == 'dead' and previous[4] then return prefix .. previous[4] .. ':dead' end
end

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

if ARGV[3] ~= '' then redis.call('SADD', KEYS[5], ARGV[3]) end
local dead_key = schedule(KEYS[1], KEYS[2], KEYS[3], KEYS[4], ARGV[1], ARGV[2], true)
redis.call('HSET', KEYS[1], 'run_at', ARGV[1], unpack(ARGV, 4))
if dead_key then redis.call('ZREM', dead_key, ARGV[2]) end
return 1
`,
  updateHeldJob: `
local held = redis.call('HMGET', KEYS[1], 'status', 'completion_token')
if held[1] == 'active' and held[2] == ARGV[1] then
  redis.call('HSET', KEYS[1], unpack(ARGV, 2))
end
`,
}
