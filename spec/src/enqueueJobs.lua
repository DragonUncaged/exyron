--- Store a chunk of jobs and append them to the ready indexes. The first jobs of a queue also
--- put the queue's name, which is one of the fields of each job, in the set of queue names. A
--- dead record stored under the ID of one of the jobs leaves the dead set of its queue.
--- KEYS: job hash prefix, arrival counter, ready list, priority sorted set, scheduled sorted set,
--- set of queue names, key prefix
--- ARGV: hash field count and names, then repeated job ID, priority and hash values

-- @include ready
-- @include replaced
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
