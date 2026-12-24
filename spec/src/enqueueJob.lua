--- Store one job and append it to the ready queue. The first job of a queue also puts the
--- queue's name, which is one of the job's fields, in the set of queue names. A dead record
--- stored under the same ID leaves the dead set of its queue.
--- KEYS: job hash, arrival counter, ready list, priority sorted set, scheduled sorted set,
--- set of queue names, key prefix
--- ARGV: job ID, priority, then hash field/value pairs

-- @include ready
-- @include first-arrival
-- @include replaced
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
