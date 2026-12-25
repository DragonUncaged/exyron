--- Store one new job and append it to the ready queue. The first job of a queue also puts the
--- queue's name, which is one of the job's fields, in the set of queue names.
--- KEYS: job hash, arrival counter, ready list, priority sorted set, set of queue names
--- ARGV: job ID, priority, then hash field/value pairs
--- Returns: 1, or 0 if the ID is taken

-- @include ready
-- @include first-arrival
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
