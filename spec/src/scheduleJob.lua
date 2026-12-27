--- Store a new job that has a time and register it for promotion, or append it to the ready queue
--- if its time has come and it may start at once. A queue has no counter that tells its first delayed
--- job apart, so the caller says when the queue's name is to go in the set of
--- queue names.
--- KEYS: job hash, scheduled sorted set, scheduled arrival counter, set of queue names, arrival
--- counter of the queue, ready list, priority sorted set
--- ARGV: due time (ms), job ID, the queue's name or an empty string once the caller has had
--- it stored, the priority or an empty string if the job is to wait for a promotion in any case,
--- then job hash field/value pairs
--- Returns: 1, or 0 if the ID is taken

-- @include now
-- @include ready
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
