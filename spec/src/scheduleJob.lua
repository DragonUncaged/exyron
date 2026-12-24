--- Store a delayed job and register it for promotion. A queue has no counter that tells its
--- first delayed job apart, so the caller says when the queue's name is to go in the set of
--- queue names. A dead record stored under the same ID leaves the dead set of its queue.
--- KEYS: job hash, scheduled sorted set, scheduled arrival counter, key prefix, set of queue names
--- ARGV: due time (ms), job ID, the queue's name or an empty string once the caller has had
--- it stored, then job hash field/value pairs

-- @include ready
-- @include schedule
if ARGV[3] ~= '' then redis.call('SADD', KEYS[5], ARGV[3]) end
local dead_key = schedule(KEYS[1], KEYS[2], KEYS[3], KEYS[4], ARGV[1], ARGV[2], true)
redis.call('HSET', KEYS[1], 'run_at', ARGV[1], unpack(ARGV, 4))
if dead_key then redis.call('ZREM', dead_key, ARGV[2]) end
return 1
