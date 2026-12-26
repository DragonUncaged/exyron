--- Store a new delayed job and register it for promotion. A queue has no counter that tells its
--- first delayed job apart, so the caller says when the queue's name is to go in the set of
--- queue names.
--- KEYS: job hash, scheduled sorted set, scheduled arrival counter, set of queue names
--- ARGV: due time (ms), job ID, the queue's name or an empty string once the caller has had
--- it stored, then job hash field/value pairs
--- Returns: 1, or 0 if the ID is taken

-- @include arrival
if redis.call('HLEN', KEYS[1]) > 0 then return 0 end
if ARGV[3] ~= '' then redis.call('SADD', KEYS[4], ARGV[3]) end
local member = ordered_member(next_arrival(KEYS[3]), ARGV[2])
redis.call('ZADD', KEYS[2], ARGV[1], member)
redis.call('HSET', KEYS[1], 'run_at', ARGV[1], '_scheduled_member', member, unpack(ARGV, 4))
return 1
