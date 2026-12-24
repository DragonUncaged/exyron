--- Poll scheduled: move due jobs behind the waiting jobs of their priority, in due-time order
--- KEYS: scheduled sorted set, hash prefix, key prefix
--- ARGV: current timestamp (ms), limit

local scheduled_key = KEYS[1]
local hash_prefix = KEYS[2]
local prefix = KEYS[3]
-- @include ready
-- @include member-id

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
