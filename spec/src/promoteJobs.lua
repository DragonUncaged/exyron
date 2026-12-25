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
return ids
