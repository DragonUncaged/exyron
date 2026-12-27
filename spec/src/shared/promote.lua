
-- @include now
-- @include ready
-- @include member-id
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
