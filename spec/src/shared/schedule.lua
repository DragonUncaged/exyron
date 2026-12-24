--- With `replacing`, returns the dead set the caller takes the job out of once it has
--- stored the new record.

-- @include replaced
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
