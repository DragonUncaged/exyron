
-- @include ready
local function put_back(hash_key, id, priority_key, seq_key, attempts)
  local job = redis.call('HMGET', hash_key, 'priority', '_arrival', 'status')
  if not job[3] then return false end
  local arrival = job[2] or next_arrival(seq_key)
  if attempts and attempts ~= '0' then
    require_type(priority_key, 'zset')
    redis.call('HINCRBY', hash_key, 'attempt', attempts)
  end
  add_ordered(priority_key, job_priority(job[1]), arrival, id)
  redis.call('HSET', hash_key, 'status', 'pending', 'started_at', '', 'completion_token', '', '_arrival', arrival)
  return true
end
