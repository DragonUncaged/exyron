--- Activate a parked blocking claim or return it to the queue.
--- KEYS: active sorted set, job hash prefix, paused queues set, processing list,
--- priority sorted set, arrival counter
--- ARGV: completion token, started_at, job id, queue name

local job_id = ARGV[3]
local processing_key = KEYS[4]
local priority_key = KEYS[5]
local hash_key = KEYS[2] .. job_id
if not redis.call('LPOS', processing_key, job_id) then return nil end

local arrival = redis.call('HGET', hash_key, '_arrival')
if not arrival and redis.call('EXISTS', hash_key) == 0 then
  redis.call('LREM', processing_key, 1, job_id)
  return nil
end

-- @include put-back
-- @include activate
-- @include member-id
if redis.call('SISMEMBER', KEYS[3], ARGV[4]) == 1 then
  put_back(hash_key, job_id, priority_key, KEYS[6])
  redis.call('LREM', processing_key, 1, job_id)
  return nil
end

while true do
  local ordered = redis.call('ZRANGE', priority_key, 0, 0, 'WITHSCORES')
  local member = ordered[1]
  if not member then break end
  local score = tonumber(ordered[2])
  if score > 0 or (score == 0 and (not arrival or member >= ordered_member(arrival, job_id))) then break end

  local first_id = member_id(member)
  local first_hash = KEYS[2] .. first_id
  local data = redis.call('HGETALL', first_hash)
  if hash_field(data, 'id') then
    require_type(KEYS[1], 'zset')
    put_back(hash_key, job_id, priority_key, KEYS[6])
    redis.call('LREM', processing_key, 1, job_id)
    local job = activate(KEYS[1], first_hash, first_id, ARGV[2], first_id .. ':' .. time[1] .. time[2], data)
    redis.call('ZREM', priority_key, member)
    return job
  end
  redis.call('ZREM', priority_key, member)
end

local job = activate(KEYS[1], hash_key, job_id, ARGV[2], ARGV[1], redis.call('HGETALL', hash_key))
redis.call('LREM', processing_key, 1, job_id)
return job
