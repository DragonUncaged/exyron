--- Acknowledge a job and claim the next one in the same call.
--- KEYS: job hash, key prefix, ready list, fetch queue active set, job hash prefix,
--- priority sorted set, paused queues set
--- ARGV: completion token, completed_at, job ID, optional result JSON, fetch queue

-- @include ack
-- @include activation-data
local queue, refusal = ack_queue(KEYS[1], ARGV[1])
if not queue then return {refusal} end

local ready_key, active_key, hash_prefix, priority_key = KEYS[3], KEYS[4], KEYS[5], KEYS[6]
local id, member, data
if redis.call('SISMEMBER', KEYS[7], ARGV[5]) == 0 then
  local ordered = redis.call('ZRANGE', priority_key, 0, 0, 'WITHSCORES')
  if not ordered[1] then
    while true do
      id = redis.call('RPOP', ready_key)
      if not id then break end
      data = redis.pcall('HGETALL', hash_prefix .. id)
      if data.err then
        redis.call('RPUSH', ready_key, id)
        return data
      end
      if #data > 0 then break end
    end
  else
    -- @include hash
    -- @include member-id
    while true do
      member = ordered[1]
      local score = tonumber(ordered[2])
      local tail
      if not member or score >= 0 then tail = redis.call('LINDEX', ready_key, -1) end
      if tail then
        local ready_data = redis.call('HGETALL', hash_prefix .. tail)
        local arrival = hash_field(ready_data, '_arrival')
        if score ~= 0 or not arrival or arrival < string.sub(member, 1, 19) then
          id, data, member = tail, ready_data, nil
          redis.call('RPOP', ready_key)
          if #data > 0 then break end
        end
      end
      if member then
        id = member_id(member)
        data = redis.call('HGETALL', hash_prefix .. id)
        if hash_field(data, 'id') then break end
        redis.call('ZREM', priority_key, member)
        ordered = redis.call('ZRANGE', priority_key, 0, 0, 'WITHSCORES')
      elseif not tail then
        id = nil
        break
      end
    end
  end
end

local time = redis.call('TIME')
local queue_prefix = KEYS[2] .. queue
local same_claim = id and id == ARGV[3] and queue == ARGV[5]
if id then
  local now_ms = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
  local lease = redis.pcall('ZADD', active_key, now_ms, id)
  if type(lease) == 'table' then
    if not member then redis.call('RPUSH', ready_key, id) end
    return lease
  end
end

local ok, result = pcall(acknowledge, KEYS[1], queue_prefix, ARGV[3], ARGV[2], ARGV[4] or '', time[1], same_claim)
if not ok or type(result) == 'table' then
  if id then
    if not same_claim then redis.call('ZREM', active_key, id) end
    if not member then redis.call('RPUSH', ready_key, id) end
  end
  if not ok then
    -- @include still-held
    return redis.error_reply(result)
  end
  return result
end
if not id then return {1} end

local token = id .. ':' .. time[1] .. time[2]
redis.call('HSET', hash_prefix .. id, 'status', 'active', 'started_at', ARGV[2], 'completion_token', token)
if member then redis.call('ZREM', priority_key, member) end
return {1, id, token, activation_data(data, ARGV[2], token)}
