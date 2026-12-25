
-- @include now
-- @include hash
-- @include activation-data
local function activate(active_key, hash_key, id, started_at, token, data)
  if #data == 0 then return nil end

  local result = activation_data(data, started_at, token)
  redis.call('ZADD', active_key, now_ms, id)
  redis.call('HSET', hash_key, 'status', 'active', 'started_at', started_at, 'completion_token', token)
  return {id, token, result}
end
