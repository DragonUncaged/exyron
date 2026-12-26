--- Confirm that the caller still holds its jobs, so that recovery leaves them alone
--- KEYS[1] = active sorted set key, KEYS[2] = hash prefix
--- ARGV = job id, completion token, repeated
--- Returns: array of the job IDs the caller no longer holds

local lost = {}
-- @include now
for i = 1, #ARGV, 2 do
  local held = redis.call('HMGET', KEYS[2] .. ARGV[i], 'status', 'completion_token')
  if held[1] == 'active' and held[2] == ARGV[i + 1] then
    redis.call('ZADD', KEYS[1], now_ms, ARGV[i])
  else
    table.insert(lost, ARGV[i])
  end
end
return lost
