--- Return jobs still held under the supplied completion tokens.
--- KEYS: active sorted set, priority sorted set, hash prefix, arrival counter
--- ARGV: attempts used up (0 or 1), then repeated pairs of job id and completion token

local returned = {}
-- @include put-back
for i = 2, #ARGV, 2 do
  local id = ARGV[i]
  local hash_key = KEYS[3] .. id
  local held = redis.call('HMGET', hash_key, 'status', 'completion_token')
  if held[1] == 'active' and held[2] == ARGV[i + 1] then
    require_type(KEYS[1], 'zset')
    put_back(hash_key, id, KEYS[2], KEYS[4], ARGV[1])
    redis.call('ZREM', KEYS[1], id)
    table.insert(returned, id)
  end
end
return returned
