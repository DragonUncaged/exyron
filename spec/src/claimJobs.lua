--- Claim up to the requested number of jobs in priority and arrival order.
--- KEYS: ready list, active sorted set, job hash prefix, priority sorted set, paused queues set
--- ARGV: count, started_at, queue name
--- Returns: array of [id, token, jsonEncodedHashData, ...] triplets

if redis.call('SISMEMBER', KEYS[5], ARGV[3]) == 1 then return {} end
-- @include claim
local results, cursor = {}, {}
local count = math.floor(tonumber(ARGV[1]))
for i = 1, count do
  local id, member, data = peek_next(KEYS[1], KEYS[4], KEYS[3], cursor, count - i + 1)
  if not id then break end
  local job = claim_ready(KEYS[1], KEYS[4], KEYS[2], KEYS[3], ARGV[2], id, member, data, cursor)
  for _, value in ipairs(job) do table.insert(results, value) end
end
return results
