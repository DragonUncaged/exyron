--- What an idle worker asks for once a second, because its blocking wait cannot see it: move due jobs
--- as promoteJobs does, then tell which of the queues it waits for have a job.
--- KEYS: scheduled sorted set, hash prefix, key prefix, paused queues set
--- ARGV: current timestamp (ms), limit, queue to look up in the paused queues, then the queues waited for
--- Returns: paused flag, number of scheduled entries removed, then the queues that have a job

-- @include promote
--- A job that cannot be moved must not hide the ones that wait
local moved, _, removed = pcall(promote_due, KEYS[1], KEYS[2], KEYS[3], ARGV[1], ARGV[2])
local found = {redis.call('SISMEMBER', KEYS[4], ARGV[3]), moved and removed or 0}
local indexes = {}
for i = 4, #ARGV do
  table.insert(indexes, KEYS[3] .. ARGV[i] .. ':ready')
  table.insert(indexes, KEYS[3] .. ARGV[i] .. ':priority')
end
for first = 1, #indexes, 1000 do
  local last = math.min(first + 999, #indexes)
  if redis.call('EXISTS', unpack(indexes, first, last)) > 0 then
    for i = first, last, 2 do
      if redis.call('EXISTS', indexes[i], indexes[i + 1]) > 0 then
        table.insert(found, ARGV[(i + 7) / 2])
      end
    end
  end
end
return found
