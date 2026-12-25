--- Runs only when an acknowledgement stopped part-way. The job has left the active set but is
--- still recorded as running, so it gets its lease back.

if redis.call('HGET', KEYS[1], 'status') == 'active' then
  redis.call('ZADD', queue_prefix .. ':active', 'NX', tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000), ARGV[3])
end
