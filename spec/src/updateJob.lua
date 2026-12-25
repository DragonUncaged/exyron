--- Update a job: with a completion token only while the caller holds the job under it, and
--- without one in any state. A waiting job whose priority changes moves to its new place.
--- KEYS: job hash, key prefix
--- ARGV: job ID, completion token or empty, new priority or empty, then field/value pairs
--- Returns: 1, or 0 without a change if there is no such job or the caller does not hold it

-- @include ready
local job = redis.call('HMGET', KEYS[1], 'status', 'completion_token', 'queue', '_arrival', '_scheduled_member')
if not job[1] or (ARGV[2] ~= '' and (job[1] ~= 'active' or job[2] ~= ARGV[2])) then return 0 end
if ARGV[3] ~= '' and job[3] and job[4] and not job[5] and (job[1] == 'pending' or job[1] == 'scheduled') then
  local queue_prefix = KEYS[2] .. job[3]
  require_type(queue_prefix .. ':ready', 'list')
  require_type(queue_prefix .. ':priority', 'zset')
  if leave_ready(queue_prefix, ARGV[1], job[4]) then
    add_ordered(queue_prefix .. ':priority', job_priority(ARGV[3]), job[4], ARGV[1])
  end
end
redis.call('HSET', KEYS[1], unpack(ARGV, 4))
return 1
