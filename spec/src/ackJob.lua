--- Acknowledge a job and publish completion.
--- KEYS: job hash, key prefix
--- ARGV: completion token, completed_at, job ID, optional result JSON

-- @include ack
local queue, refusal = ack_queue(KEYS[1], ARGV[1])
if not queue then return refusal end
local time = redis.call('TIME')
local queue_prefix = KEYS[2] .. queue
local ok, result = pcall(acknowledge, KEYS[1], queue_prefix, ARGV[3], ARGV[2], ARGV[4] or '', time[1])
if ok then return result end
-- @include still-held
return redis.error_reply(result)
