--- Store a chunk of new jobs and append them to the ready indexes. The first job stored in a queue also
--- puts the queue's name, which is one of the fields of each job, in the set of queue names.
--- KEYS: job hash prefix, arrival counter, ready list, priority sorted set, set of queue names
--- ARGV: hash field count and names, then repeated job ID, priority and hash values
--- Returns: one-based position and message, in turn, of each job that was refused. The message is EXISTS if the
--- ID is taken

-- @include ready
local hash_prefix, seq_key, ready_key, priority_key, queues_key = unpack(KEYS)
local field_count = tonumber(ARGV[1])
local stride = field_count + 2
local count = (#ARGV - field_count - 1) / stride
local fields = {'_arrival', ''}
for j = 1, field_count do fields[2 * j + 1] = ARGV[j + 1] end
require_type(ready_key, 'list')
require_type(priority_key, 'zset')
local unlisted = redis.call('INCRBY', seq_key, count) == count
local last = redis.call('GET', seq_key)
local high = tonumber(string.sub(last, 1, -10)) or 0
local low = tonumber(string.sub(last, -9)) - count
local ready = {}
local ordered = {}
local failures = {}
for i = field_count + 2, #ARGV, stride do
  local id = ARGV[i]
  local key = hash_prefix .. id
  local priority = job_priority(ARGV[i + 1])
  local kind = redis.call('TYPE', key).ok
  local arrival
  low = low + 1
  if low < 0 then
    arrival = string.format('%010d%09d', high - 1, low + 1000000000)
  else
    arrival = string.format('%010d%09d', high, low)
  end

  if kind ~= 'none' then
    table.insert(failures, (i - field_count - 2) / stride + 1)
    table.insert(failures, kind == 'hash' and 'EXISTS' or 'WRONGTYPE ' .. key .. ' must be a hash')
  else
    fields[2] = arrival
    for j = 1, field_count do
      fields[2 * j + 2] = ARGV[i + j + 1]
      if unlisted and ARGV[j + 1] == 'queue' then
        local registration = redis.pcall('SADD', queues_key, ARGV[i + j + 1])
        if type(registration) == 'table' and registration.err then
          redis.call('INCRBY', seq_key, -count)
          return registration
        end
      end
    end
    unlisted = false
    redis.call('HSET', key, unpack(fields))
    if priority == 0 then
      table.insert(ready, id)
    else
      table.insert(ordered, string.format('%.17g', -priority))
      table.insert(ordered, ordered_member(arrival, id))
    end
  end
end
--- Nothing was stored: the next call is the one that lists the queue
if unlisted then redis.call('INCRBY', seq_key, -count) end
if #ready > 0 then redis.call('LPUSH', ready_key, unpack(ready)) end
if #ordered > 0 then redis.call('ZADD', priority_key, unpack(ordered)) end
return failures
