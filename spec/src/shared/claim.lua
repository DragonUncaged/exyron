
-- @include activate
-- @include member-id
local function remove_ready(ready_key, priority_key, member, cursor)
  if member then
    redis.call('ZREM', priority_key, member)
    cursor.ordered = nil
  else
    redis.call('RPOP', ready_key)
    if cursor.ready then cursor.ready[#cursor.ready] = nil end
  end
end

local function peek_next(ready_key, priority_key, hash_prefix, cursor, limit)
  while true do
    if not cursor.ordered then cursor.ordered = redis.call('ZRANGE', priority_key, 0, 0, 'WITHSCORES') end
    local member = cursor.ordered[1]
    local score = tonumber(cursor.ordered[2])
    local ready_id, data
    if not member and (cursor.ready or limit > 1) then
      if not cursor.ready or #cursor.ready == 0 then
        cursor.ready = redis.call('LRANGE', ready_key, -limit, -1)
      end
      ready_id = cursor.ready[#cursor.ready]
    elseif not member or score >= 0 then
      ready_id = redis.call('LINDEX', ready_key, -1)
    end
    if ready_id and score == 0 then
      data = redis.call('HGETALL', hash_prefix .. ready_id)
      local arrival = hash_field(data, '_arrival')
      if arrival and arrival >= string.sub(member, 1, 19) then ready_id, data = nil, nil end
    end
    local id = ready_id or (member and member_id(member))
    if not id then return nil end
    if ready_id then member = nil end

    data = data or redis.call('HGETALL', hash_prefix .. id)
    if hash_field(data, 'id') then return id, member, data end
    remove_ready(ready_key, priority_key, member, cursor)
  end
end

local function claim_ready(ready_key, priority_key, active_key, hash_prefix, started_at, id, member, data, cursor)
  local job = activate(active_key, hash_prefix .. id, id, started_at, id .. ':' .. time[1] .. time[2], data)
  remove_ready(ready_key, priority_key, member, cursor)
  return job
end
