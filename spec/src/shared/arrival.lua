
local function next_arrival(seq_key)
  local next = redis.call('INCRBY', seq_key, 1)
  if next < 9007199254740992 then return string.format('%019d', next) end
  local seq = redis.call('GET', seq_key)
  return string.rep('0', 19 - #seq) .. seq
end

local function ordered_member(arrival, id)
  return arrival .. ':' .. id
end
