--- The dead set that lists a record about to be replaced, if that record is dead.
--- `previous` is its `_arrival`, `status`, `_scheduled_member` and `queue`.

local function replaced_dead_key(prefix, previous)
  if previous[2] == 'dead' and previous[4] then return prefix .. previous[4] .. ':dead' end
end
