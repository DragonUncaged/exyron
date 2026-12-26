--- Poll scheduled: move due jobs behind the waiting jobs of their priority, in due-time order
--- KEYS: scheduled sorted set, hash prefix, key prefix
--- ARGV: current timestamp (ms), limit

-- @include promote
return (promote_due(KEYS[1], KEYS[2], KEYS[3], ARGV[1], ARGV[2]))
