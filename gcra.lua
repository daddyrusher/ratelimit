-- The same calculation as gcra in gcra.go: whole ticks of 125ns, one number per
-- key. The time comes from Redis, so clocks of the replicas do not matter.
local interval, burst, cost = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3])
local capacity = burst * interval

local time = redis.call('TIME')
-- Counted from 2026-01-01: Lua numbers hold integers only up to 2^53.
local now = (time[1] - 1767225600) * 8000000 + time[2] * 8

local stored = tonumber(redis.call('GET', KEYS[1]) or '0')
local tat = math.min(math.max(stored, now), now + capacity)

local function save(value)
  redis.call('SET', KEYS[1], string.format('%.0f', value), 'PX', math.ceil((value - now) / 8000))
end

local next = tat + cost * interval
local wait = next - capacity - now
if wait > 0 then
  if stored > tat then save(tat) end
  return {0, math.floor((now + capacity - tat) / interval), wait, tat - now}
end
save(next)
return {1, math.floor((now + capacity - next) / interval), 0, next - now}
