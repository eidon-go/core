package redis

import goredis "github.com/redis/go-redis/v9"

// gcraScript is gcra.Decide in Lua, on the server's clock. Times are integer
// microseconds; doubles hold them exactly (< 2^53). string.format("%.0f")
// keeps large integers out of Lua's exponent notation.
//
// KEYS[1]: the key. ARGV: interval, burst, n, count (1: store an allowed
// request, 0: Peek). Reply: {allowed, remaining, retry after, reset after}.
//
//nolint:gochecknoglobals // immutable; go-redis caches the SHA
var gcraScript = goredis.NewScript(`
local interval = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local n = tonumber(ARGV[3])
local count = ARGV[4] == "1"

local t = redis.call("TIME")
local now = tonumber(t[1]) * 1000000 + tonumber(t[2])

local tat = now
local stored = redis.call("GET", KEYS[1])
if stored then
  tat = math.max(tonumber(stored), now)
end

local new_tat = tat + interval * n
local diff = now - (new_tat - interval * burst)

if diff < 0 then
  return {0, 0, -diff, tat - now}
end

if count then
  local ttl = math.max(1, math.ceil((new_tat - now) / 1000))
  redis.call("SET", KEYS[1], string.format("%.0f", new_tat), "PX", ttl)
end

return {1, math.floor(diff / interval), 0, new_tat - now}
`)
