package redis

import goredis "github.com/redis/go-redis/v9"

// recentCalls is how many ids of counted calls a key keeps (in the script).
const recentCalls = 4

// gcraScript is gcra.Decide in Lua, on the server's clock. Times are integer
// microseconds; doubles hold them exactly below 2^53 µs, which
// ratelimit.MaxSpan keeps them under. string.format("%.0f") keeps large
// integers out of Lua's exponent notation.
//
// KEYS[1]: the key. ARGV: interval, burst, n, call id ("" for Peek: count
// nothing), recentCalls. The key holds "<tat>:<id>,<id>,…": the ids of the last
// recentCalls counted calls, newest first. A call whose id is among them is a
// retry of a call already counted — go-redis resends a command when the
// connection breaks before the reply — and is answered "allowed" with the
// current state instead of being counted twice. Other calls counted in
// between (up to recentCalls - 1) do not hide it.
//
// Reply: {allowed, remaining, retry after, reset after}.
//
//nolint:gochecknoglobals // immutable; go-redis caches the SHA
var gcraScript = goredis.NewScript(`
local interval = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local n = tonumber(ARGV[3])
local id = ARGV[4]
local keep = tonumber(ARGV[5])

local t = redis.call("TIME")
local now = tonumber(t[1]) * 1000000 + tonumber(t[2])
local offset = interval * burst

local tat = now
local ids = ""
local stored = redis.call("GET", KEYS[1])
if stored then
  local sep = string.find(stored, ":", 1, true)
  local stored_tat = tonumber(string.sub(stored, 1, (sep or 0) - 1))
  if sep then
    ids = string.sub(stored, sep + 1)
  end
  if id ~= "" and string.find("," .. ids .. ",", "," .. id .. ",", 1, true) then
    return {1, math.max(0, math.floor((now - (stored_tat - offset)) / interval)), 0, math.max(0, stored_tat - now)}
  end
  tat = math.max(stored_tat, now)
end

local new_tat = tat + interval * n
local diff = now - (new_tat - offset)

if diff < 0 then
  return {0, math.max(0, math.floor((now - (tat - offset)) / interval)), -diff, tat - now}
end

if id ~= "" then
  local kept, count = id, 1
  for prev in string.gmatch(ids, "[^,]+") do
    if count >= keep then
      break
    end
    kept, count = kept .. "," .. prev, count + 1
  end

  local ttl = math.max(1, math.ceil((new_tat - now) / 1000))
  redis.call("SET", KEYS[1], string.format("%.0f:%s", new_tat, kept), "PX", ttl)
end

return {1, math.floor(diff / interval), 0, new_tat - now}
`)
