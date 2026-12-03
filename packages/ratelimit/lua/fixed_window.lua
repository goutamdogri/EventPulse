-- Fixed window counter (S5-F2). One counter per window: rl:fw:{tenant}:<floor(now / window)>.
--
-- KEYS[1]  key PREFIX rl:fw:{tenant}; the window index is appended here (the hash tag keeps it on the prefix's slot)
-- ARGV[1]  limit per window (integer >= 1)
-- ARGV[2]  window in ms (integer >= 1)
-- ARGV[3]  cost (integer >= 1)
-- ARGV[4]  now in ms (test variant only)
--
-- A denied request does not count (the counter is read first, incremented only when allowed). Allows up to 2 x limit
-- within less than one window across a boundary: the known weakness, reproduced by the boundary test.
-- Returns { allowed, remaining, retry_ms (window end; -1 when cost > limit), reset_ms (window end) }.
local limit = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])
if not limit or limit < 1 or not window or window < 1 or not cost or cost < 1 then
  return redis.error_reply('ERR ep_fixed_window: limit, window and cost must be >= 1')
end
local now
--@TEST if ARGV[4] and ARGV[4] ~= '' then now = tonumber(ARGV[4]) end
if not now then
  local t = redis.call('TIME')
  now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end
local ttl = window * 2
--@TEST ttl = ttl + 3600000

local idx = math.floor(now / window)
local key = KEYS[1] .. ':' .. string.format('%d', idx)
local reset = (idx + 1) * window - now
local count = tonumber(redis.call('GET', key) or '0')
if cost > limit then return { 0, math.max(0, limit - count), -1, reset } end
if count + cost > limit then return { 0, math.max(0, limit - count), reset, reset } end
count = redis.call('INCRBY', key, cost)
if count == cost then redis.call('PEXPIRE', key, ttl) end
return { 1, limit - count, 0, reset }
