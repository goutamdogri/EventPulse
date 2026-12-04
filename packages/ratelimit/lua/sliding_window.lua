-- Sliding window counter (S5-F2). Two adjacent fixed windows, the previous one weighted by how much of it still
-- overlaps the sliding window:  estimate = prev x (window - elapsed) / window + cur.
--
-- KEYS[1]  key PREFIX rl:sw:{tenant}; :<idx> and :<idx - 1> are appended here (same hash-tag slot)
-- ARGV[1]  limit per window, ARGV[2] window ms, ARGV[3] cost, ARGV[4] now ms (test variant only)
--
-- Everything is multiplied by `window` so the comparison is integer:  prev x (window - elapsed) + (cur + cost) x
-- window <= limit x window.  retry_ms is exact (closed form): the first ms at which this request would be allowed if
-- nothing else happened, possibly in the next window.
-- Returns { allowed, remaining, retry_ms (-1 when cost > limit), reset_ms (current window end) }.
local limit = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])
if not limit or limit < 1 or not window or window < 1 or not cost or cost < 1 then
  return redis.error_reply('ERR ep_sliding_window: limit, window and cost must be >= 1')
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
local elapsed = now - idx * window
local cur_key = KEYS[1] .. ':' .. string.format('%d', idx)
local v = redis.call('MGET', cur_key, KEYS[1] .. ':' .. string.format('%d', idx - 1))
local cur = tonumber(v[1] or '0')
local prev = tonumber(v[2] or '0')
local used = prev * (window - elapsed) + cur * window -- x window
local reset = window - elapsed
local function remaining(u) return math.max(0, math.floor((limit * window - u) / window)) end

if cost > limit then return { 0, remaining(used), -1, reset } end
if used + cost * window <= limit * window then
  cur = redis.call('INCRBY', cur_key, cost)
  redis.call('PEXPIRE', cur_key, ttl)
  return { 1, remaining(used + cost * window), 0, reset }
end

-- Denied. Still in this window?  prev x (window - elapsed - d) <= limit x window - (cur + cost) x window
local r = (limit - cur - cost) * window
local retry = -1
if r >= 0 and prev > 0 then
  local d = window - elapsed - math.floor(r / prev)
  if d < window - elapsed then retry = d end
end
if retry < 0 then
  -- Next window: prev' = cur, cur' = 0  ->  cur x (window - e) <= (limit - cost) x window
  local r2 = (limit - cost) * window
  local e = 0
  if cur * window > r2 then e = window - math.floor(r2 / cur) end
  retry = window - elapsed + e
end
return { 0, remaining(used), retry, reset }
