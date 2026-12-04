-- Sliding log (S5-F2): exact, memory heavy (one sorted-set member per admitted unit). The reference the other
-- algorithms are measured against (tests, experiment R1); not meant for production traffic.
--
-- KEYS[1]  sorted set rl:sl:{tenant}: score = admission time ms, member = <now>:<seq>
-- KEYS[2]  member sequence rl:sl:{tenant}:seq
-- ARGV[1]  limit per window, ARGV[2] window ms, ARGV[3] cost, ARGV[4] now ms (test variant only)
--
-- An entry admitted at s counts while now - window < s, i.e. until now = s + window.
-- Returns { allowed, remaining, retry_ms (-1 when cost > limit), reset_ms (until the oldest entry leaves) }.
local limit = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])
if not limit or limit < 1 or not window or window < 1 or not cost or cost < 1 then
  return redis.error_reply('ERR ep_sliding_log: limit, window and cost must be >= 1')
end
local now
--@TEST if ARGV[4] and ARGV[4] ~= '' then now = tonumber(ARGV[4]) end
if not now then
  local t = redis.call('TIME')
  now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end
local ttl = window * 2
--@TEST ttl = ttl + 3600000

redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - window)
local count = redis.call('ZCARD', KEYS[1])
local function reset_ms()
  local o = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
  if o[2] then return tonumber(o[2]) + window - now end
  return 0
end
if cost > limit then return { 0, math.max(0, limit - count), -1, reset_ms() } end
if count + cost > limit then
  local i = count + cost - limit - 1
  local e = redis.call('ZRANGE', KEYS[1], i, i, 'WITHSCORES')
  return { 0, math.max(0, limit - count), tonumber(e[2]) + window - now, reset_ms() }
end
local seq = redis.call('INCRBY', KEYS[2], cost)
local prefix = string.format('%d', now) .. ':'
for k = 1, cost do
  redis.call('ZADD', KEYS[1], now, prefix .. string.format('%d', seq - cost + k))
end
redis.call('PEXPIRE', KEYS[1], ttl)
redis.call('PEXPIRE', KEYS[2], ttl)
return { 1, limit - count - cost, 0, reset_ms() }
