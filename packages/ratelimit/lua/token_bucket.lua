-- Token bucket (S5-F2). Atomic: one script = one check-and-update. Time comes from Redis TIME, so nodes with skewed
-- clocks agree (Redis >= 5 replicates script effects, so TIME inside a script is allowed).
--
-- KEYS[1]  bucket hash rl:tb:{tenant}   fields: t = tokens in MICRO-tokens (integer), ts = last update (ms)
-- ARGV[1]  rate in milli-tokens per second = tokens per ms in micro-tokens (integer >= 1)
-- ARGV[2]  burst (integer >= 1)
-- ARGV[3]  cost (integer >= 1)
-- ARGV[4]  now in ms: honoured ONLY by the test variant (the lines tagged @TEST are enabled at load time)
--
-- Integer math only (micro-tokens, ms): no float drift, and the TypeScript twin gets bit-identical results.
-- Returns { allowed 0|1, remaining whole tokens, retry_ms (0 when allowed, -1 when cost > burst: never), reset_ms
-- (until full) }.
local rate = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])
if not rate or rate < 1 or not burst or burst < 1 or not cost or cost < 1 then
  return redis.error_reply('ERR ep_token_bucket: rate, burst and cost must be >= 1')
end
local now
--@TEST if ARGV[4] and ARGV[4] ~= '' then now = tonumber(ARGV[4]) end
if not now then
  local t = redis.call('TIME')
  now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end

local U = 1000000
local cap = burst * U
local fill_ms = math.ceil(cap / rate)
local ttl = fill_ms * 2
--@TEST ttl = ttl + 3600000

local d = redis.call('HMGET', KEYS[1], 't', 'ts')
local tokens = tonumber(d[1])
local ts = tonumber(d[2])
if tokens == nil or ts == nil then
  tokens = cap
  ts = now
end
if now < ts then now = ts end -- time went back (failover to a node with an older clock): no refill, never negative
local elapsed = now - ts
if elapsed >= fill_ms then
  tokens = cap
else
  tokens = math.min(cap, tokens + elapsed * rate)
end

if cost > burst then
  return { 0, math.floor(tokens / U), -1, math.ceil((cap - tokens) / rate) }
end
local need = cost * U
local allowed = 0
local retry = 0
if tokens >= need then
  tokens = tokens - need
  allowed = 1
else
  retry = math.ceil((need - tokens) / rate)
end
redis.call('HSET', KEYS[1], 't', string.format('%d', tokens), 'ts', string.format('%d', now))
redis.call('PEXPIRE', KEYS[1], ttl)
return { allowed, math.floor(tokens / U), retry, math.ceil((cap - tokens) / rate) }
