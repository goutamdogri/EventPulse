-- Token lease (S5-F2, step 3b): take a BLOCK of tokens from the shared token bucket for one node to spend locally.
-- Same bucket, same key and same integer math as token_bucket.lua, so direct and lease limiters can share a bucket.
--
-- KEYS[1]  bucket hash rl:tb:{tenant} (t = micro-tokens, ts = ms)
-- ARGV[1]  rate in milli-tokens per second, ARGV[2] burst
-- ARGV[3]  want: tokens to lease (>= 1, <= burst)
-- ARGV[4]  need: tokens the waiting request still lacks (1 <= need <= want)
-- ARGV[5]  now in ms (test variant only)
--
-- granted = min(want, whole tokens available): a partial grant is still handed out (the node keeps it for later).
-- Returns { granted, remaining whole tokens in the bucket, retry_ms (0 when granted >= need; else ms until the
-- bucket holds the rest of `need`), reset_ms (until full), refill_ms (0 when granted = want; else ms until the
-- bucket holds the rest of `want`: when the node should lease again, so a saturated tenant costs one call per
-- lease, not one per token) }.
local rate = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local want = tonumber(ARGV[3])
local need = tonumber(ARGV[4])
if not rate or rate < 1 or not burst or burst < 1 or not want or want < 1 or want > burst or not need or need < 1 or need > want then
  return redis.error_reply('ERR ep_lease: need 1 <= need <= want <= burst and rate >= 1')
end
local now
--@TEST if ARGV[5] and ARGV[5] ~= '' then now = tonumber(ARGV[5]) end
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
if now < ts then now = ts end
local elapsed = now - ts
if elapsed >= fill_ms then
  tokens = cap
else
  tokens = math.min(cap, tokens + elapsed * rate)
end

local granted = math.min(want, math.floor(tokens / U))
tokens = tokens - granted * U
local retry = 0
if granted < need then retry = math.ceil(((need - granted) * U - tokens) / rate) end
local refill = 0
if granted < want then refill = math.ceil(((want - granted) * U - tokens) / rate) end
redis.call('HSET', KEYS[1], 't', string.format('%d', tokens), 'ts', string.format('%d', now))
redis.call('PEXPIRE', KEYS[1], ttl)
return { granted, math.floor(tokens / U), retry, math.ceil((cap - tokens) / rate), refill }
