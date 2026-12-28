local key = KEYS[1]
local min_cost = math.max(0, tonumber(ARGV[1]) or 0)
local requested_batch = math.max(min_cost, tonumber(ARGV[2]) or 0)
local capacity = math.max(0, tonumber(ARGV[3]) or 0)
local refill_rate = math.max(0, tonumber(ARGV[4]) or 0)
local now = tonumber(ARGV[5]) or 0
local ttl_seconds = tonumber(ARGV[6]) or 60

if now <= 0 then
    local t = redis.call("TIME")
    now = tonumber(t[1]) + (tonumber(t[2]) / 1000000)
end

local data = redis.call("HMGET", key, "tokens", "last_updated")
local tokens = tonumber(data[1])
local last_updated = tonumber(data[2])

if tokens == nil then
    tokens = capacity
    last_updated = now
else
    local elapsed = math.max(0, now - last_updated)
    tokens = math.min(capacity, tokens + elapsed * refill_rate)
    last_updated = now
end

if tokens < min_cost then
    local needed = min_cost - tokens
    local reset_after_ms = 0
    if refill_rate > 0 and needed > 0 then
        reset_after_ms = math.ceil((needed / refill_rate) * 1000)
    end
    redis.call("HSET", key, "tokens", tokens, "last_updated", last_updated)
    redis.call("EXPIRE", key, ttl_seconds)
    return { 0, math.floor(tokens), reset_after_ms }
end

local granted = 0
if tokens >= requested_batch then
    granted = requested_batch
    tokens = tokens - requested_batch
else
    granted = math.floor(tokens)
    tokens = tokens - granted
end

redis.call("HSET", key, "tokens", tokens, "last_updated", last_updated)
redis.call("EXPIRE", key, ttl_seconds)

return { granted, math.floor(tokens), 0 }
