-- KEYS[1] = client key, ARGV = request limit and window in seconds.
local limit = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
if not limit or limit < 1 or limit % 1 ~= 0
    or not window or window < 1 or window % 1 ~= 0 then
    return redis.error_reply("limit and window must be positive integers")
end

local count = redis.call("INCR", KEYS[1])
if count == 1 then
    redis.call("EXPIRE", KEYS[1], window)
end

return count <= limit and 1 or 0
