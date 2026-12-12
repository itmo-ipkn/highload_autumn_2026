local key = KEYS[1]
local request_count = redis.call('INCR', key)

if request_count == 1 then
    redis.call('EXPIRE', key, 1)
end

return request_count
