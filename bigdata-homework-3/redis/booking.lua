if redis.call('GET', KEYS[1]) ~= ARGV[1] then
    return 'lost_lock'
end
if redis.call('SET', KEYS[2], ARGV[2], 'NX', 'EX', 3600) then
    return 'booked'
end
return 'already_booked'
