-- Idempotency, step two: store the result. The first one wins and is returned to everybody.
-- Not fenced on purpose: if a worker lost its lease after the outside effect happened, the
-- effect still happened, and the next worker needs to know.
local name, value, ttl = ARGV[1], ARGV[2], ARGV[3]
redis.call('SET', key('result/' .. name), value, 'NX', 'PX', ttl)
return redis.call('GET', key('result/' .. name))
