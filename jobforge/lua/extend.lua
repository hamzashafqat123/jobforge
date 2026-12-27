-- Renew a lease. Refused once the job has been given to anybody else.
-- ARGV[4] = 1 records that the handler is about to start; see reap.lua for why that matters.
local id, fence, lease_ms, starting = ARGV[1], ARGV[2], tonumber(ARGV[3]), ARGV[4]
if ownership(id, fence) ~= 'ok' then return 'stale' end
redis.call('ZADD', key('leased'), int(now_ms() + lease_ms), id)
if starting == '1' then redis.call('HSET', job_key(id), 'started', 1) end
return 'ok'
