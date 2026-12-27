-- Idempotency, step one: is there a stored result for this key? If not, the caller may go
-- ahead only if it still holds the job.
local id, fence, name = ARGV[1], ARGV[2], ARGV[3]
local stored = redis.call('GET', key('result/' .. name))
if stored then return {'hit', stored} end
if ownership(id, fence) ~= 'ok' then return {'stale'} end
return {'miss'}
