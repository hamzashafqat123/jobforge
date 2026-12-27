-- A worker that is shutting down returns an unfinished job. It keeps its place in the queue
-- and nothing is counted against it.
local id, fence = ARGV[1], ARGV[2]
local verdict = ownership(id, fence)
if verdict ~= 'ok' then return verdict end
redis.call('ZREM', key('leased'), id)
redis.call('HSET', job_key(id), 'settled', fence)
push_ready(id)
note(id, 'handed back', fence)
return 'ok'
