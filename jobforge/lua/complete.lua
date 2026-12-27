-- The handler succeeded. Only the current holder of the job may say so.
local id, fence, keep = ARGV[1], ARGV[2], tonumber(ARGV[3])
local verdict = ownership(id, fence)
if verdict == 'stale' then count('fenced_off'); note(id, 'fenced off', fence, 'late completion refused') end
if verdict ~= 'ok' then return verdict end

local now = now_ms()
redis.call('ZREM', key('leased'), id)
redis.call('HSET', job_key(id), 'state', 'completed', 'settled', fence, 'finished_at', int(now))
redis.call('ZADD', key('done'), int(now), id)
release_unique(id)
count('completed')
note(id, 'completed', fence)

local bucket = key('rate/' .. int(math.floor(now / 5000)))
redis.call('INCR', bucket)
redis.call('PEXPIRE', bucket, 600000)

-- Trim history. The index entry and the job hash go together, or the hash would leak.
local excess = math.min(redis.call('ZCARD', key('done')) - keep, 100)
if excess > 0 then
  for _, old in ipairs(redis.call('ZRANGE', key('done'), 0, excess - 1)) do
    redis.call('ZREM', key('done'), old)
    redis.call('DEL', job_key(old))
  end
end
return 'ok'
