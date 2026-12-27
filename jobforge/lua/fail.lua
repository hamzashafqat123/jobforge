-- The handler raised or timed out: retry later, or give up.
local id, fence, reason, delay, permanent = ARGV[1], ARGV[2], ARGV[3], tonumber(ARGV[4]), ARGV[5]
local verdict = ownership(id, fence)
if verdict == 'stale' then count('fenced_off'); note(id, 'fenced off', fence, 'late failure refused') end
if verdict ~= 'ok' then return verdict end

redis.call('ZREM', key('leased'), id)
redis.call('HSET', job_key(id), 'settled', fence)
count('failed_attempts')
local failures = redis.call('HINCRBY', job_key(id), 'failures', 1)
if permanent == '1' or failures > tonumber(redis.call('HGET', job_key(id), 'max_retries')) then
  bury(id, fence, reason)
else
  redis.call('HSET', job_key(id), 'state', 'retrying', 'error', reason)
  redis.call('ZADD', key('retrying'), int(now_ms() + delay + 1), id)
  note(id, 'retrying', fence, reason)
end
return 'ok'
