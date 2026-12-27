-- Give a dead job a fresh start: retry and crash counts go back to zero.
local id = ARGV[1]
if not redis.call('ZSCORE', key('dead'), id) then return 'not_dead' end
local unique = redis.call('HGET', job_key(id), 'unique')
if unique and unique ~= '' then
  if unique_owner(unique) then return 'conflict' end
  redis.call('SET', key('unique/' .. unique), id)
end
redis.call('ZREM', key('dead'), id)
redis.call('HSET', job_key(id), 'failures', 0, 'crashes', 0, 'seq', next_seq())
redis.call('HDEL', job_key(id), 'finished_at')
push_ready(id)
note(id, 'replayed')
return 'ok'
