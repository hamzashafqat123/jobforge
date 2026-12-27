-- Move jobs whose time has come to "ready", oldest due time first, at most ARGV[1] per list.
-- After an outage every overdue job is still here and simply becomes ready, once.
local moved = 0
for _, list in ipairs({'scheduled', 'retrying'}) do
  local due = redis.call(
    'ZRANGEBYSCORE', key(list), '-inf', int(now_ms()), 'LIMIT', 0, tonumber(ARGV[1]))
  for _, id in ipairs(due) do
    redis.call('ZREM', key(list), id)
    if redis.call('EXISTS', job_key(id)) == 1 then
      redis.call('HSET', job_key(id), 'seq', next_seq())
      push_ready(id)
      moved = moved + 1
    end
  end
end
return moved
