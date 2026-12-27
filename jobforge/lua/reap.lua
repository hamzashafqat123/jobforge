-- Take jobs away from workers whose lease ran out, at most ARGV[1] per call.
--
-- An expired lease is not a handler failure, so it does not use up a retry. It is counted
-- separately, because a job that kills every worker it meets must stop somewhere. It counts
-- only if the handler had started: when the claim reply is lost on the network the job never
-- ran, and must not be blamed.
local returned, buried = 0, 0
local expired = redis.call(
  'ZRANGEBYSCORE', key('leased'), '-inf', int(now_ms()), 'LIMIT', 0, tonumber(ARGV[1]))
for _, id in ipairs(expired) do
  redis.call('ZREM', key('leased'), id)
  local job = redis.call('HMGET', job_key(id), 'fence', 'started', 'crashes', 'crash_limit', 'state')
  if job[5] == 'running' then
    count('expired_leases')
    local crashes = tonumber(job[3])
    if job[2] == '1' then crashes = redis.call('HINCRBY', job_key(id), 'crashes', 1) end
    if job[2] == '1' and crashes >= tonumber(job[4]) then
      bury(id, job[1], 'worker lost ' .. crashes .. ' times while running this job')
      buried = buried + 1
    else
      push_ready(id)
      note(id, 'lease expired', job[1], 'returned to the queue')
      returned = returned + 1
    end
  end
end
return {returned, buried}
