-- Hand up to ARGV[3] jobs to worker ARGV[1], each under a lease of ARGV[2] ms.
-- The job goes from "ready" to "leased" in one step; there is no moment at which it is only
-- in the worker's memory.
local worker, lease_ms, wanted = ARGV[1], tonumber(ARGV[2]), tonumber(ARGV[3])
local claimed = {}
while #claimed < wanted do
  local id = redis.call('ZPOPMIN', key('ready'))[1]
  if not id then break end
  if redis.call('EXISTS', job_key(id)) == 1 then
    local fence = next_fence()
    redis.call('ZADD', key('leased'), int(now_ms() + lease_ms), id)
    redis.call('HSET', job_key(id),
      'state', 'running', 'fence', fence, 'worker', worker, 'started', 0)
    local job = redis.call('HMGET', job_key(id),
      'name', 'payload', 'failures', 'crashes', 'timeout_ms')
    claimed[#claimed + 1] = {id, fence, job[1], job[2], job[3], job[4], job[5]}
    note(id, 'claimed', fence, worker)
  end
end
return claimed
