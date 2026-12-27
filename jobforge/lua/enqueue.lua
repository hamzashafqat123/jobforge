-- Accept a job. Safe to send twice: the id and nonce identify the request.
local id, nonce, name, payload = ARGV[1], ARGV[2], ARGV[3], ARGV[4]
local priority, max_retries, crash_limit, timeout_ms = ARGV[5], ARGV[6], ARGV[7], ARGV[8]
local run_at, delay, unique = tonumber(ARGV[9]), tonumber(ARGV[10]), ARGV[11]

local known = redis.call('HGET', job_key(id), 'nonce')
if known then return {known == nonce and 'created' or 'exists', id} end

-- Every refusal happens before the first write, so a refused job leaves nothing behind.
if unique ~= '' then
  local owner = unique_owner(unique)
  if owner then return {'duplicate', owner} end
  redis.call('SET', key('unique/' .. unique), id)
end

local now = now_ms()
redis.call('HSET', job_key(id),
  'nonce', nonce, 'name', name, 'payload', payload, 'priority', priority,
  'max_retries', max_retries, 'crash_limit', crash_limit, 'timeout_ms', timeout_ms,
  'unique', unique, 'failures', 0, 'crashes', 0, 'created_at', int(now))
count('accepted')

-- The extra millisecond makes up for rounding "now" down: never early, at most 1 ms late.
local due = run_at
if delay > 0 then due = now + delay + 1 end
if due > now then
  redis.call('HSET', job_key(id), 'state', 'scheduled')
  redis.call('ZADD', key('scheduled'), int(due), id)
  note(id, 'scheduled')
else
  redis.call('HSET', job_key(id), 'seq', next_seq())
  push_ready(id)
  note(id, 'accepted')
end
return {'created', id}
