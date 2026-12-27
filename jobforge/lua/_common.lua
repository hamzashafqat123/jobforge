-- Shared by every script: this file is prepended to each of the others.
--
-- KEYS[1] is the queue root, for example "jobforge:{default}". Every key of a queue starts
-- with it, so the braces keep the whole queue in one Redis Cluster slot.
--
--   job/<id>      hash    everything known about one job
--   ready         zset    waiting to run; score = priority band, then arrival order
--   scheduled     zset    waiting for its first run time; score = due time in ms
--   retrying      zset    waiting after a failure;        score = due time in ms
--   leased        zset    held by a worker;               score = lease expiry in ms
--   dead          zset    gave up;                        score = time of death in ms
--   done          zset    recent history;                 score = finish time in ms
--   unique/<key>  string  id of the live job that owns this unique key
--   fence         string  the last fencing token handed out
--
-- An unfinished job is in exactly one of ready, scheduled, retrying, leased or dead, and its
-- hash field "state" says which. A script moves it and updates the hash together, so no
-- other client can ever observe, or be left with, a job that is in none of them.

local root = KEYS[1]

local function key(name) return root .. '/' .. name end
local function job_key(id) return root .. '/job/' .. id end

-- Lua prints big numbers as 1.7e+15 when it concatenates them.
local function int(n) return string.format('%.0f', n) end

-- All times come from the Redis clock. Workers never compare their own clocks.
local function now_ms()
  local t = redis.call('TIME')
  return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end

-- Always larger than the token before it. Following the clock (in microseconds) as well
-- means tokens keep rising even if Redis restarts and has lost its last second of writes.
local function next_fence()
  local t = redis.call('TIME')
  local clock = tonumber(t[1]) * 1000000 + tonumber(t[2])
  local last = tonumber(redis.call('GET', key('fence')) or '0')
  local fence = int(math.max(last + 1, clock))
  redis.call('SET', key('fence'), fence)
  return fence
end

-- The fencing check. A worker may change a job only while the job is running under the very
-- token that worker was given.
--   ok       the caller holds the job
--   already  the caller's own earlier attempt went through and only the reply was lost
--   stale    the lease was taken away; the job belongs to somebody else now
local function ownership(id, fence)
  local job = redis.call('HMGET', job_key(id), 'state', 'fence', 'settled')
  if job[3] == fence then return 'already' end
  if job[1] == 'running' and job[2] == fence then return 'ok' end
  return 'stale'
end

local function count(what) redis.call('HINCRBY', key('totals'), what, 1) end

local function note(id, what, fence, detail)
  local name = redis.call('HGET', job_key(id), 'name') or '?'
  local line = table.concat({int(now_ms()), what, fence or '', id, name, detail or ''}, '\t')
  redis.call('LPUSH', key('events'), line)
  redis.call('LTRIM', key('events'), 0, 99)
end

-- Priority 9 is the most urgent. Within a priority the lower sequence number goes first.
local function push_ready(id)
  local job = redis.call('HMGET', job_key(id), 'priority', 'seq')
  local score = (9 - tonumber(job[1])) * 1e13 + tonumber(job[2])
  redis.call('ZADD', key('ready'), int(score), id)
  redis.call('HSET', job_key(id), 'state', 'ready')
end

local function next_seq() return redis.call('INCR', key('seq')) end

-- Id of the unfinished job that owns a unique key, or false. An owner that has finished or no
-- longer exists does not count, so a leftover key can never block new work.
local function unique_owner(unique)
  local owner = redis.call('GET', key('unique/' .. unique))
  if not owner then return false end
  local state = redis.call('HGET', job_key(owner), 'state')
  if not state or state == 'completed' or state == 'dead' then return false end
  return owner
end

local function release_unique(id)
  local unique = redis.call('HGET', job_key(id), 'unique')
  if unique and unique ~= '' and redis.call('GET', key('unique/' .. unique)) == id then
    redis.call('DEL', key('unique/' .. unique))
  end
end

local function bury(id, fence, reason)
  local now = int(now_ms())
  redis.call('HSET', job_key(id), 'state', 'dead', 'error', reason, 'finished_at', now)
  redis.call('ZADD', key('dead'), now, id)
  release_unique(id)
  count('buried')
  note(id, 'dead', fence, reason)
end
