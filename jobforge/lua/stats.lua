-- One consistent picture of the queue.
local sizes = {}
for i, name in ipairs({'ready', 'scheduled', 'retrying', 'leased', 'dead'}) do
  sizes[i] = redis.call('ZCARD', key(name))
end
local buckets = {}
local current = math.floor(now_ms() / 5000)
for i = 0, 23 do
  buckets[i + 1] = redis.call('GET', key('rate/' .. int(current - 23 + i))) or '0'
end
return {sizes, redis.call('HGETALL', key('totals')), buckets}
