/**
 * Atomic Lua scripts. Every state-moving operation runs as one EVAL so the
 * engine never sees a partial transition and concurrent reservers can't grab
 * the same job (Redis executes scripts atomically).
 *
 * Convention: `KEYS[1]` is the queue base (`{prefix}:{queue}`); all sub-keys are
 * derived from it (single-node Redis — not cluster-sharded in v1). Structured
 * results are returned as `cjson.encode(...)` strings and JSON-parsed in JS;
 * a `{err=...}` result signals a precondition failure the caller turns into a
 * thrown error.
 */

/** Shared helpers prepended to each script. */
const PRELUDE = /* lua */ `
local base = KEYS[1]
local meta = base .. ':meta'
local function jk(id) return base .. ':j:' .. id end
local function setk(state) return base .. ':' .. state end
-- Composite score so 'prioritized' orders by priority then insertion seq.
local function pscore(priority, seq) return priority * 1000000000 + seq end
`

/** Build initial-state placement + the hash, given a decoded fields table. */
export const ENQUEUE = /* lua */ `${PRELUDE}
local id = ARGV[1]
local fields = cjson.decode(ARGV[2])
local now = tonumber(ARGV[3])
local jobKey = jk(id)

-- Idempotent jobId: same id returns the existing job.
if redis.call('EXISTS', jobKey) == 1 then
  return cjson.encode({ id = id, state = 'deduped', deduplicated = 1 })
end

-- Deduplication key (native TTL via PX; GET returns nil once expired).
local dedupKey = fields.dedup_key
if dedupKey then
  local dk = base .. ':dedup:' .. dedupKey
  local existing = redis.call('GET', dk)
  if existing then
    return cjson.encode({ id = existing, state = 'deduped', deduplicated = 1 })
  end
end

local seq = redis.call('HINCRBY', meta, 'seq', 1)
local priority = tonumber(fields.priority or '0')
local delayUntil = fields.delay_until

local state
if delayUntil and tonumber(delayUntil) > now then
  state = 'delayed'
elseif priority > 0 then
  state = 'prioritized'
else
  state = 'waiting'
end

local args = {}
for k, v in pairs(fields) do
  table.insert(args, k)
  table.insert(args, tostring(v))
end
table.insert(args, 'state'); table.insert(args, state)
table.insert(args, 'seq'); table.insert(args, seq)
table.insert(args, 'attempts_made'); table.insert(args, '0')
table.insert(args, 'pending_children'); table.insert(args, fields.pending_children or '0')
redis.call('HSET', jobKey, unpack(args))

if state == 'delayed' then
  redis.call('ZADD', setk('delayed'), tonumber(delayUntil), id)
elseif state == 'prioritized' then
  redis.call('ZADD', setk('prioritized'), pscore(priority, seq), id)
else
  redis.call('ZADD', setk('waiting'), seq, id)
end

if dedupKey then
  local dk = base .. ':dedup:' .. dedupKey
  local du = fields.dedup_until
  if du then
    redis.call('SET', dk, id, 'PX', math.max(1, tonumber(du) - now))
  else
    redis.call('SET', dk, id)
  end
end

return cjson.encode({ id = id, state = state, deduplicated = 0 })
`

export const RESERVE = /* lua */ `${PRELUDE}
local now = tonumber(ARGV[1])
local token = ARGV[2]
local lockDur = tonumber(ARGV[3])
local worker = ARGV[4]
local namesJson = ARGV[5]

if redis.call('HGET', meta, 'paused') == '1' then return nil end

local nameset = nil
if namesJson ~= '' then
  nameset = {}
  for _, n in ipairs(cjson.decode(namesJson)) do nameset[n] = true end
end

local function pick(setKey)
  if nameset then
    local ids = redis.call('ZRANGE', setKey, 0, -1)
    for _, id in ipairs(ids) do
      if nameset[redis.call('HGET', jk(id), 'name')] then return id end
    end
    return nil
  end
  local ids = redis.call('ZRANGE', setKey, 0, 0)
  return ids[1]
end

local fromSet = 'waiting'
local id = pick(setk('waiting'))
if not id then fromSet = 'prioritized'; id = pick(setk('prioritized')) end
if not id then return nil end

-- Global concurrency cap.
local gc = redis.call('HGET', meta, 'global_concurrency')
if gc and tonumber(redis.call('ZCARD', setk('active'))) >= tonumber(gc) then return nil end

-- Rate limit (sliding window token bucket).
local rl = redis.call('HGET', meta, 'rate_limit')
local newWin, newCount
if rl and rl ~= '' then
  local lim = cjson.decode(rl)
  local ws = tonumber(redis.call('HGET', meta, 'rl_window_start') or now)
  local cnt = tonumber(redis.call('HGET', meta, 'rl_count') or '0')
  local expired = (now - ws) >= lim.duration
  if (not expired) and cnt >= lim.max then return nil end
  if expired then newWin = now; newCount = 1 else newWin = ws; newCount = cnt + 1 end
end

redis.call('ZREM', setk(fromSet), id)
local jobKey = jk(id)
redis.call('HSET', jobKey, 'state', 'active', 'lock_token', token,
  'locked_until', now + lockDur, 'processed_by', worker, 'processed_on', now)
redis.call('HINCRBY', jobKey, 'attempts_made', 1)
redis.call('ZADD', setk('active'), now + lockDur, id)
if newWin then redis.call('HSET', meta, 'rl_window_start', newWin, 'rl_count', newCount) end

local h = redis.call('HGETALL', jobKey)
local t = {}
for i = 1, #h, 2 do t[h[i]] = h[i + 1] end
t['id'] = id
return cjson.encode(t)
`

export const COMPLETE = /* lua */ `${PRELUDE}
local id = ARGV[1]
local token = ARGV[2]
local result = ARGV[3]
local now = tonumber(ARGV[4])
local retention = ARGV[5]
local jobKey = jk(id)

if redis.call('EXISTS', jobKey) == 0 then return cjson.encode({ err = 'not_found' }) end
if redis.call('HGET', jobKey, 'lock_token') ~= token then return cjson.encode({ err = 'stale_token' }) end

local bucket = math.floor(now / 60000) * 60000
redis.call('HINCRBY', base .. ':metrics:completed', tostring(bucket), 1)
redis.call('ZREM', setk('active'), id)

local resolved = {}
local parentId = redis.call('HGET', jobKey, 'parent_id')
if parentId and parentId ~= '' then
  local pk = jk(parentId)
  local pending = redis.call('HINCRBY', pk, 'pending_children', -1)
  if pending <= 0 and redis.call('HGET', pk, 'state') == 'waiting-children' then
    redis.call('ZREM', setk('waiting-children'), parentId)
    redis.call('HSET', pk, 'state', 'waiting')
    redis.call('ZADD', setk('waiting'), tonumber(redis.call('HGET', pk, 'seq')), parentId)
    table.insert(resolved, parentId)
  end
end

local dedupKey = redis.call('HGET', jobKey, 'dedup_key')
local policy = nil
if retention ~= '' then policy = cjson.decode(retention) end
if policy == true then
  redis.call('DEL', jobKey, jobKey .. ':logs')
else
  redis.call('HSET', jobKey, 'state', 'completed', 'return_value', result, 'finished_on', now)
  redis.call('HDEL', jobKey, 'lock_token', 'locked_until', 'failed_reason')
  redis.call('ZADD', setk('completed'), now, id)
  local cnt
  if type(policy) == 'number' then cnt = policy
  elseif type(policy) == 'table' and policy.count then cnt = policy.count end
  if cnt then
    local total = redis.call('ZCARD', setk('completed'))
    if total > cnt then
      for _, rid in ipairs(redis.call('ZRANGE', setk('completed'), 0, total - cnt - 1)) do
        redis.call('DEL', jk(rid), jk(rid) .. ':logs')
        redis.call('ZREM', setk('completed'), rid)
      end
    end
  end
end
if dedupKey and dedupKey ~= '' then redis.call('DEL', base .. ':dedup:' .. dedupKey) end

return cjson.encode({ resolvedParents = resolved })
`

export const FAIL = /* lua */ `${PRELUDE}
local id = ARGV[1]
local token = ARGV[2]
local reason = ARGV[3]
local stack = ARGV[4]
local now = tonumber(ARGV[5])
local retryDelay = ARGV[6]
local removeOnFail = ARGV[7]
local deadLetter = ARGV[8]
local restore = ARGV[9]
local jobKey = jk(id)

if redis.call('EXISTS', jobKey) == 0 then return cjson.encode({ err = 'not_found' }) end
if redis.call('HGET', jobKey, 'lock_token') ~= token then return cjson.encode({ err = 'stale_token' }) end
redis.call('ZREM', setk('active'), id)

if retryDelay ~= '' then
  if restore == '1' then
    redis.call('HSET', jobKey, 'state', 'delayed', 'delay_until', tonumber(retryDelay))
    local am = tonumber(redis.call('HGET', jobKey, 'attempts_made') or '0')
    if am > 0 then redis.call('HSET', jobKey, 'attempts_made', am - 1) end
  else
    redis.call('HSET', jobKey, 'state', 'delayed', 'delay_until', tonumber(retryDelay),
      'failed_reason', reason, 'stacktrace', stack)
  end
  redis.call('HDEL', jobKey, 'lock_token', 'locked_until')
  redis.call('ZADD', setk('delayed'), tonumber(retryDelay), id)
  return cjson.encode({ state = 'delayed' })
end

local bucket = math.floor(now / 60000) * 60000
redis.call('HINCRBY', base .. ':metrics:failed', tostring(bucket), 1)
local terminal = (deadLetter ~= '') and 'dead' or 'failed'

local dedupKey = redis.call('HGET', jobKey, 'dedup_key')
if dedupKey and dedupKey ~= '' then redis.call('DEL', base .. ':dedup:' .. dedupKey) end

local policy = nil
if removeOnFail ~= '' then policy = cjson.decode(removeOnFail) end
if terminal == 'failed' and policy == true then
  redis.call('DEL', jobKey, jobKey .. ':logs')
else
  redis.call('HSET', jobKey, 'state', terminal, 'failed_reason', reason, 'stacktrace', stack, 'finished_on', now)
  redis.call('HDEL', jobKey, 'lock_token', 'locked_until')
  redis.call('ZADD', setk(terminal), now, id)
  if terminal == 'failed' then
    local cnt
    if type(policy) == 'number' then cnt = policy
    elseif type(policy) == 'table' and policy.count then cnt = policy.count end
    if cnt then
      local total = redis.call('ZCARD', setk('failed'))
      if total > cnt then
        for _, rid in ipairs(redis.call('ZRANGE', setk('failed'), 0, total - cnt - 1)) do
          redis.call('DEL', jk(rid), jk(rid) .. ':logs')
          redis.call('ZREM', setk('failed'), rid)
        end
      end
    end
  end
end
return cjson.encode({ state = terminal })
`

export const EXTEND_LOCK = /* lua */ `${PRELUDE}
local id = ARGV[1]
local jobKey = jk(id)
if redis.call('HGET', jobKey, 'lock_token') == ARGV[2] then
  redis.call('HSET', jobKey, 'locked_until', tonumber(ARGV[3]))
  redis.call('ZADD', setk('active'), tonumber(ARGV[3]), id)
  return 1
end
return 0
`

export const PROMOTE_DELAYED = /* lua */ `${PRELUDE}
local now = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])
local ids = redis.call('ZRANGEBYSCORE', setk('delayed'), '-inf', now, 'LIMIT', 0, limit)
local n = 0
for _, id in ipairs(ids) do
  local jobKey = jk(id)
  local priority = tonumber(redis.call('HGET', jobKey, 'priority') or '0')
  local seq = tonumber(redis.call('HGET', jobKey, 'seq'))
  redis.call('ZREM', setk('delayed'), id)
  redis.call('HDEL', jobKey, 'delay_until')
  if priority > 0 then
    redis.call('HSET', jobKey, 'state', 'prioritized')
    redis.call('ZADD', setk('prioritized'), pscore(priority, seq), id)
  else
    redis.call('HSET', jobKey, 'state', 'waiting')
    redis.call('ZADD', setk('waiting'), seq, id)
  end
  n = n + 1
end
return n
`

export const RECOVER_STALLED = /* lua */ `${PRELUDE}
local now = tonumber(ARGV[1])
local maxStalled = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local ids = redis.call('ZRANGEBYSCORE', setk('active'), '-inf', '(' .. now, 'LIMIT', 0, limit)
local out = {}
for _, id in ipairs(ids) do
  local jobKey = jk(id)
  local sc = redis.call('HINCRBY', jobKey, 'stalled_count', 1)
  redis.call('ZREM', setk('active'), id)
  if sc > maxStalled then
    local bucket = math.floor(now / 60000) * 60000
    redis.call('HINCRBY', base .. ':metrics:failed', tostring(bucket), 1)
    redis.call('HSET', jobKey, 'state', 'failed', 'failed_reason', 'stalled too many times', 'finished_on', now)
    redis.call('HDEL', jobKey, 'lock_token', 'locked_until')
    redis.call('ZADD', setk('failed'), now, id)
    table.insert(out, { id, 'failed' })
  else
    redis.call('HSET', jobKey, 'state', 'waiting')
    redis.call('HDEL', jobKey, 'lock_token', 'locked_until', 'processed_by')
    redis.call('ZADD', setk('waiting'), tonumber(redis.call('HGET', jobKey, 'seq')), id)
    table.insert(out, { id, 'waiting' })
  end
end
return cjson.encode(out)
`

export const REMOVE_JOB = /* lua */ `${PRELUDE}
local id = ARGV[1]
local jobKey = jk(id)
if redis.call('EXISTS', jobKey) == 0 then return 0 end
local state = redis.call('HGET', jobKey, 'state')
local dedupKey = redis.call('HGET', jobKey, 'dedup_key')
if state then redis.call('ZREM', setk(state), id) end
redis.call('DEL', jobKey, jobKey .. ':logs')
if dedupKey and dedupKey ~= '' then redis.call('DEL', base .. ':dedup:' .. dedupKey) end
return 1
`

export const RETRY_JOB = /* lua */ `${PRELUDE}
local id = ARGV[1]
local jobKey = jk(id)
local state = redis.call('HGET', jobKey, 'state')
if state ~= 'failed' and state ~= 'dead' then return 0 end
redis.call('ZREM', setk(state), id)
redis.call('HSET', jobKey, 'state', 'waiting')
redis.call('HDEL', jobKey, 'failed_reason', 'stacktrace', 'finished_on', 'lock_token', 'locked_until')
redis.call('ZADD', setk('waiting'), tonumber(redis.call('HGET', jobKey, 'seq')), id)
return 1
`

export const PROMOTE_JOB = /* lua */ `${PRELUDE}
local id = ARGV[1]
local jobKey = jk(id)
if redis.call('HGET', jobKey, 'state') ~= 'delayed' then return 0 end
redis.call('ZREM', setk('delayed'), id)
redis.call('HDEL', jobKey, 'delay_until')
local priority = tonumber(redis.call('HGET', jobKey, 'priority') or '0')
local seq = tonumber(redis.call('HGET', jobKey, 'seq'))
if priority > 0 then
  redis.call('HSET', jobKey, 'state', 'prioritized')
  redis.call('ZADD', setk('prioritized'), pscore(priority, seq), id)
else
  redis.call('HSET', jobKey, 'state', 'waiting')
  redis.call('ZADD', setk('waiting'), seq, id)
end
return 1
`

export const CHANGE_PRIORITY = /* lua */ `${PRELUDE}
local id = ARGV[1]
local p = tonumber(ARGV[2])
local jobKey = jk(id)
if redis.call('EXISTS', jobKey) == 0 then return 0 end
local state = redis.call('HGET', jobKey, 'state')
local seq = tonumber(redis.call('HGET', jobKey, 'seq'))
redis.call('HSET', jobKey, 'priority', p)
if state == 'waiting' and p > 0 then
  redis.call('ZREM', setk('waiting'), id)
  redis.call('HSET', jobKey, 'state', 'prioritized')
  redis.call('ZADD', setk('prioritized'), pscore(p, seq), id)
elseif state == 'prioritized' and p == 0 then
  redis.call('ZREM', setk('prioritized'), id)
  redis.call('HSET', jobKey, 'state', 'waiting')
  redis.call('ZADD', setk('waiting'), seq, id)
elseif state == 'prioritized' then
  redis.call('ZADD', setk('prioritized'), pscore(p, seq), id)
end
return 1
`

export const CHANGE_DELAY = /* lua */ `${PRELUDE}
local id = ARGV[1]
local d = tonumber(ARGV[2])
local jobKey = jk(id)
local state = redis.call('HGET', jobKey, 'state')
if state ~= 'waiting' and state ~= 'prioritized' and state ~= 'delayed' then return 0 end
redis.call('ZREM', setk(state), id)
redis.call('HSET', jobKey, 'state', 'delayed', 'delay_until', d)
redis.call('ZADD', setk('delayed'), d, id)
return 1
`

export const CLEAN = /* lua */ `${PRELUDE}
local state = ARGV[1]
local cutoff = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local ids = redis.call('ZRANGEBYSCORE', setk(state), '-inf', cutoff, 'LIMIT', 0, limit)
for _, id in ipairs(ids) do
  redis.call('DEL', jk(id), jk(id) .. ':logs')
  redis.call('ZREM', setk(state), id)
end
return cjson.encode(ids)
`

export const DRAIN = /* lua */ `${PRELUDE}
for _, s in ipairs({ 'waiting', 'prioritized', 'delayed' }) do
  for _, id in ipairs(redis.call('ZRANGE', setk(s), 0, -1)) do
    redis.call('DEL', jk(id), jk(id) .. ':logs')
  end
  redis.call('DEL', setk(s))
end
return 1
`

export const UPSERT_SCHEDULER = /* lua */ `${PRELUDE}
local id = ARGV[1]
local sk = base .. ':scheduler:' .. id
local existed = redis.call('EXISTS', sk)
redis.call('HSET', sk, 'name', ARGV[2], 'data', ARGV[3], 'repeat', ARGV[4], 'opts', ARGV[5], 'next_run', tonumber(ARGV[6]))
if existed == 0 then redis.call('HSET', sk, 'count', '0') end
redis.call('ZADD', base .. ':schedulers', tonumber(ARGV[6]), id)
return 1
`

export const ADVANCE_SCHEDULER = /* lua */ `${PRELUDE}
local id = ARGV[1]
local nextRun = tonumber(ARGV[2])
local sk = base .. ':scheduler:' .. id
redis.call('HSET', sk, 'next_run', nextRun)
if ARGV[3] == '1' then redis.call('HINCRBY', sk, 'count', 1) end
redis.call('ZADD', base .. ':schedulers', nextRun, id)
return 1
`
