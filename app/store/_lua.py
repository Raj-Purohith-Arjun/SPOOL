"""Atomic Lua scripts over a generation's log, terminal marker and lease (I3, I4, TTLs)."""

# Atomically checks terminal state and optional fence token, assigns index, appends token, sets TTL.
APPEND_TOKEN_LUA = """
if redis.call('EXISTS', KEYS[2]) == 1 then
  return {0, 'CLOSED'}
end
if ARGV[3] ~= '' then
  if redis.call('EXISTS', KEYS[4]) == 0 then
    return {0, 'STALE_FENCE'}
  end
  local current_fence = redis.call('GET', KEYS[3])
  if not current_fence or tonumber(current_fence) ~= tonumber(ARGV[3]) then
    return {0, 'STALE_FENCE'}
  end
end
local index = redis.call('XLEN', KEYS[1])
local entry_id = redis.call(
  'XADD', KEYS[1], '*',
  'kind', 'token',
  'index', tostring(index),
  'data', ARGV[1]
)
redis.call('EXPIRE', KEYS[1], tonumber(ARGV[2]))
return {1, tostring(index), entry_id}
"""

# Shared by every script that ends a generation: records the marker and wakes XREAD readers.
# Callers must first check that no marker exists (I4).
_WRITE_TERMINAL_LUA = """
local function write_terminal(stream_key, terminal_key, status, reason, ttl_seconds)
  local len = redis.call('XLEN', stream_key)
  local last_index = cjson.null
  if len > 0 then
    last_index = len - 1
  end
  local payload = cjson.encode({status = status, reason = reason, last_index = last_index})
  redis.call('SET', terminal_key, payload, 'EX', ttl_seconds)
  redis.call('XADD', stream_key, '*', 'kind', 'terminal', 'status', status)
  redis.call('EXPIRE', stream_key, ttl_seconds)
  return payload
end
"""

# Atomically checks optional fence, records terminal state with TTL, and wakes XREAD readers.
MARK_TERMINAL_LUA = (
  _WRITE_TERMINAL_LUA
  + """
if ARGV[5] ~= '' then
  if redis.call('EXISTS', KEYS[4]) == 0 then
    return {0, 'STALE_FENCE'}
  end
  local current_fence = redis.call('GET', KEYS[3])
  if not current_fence or tonumber(current_fence) ~= tonumber(ARGV[5]) then
    return {0, 'STALE_FENCE'}
  end
end
if redis.call('EXISTS', KEYS[2]) == 1 then
  return {0, 'CLOSED'}
end
local reason = ARGV[2]
if ARGV[3] == '0' then
  reason = cjson.null
end
return {1, write_terminal(KEYS[1], KEYS[2], ARGV[1], reason, tonumber(ARGV[4]))}
"""
)

# Fail a generation whose producer is gone. Every check and write is one atomic step, so a
# producer cannot acquire its lease or finish in between (I3, I4).
# KEYS: stream, terminal, lease, status, live index, drain deadline.
# ARGV: gen_id, grace ms, reason, ttl seconds.
FAIL_ORPHAN_LUA = (
  _WRITE_TERMINAL_LUA
  + """
local ttl_seconds = tonumber(ARGV[4])
local status = redis.call('GET', KEYS[4])
if not status or status == 'COMPLETED' or status == 'STOPPED'
  or status == 'EXPIRED' or status == 'FAILED' then
  redis.call('ZREM', KEYS[5], ARGV[1])
  return 0
end
-- The generation already ended, but its replica died before updating the status.
local marker = redis.call('GET', KEYS[2])
if marker then
  redis.call('SET', KEYS[4], cjson.decode(marker).status, 'EX', ttl_seconds)
  redis.call('ZREM', KEYS[5], ARGV[1])
  redis.call('DEL', KEYS[6])
  return 0
end
if redis.call('EXISTS', KEYS[3]) == 1 then
  return 0
end
-- No lease yet is normal just after creation, so a young or undated generation is left alone.
local created_ms = redis.call('ZSCORE', KEYS[5], ARGV[1])
local now = redis.call('TIME')
local now_ms = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)
if not created_ms or now_ms - tonumber(created_ms) < tonumber(ARGV[2]) then
  return 0
end
redis.call('SET', KEYS[4], 'FAILED', 'EX', ttl_seconds)
redis.call('ZREM', KEYS[5], ARGV[1])
redis.call('DEL', KEYS[6])
write_terminal(KEYS[1], KEYS[2], 'FAILED', ARGV[3], ttl_seconds)
return 1
"""
)

# Shared by both drain scripts, so entering and ending a drain agree on who is still connected.
# Scores are expiry times in seconds, written by RedisSubscriberRegistry.
_COUNT_SUBSCRIBERS_LUA = """
local function count_subscribers(subscribers_key, now_ms)
  redis.call('ZREMRANGEBYSCORE', subscribers_key, '-inf', now_ms / 1000)
  return redis.call('ZCARD', subscribers_key)
end
local time = redis.call('TIME')
local now_ms = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
"""

# Move RUNNING -> DRAINING and store the deadline that every replica obeys (I6). Subscribers are
# counted here because one that registered earlier saw RUNNING and will not revive the drain (I7).
# KEYS: status, live index, subscribers, drain deadline.
# ARGV: drain timeout ms, ttl seconds, deadline ttl seconds. Returns -1 for an unknown generation.
BEGIN_DRAIN_LUA = (
  _COUNT_SUBSCRIBERS_LUA
  + """
local status = redis.call('GET', KEYS[1])
if not status then
  return -1
end
if status ~= 'RUNNING' or count_subscribers(KEYS[3], now_ms) > 0 then
  return 0
end
redis.call('SET', KEYS[1], 'DRAINING', 'EX', tonumber(ARGV[2]))
redis.call('EXPIRE', KEYS[2], tonumber(ARGV[2]))
local deadline_ms = string.format('%.0f', now_ms + tonumber(ARGV[1]))
redis.call('SET', KEYS[4], deadline_ms, 'EX', tonumber(ARGV[3]))
return 1
"""
)

# End a drain whose deadline has passed. Every check and write is one atomic step, so a reader
# either registers first and is counted (I7), or arrives after the generation has ended (I4, I8).
# KEYS: stream, terminal, status, live index, subscribers, drain deadline.
# ARGV: gen_id, ttl seconds. Returns {expired, ms left until the deadline}.
EXPIRE_DRAIN_LUA = (
  _WRITE_TERMINAL_LUA
  + _COUNT_SUBSCRIBERS_LUA
  + """
local ttl_seconds = tonumber(ARGV[2])
if redis.call('GET', KEYS[3]) ~= 'DRAINING' then
  return {0, 0}
end
-- The generation already ended, but its status has not caught up yet.
local marker = redis.call('GET', KEYS[2])
if marker then
  redis.call('SET', KEYS[3], cjson.decode(marker).status, 'EX', ttl_seconds)
  redis.call('ZREM', KEYS[4], ARGV[1])
  redis.call('DEL', KEYS[6])
  return {0, 0}
end
if count_subscribers(KEYS[5], now_ms) > 0 then
  return {0, 0}
end
-- A missing deadline counts as passed: otherwise nothing would ever end this drain (I6).
local deadline_ms = tonumber(redis.call('GET', KEYS[6]) or '0')
if now_ms < deadline_ms then
  return {0, deadline_ms - now_ms}
end
redis.call('SET', KEYS[3], 'EXPIRED', 'EX', ttl_seconds)
redis.call('ZREM', KEYS[4], ARGV[1])
redis.call('DEL', KEYS[6])
write_terminal(KEYS[1], KEYS[2], 'EXPIRED', cjson.null, ttl_seconds)
return {1, 0}
"""
)

# Single-producer election (I3): acquire lease only if absent, bumping monotonic fence with TTL.
ACQUIRE_LEASE_LUA = """
if redis.call('EXISTS', KEYS[1]) == 1 then
  return {0}
end
local fence = redis.call('INCR', KEYS[2])
redis.call('EXPIRE', KEYS[2], tonumber(ARGV[3]))
local lease_val = ARGV[1] .. ':' .. tostring(fence)
redis.call('SET', KEYS[1], lease_val, 'PX', tonumber(ARGV[2]))
return {1, tostring(fence)}
"""

# Renew lease only if caller still holds the exact owner:fence value.
RENEW_LEASE_LUA = """
if redis.call('GET', KEYS[1]) ~= ARGV[1] then
  return 0
end
redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[2]))
redis.call('EXPIRE', KEYS[2], tonumber(ARGV[3]))
return 1
"""

# Release lease only if caller still holds the exact owner:fence value.
RELEASE_LEASE_LUA = """
if redis.call('GET', KEYS[1]) ~= ARGV[1] then
  return 0
end
redis.call('DEL', KEYS[1])
return 1
"""
