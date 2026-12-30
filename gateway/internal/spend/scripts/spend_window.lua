-- Atomically add amount_cents to a merchant spend window if it stays under the cap.
-- KEYS[1] spend counter
-- KEYS[2] velocity counter
-- ARGV[1] amount_cents
-- ARGV[2] spend_limit_cents
-- ARGV[3] velocity_limit
-- ARGV[4] window_ms
--
-- Returns: {allowed, spend_used, velocity_used, reason}
-- reason: 0 ok, 1 spend, 2 velocity

local amount = tonumber(ARGV[1])
local spend_limit = tonumber(ARGV[2])
local velocity_limit = tonumber(ARGV[3])
local window_ms = tonumber(ARGV[4])

local spend = tonumber(redis.call('GET', KEYS[1]) or '0')
local velocity = tonumber(redis.call('GET', KEYS[2]) or '0')

if spend_limit > 0 and spend + amount > spend_limit then
  return {0, spend, velocity, 1}
end
if velocity_limit > 0 and velocity + 1 > velocity_limit then
  return {0, spend, velocity, 2}
end

spend = tonumber(redis.call('INCRBY', KEYS[1], amount))
if spend == amount then
  redis.call('PEXPIRE', KEYS[1], window_ms)
end
velocity = tonumber(redis.call('INCR', KEYS[2]))
if velocity == 1 then
  redis.call('PEXPIRE', KEYS[2], window_ms)
end

return {1, spend, velocity, 0}
