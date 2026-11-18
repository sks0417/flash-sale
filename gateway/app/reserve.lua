-- KEYS[1] = stock:{item_id}   KEYS[2] = buyers:{item_id}   ARGV[1] = user_id
-- Returns 1 = reserved, 0 = sold out, -1 = already bought.
-- Redis runs the whole script without interruption, so two requests can never both take the last ticket.

if redis.call('SISMEMBER', KEYS[2], ARGV[1]) == 1 then return -1 end

local stock = tonumber(redis.call('GET', KEYS[1]) or '0')
if stock <= 0 then return 0 end

redis.call('DECR', KEYS[1])
redis.call('SADD', KEYS[2], ARGV[1])
return 1
