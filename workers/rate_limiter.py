import redis
import time
import logging

logger = logging.getLogger(__name__)

class RateLimiter:
    def __init__(self, redis_url: str):
        self.redis = redis.from_url(redis_url, decode_responses=True)
        # Lua script for atomic token bucket check
        self.lua_script = """
        local bucket_key = KEYS[1]
        local last_update_key = KEYS[2]
        
        local max_tokens = tonumber(ARGV[1])
        local refill_rate = tonumber(ARGV[2]) -- tokens per second
        local now = tonumber(ARGV[3])
        local num_requested = tonumber(ARGV[4])
        
        local tokens = tonumber(redis.call('GET', bucket_key))
        local last_update = tonumber(redis.call('GET', last_update_key))
        
        if not tokens then
            tokens = max_tokens
        end
        if not last_update then
            last_update = now
        end
        
        -- Refill
        local time_passed = math.max(0, now - last_update)
        local refill = math.floor(time_passed * refill_rate)
        tokens = math.min(max_tokens, tokens + refill)
        
        if refill > 0 then
            last_update = now
        end
        
        -- Consume
        if tokens >= num_requested then
            tokens = tokens - num_requested
            redis.call('SET', bucket_key, tokens)
            redis.call('SET', last_update_key, last_update)
            return 1 -- Allowed
        else
            -- We update tokens without consuming to record the current partially refilled state
            redis.call('SET', bucket_key, tokens)
            redis.call('SET', last_update_key, last_update)
            return 0 -- Throttled
        end
        """
        self._script = self.redis.register_script(self.lua_script)
        
    def acquire(self, tokens_requested: int = 1, max_tokens: int = 300, refill_rate: float = 5.0) -> bool:
        """
        Will attempt to acquire tokens. Returns True if successful, False if rate limited.
        Default: 300 tokens max, refilling 5 per second (300 req / minute).
        """
        now = time.time()
        result = self._script(
            keys=['rater:tokens', 'rater:last_update'],
            args=[max_tokens, refill_rate, now, tokens_requested]
        )
        return result == 1
