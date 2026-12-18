package com.fakhr.notification.orchestrator;

import java.util.List;
import java.util.UUID;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

/**
 * Sliding-window rate limiter: at most {@value #MAX_REQUESTS} requests in any rolling 60 s window per
 * client (a fixed window allows up to 2x at a boundary). One Lua script keeps check-and-record atomic.
 */
@Service
public class RedisRateLimiter {

    static final int MAX_REQUESTS = 100;
    static final long WINDOW_MS = 60_000L;
    private static final String RATE_KEY_FORMAT = "rate:%s";

    // KEYS[1]=zset, ARGV: now(ms), window(ms), limit, unique member. Returns 1 if allowed, 0 if limited.
    private static final DefaultRedisScript<Long> SCRIPT = new DefaultRedisScript<>("""
            redis.call('ZREMRANGEBYSCORE', KEYS[1], 0, ARGV[1] - ARGV[2])
            if redis.call('ZCARD', KEYS[1]) >= tonumber(ARGV[3]) then
              return 0
            end
            redis.call('ZADD', KEYS[1], ARGV[1], ARGV[4])
            redis.call('PEXPIRE', KEYS[1], ARGV[2])
            return 1
            """, Long.class);

    private final StringRedisTemplate stringRedisTemplate;

    public RedisRateLimiter(StringRedisTemplate stringRedisTemplate) {
        this.stringRedisTemplate = stringRedisTemplate;
    }

    public boolean isRateLimited(String clientId) {
        Long allowed = stringRedisTemplate.execute(
                SCRIPT,
                List.of(RATE_KEY_FORMAT.formatted(clientId)),
                String.valueOf(System.currentTimeMillis()),
                String.valueOf(WINDOW_MS),
                String.valueOf(MAX_REQUESTS),
                UUID.randomUUID().toString());
        // Redis unavailable or no result: fail open rather than block all traffic.
        return allowed != null && allowed == 0L;
    }
}
