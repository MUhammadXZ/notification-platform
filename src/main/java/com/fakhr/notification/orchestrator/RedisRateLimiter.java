package com.fakhr.notification.orchestrator;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;

@Service
public class RedisRateLimiter {

    private static final String RATE_KEY_FORMAT = "rate:%s";
    private static final int MAX_REQUESTS_PER_MINUTE = 100;
    private static final Duration RATE_WINDOW_TTL = Duration.ofSeconds(60);

    private final StringRedisTemplate stringRedisTemplate;

    public RedisRateLimiter(StringRedisTemplate stringRedisTemplate) {
        this.stringRedisTemplate = stringRedisTemplate;
    }

    public boolean isRateLimited(String clientId) {
        String rateKey = RATE_KEY_FORMAT.formatted(clientId);
        // Create the window key with its TTL first (atomic SET NX EX), then increment.
        // A crash between the two calls can no longer leave a counter without an expiry.
        stringRedisTemplate.opsForValue().setIfAbsent(rateKey, "0", RATE_WINDOW_TTL);
        Long requestCount = stringRedisTemplate.opsForValue().increment(rateKey);

        if (requestCount == null) {
            return false;
        }

        return requestCount > MAX_REQUESTS_PER_MINUTE;
    }
}
