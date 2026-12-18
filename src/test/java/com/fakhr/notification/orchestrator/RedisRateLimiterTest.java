package com.fakhr.notification.orchestrator;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

class RedisRateLimiterTest {

    private final StringRedisTemplate template = mock(StringRedisTemplate.class);
    @SuppressWarnings("unchecked")
    private final ValueOperations<String, String> ops = mock(ValueOperations.class);

    RedisRateLimiterTest() {
        when(template.opsForValue()).thenReturn(ops);
    }

    @Test
    void allowsUpToTheLimitAndBlocksAfter() {
        when(ops.increment("rate:c1")).thenReturn(100L, 101L);
        RedisRateLimiter limiter = new RedisRateLimiter(template);

        assertFalse(limiter.isRateLimited("c1"), "100th request is still allowed");
        assertTrue(limiter.isRateLimited("c1"), "101st request is limited");
    }

    @Test
    void windowKeyIsCreatedWithTtlBeforeIncrement() {
        when(ops.increment("rate:c1")).thenReturn(1L);
        new RedisRateLimiter(template).isRateLimited("c1");

        // The key always gets a 60s TTL, so a counter can never be left without expiry.
        verify(ops).setIfAbsent("rate:c1", "0", Duration.ofSeconds(60));
    }

    @Test
    void failsOpenWhenRedisReturnsNull() {
        when(ops.increment(any())).thenReturn(null);
        assertFalse(new RedisRateLimiter(template).isRateLimited("c1"));
    }
}
