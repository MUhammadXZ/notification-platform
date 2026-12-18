package com.fakhr.notification.orchestrator;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

class RedisRateLimiterTest {

    private final StringRedisTemplate template = mock(StringRedisTemplate.class);

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void scriptReturns(Long first, Long... rest) {
        when(template.execute((RedisScript<Long>) any(RedisScript.class), anyList(),
                any(Object[].class))).thenReturn(first, rest);
    }

    @Test
    void allowedWhenScriptReturnsOne() {
        scriptReturns(1L);
        assertFalse(new RedisRateLimiter(template).isRateLimited("c1"));
    }

    @Test
    void limitedWhenScriptReturnsZero() {
        scriptReturns(1L, 0L);
        RedisRateLimiter limiter = new RedisRateLimiter(template);
        assertFalse(limiter.isRateLimited("c1"));
        assertTrue(limiter.isRateLimited("c1"));
    }

    @Test
    @SuppressWarnings({"unchecked", "rawtypes"})
    void usesPerClientKeyWindowAndLimit() {
        scriptReturns(1L);
        new RedisRateLimiter(template).isRateLimited("c1");
        verify(template).execute((RedisScript<Long>) any(RedisScript.class), eq(List.of("rate:c1")),
                any(), eq("60000"), eq("100"), any());
    }

    @Test
    void failsOpenWhenRedisReturnsNull() {
        scriptReturns((Long) null);
        assertFalse(new RedisRateLimiter(template).isRateLimited("c1"));
    }
}
