package com.fakhr.notification.orchestrator;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

class RedisDeduplicationServiceTest {

    private final StringRedisTemplate template = mock(StringRedisTemplate.class);
    @SuppressWarnings("unchecked")
    private final ValueOperations<String, String> ops = mock(ValueOperations.class);

    RedisDeduplicationServiceTest() {
        when(template.opsForValue()).thenReturn(ops);
    }

    @Test
    void firstSeenKeyIsNotDuplicate() {
        when(ops.setIfAbsent("dedup:c1:k1", "1", Duration.ofHours(24))).thenReturn(true);
        assertFalse(new RedisDeduplicationService(template).isDuplicate("k1", "c1"));
    }

    @Test
    void repeatedKeyIsDuplicate() {
        when(ops.setIfAbsent("dedup:c1:k1", "1", Duration.ofHours(24))).thenReturn(false);
        assertTrue(new RedisDeduplicationService(template).isDuplicate("k1", "c1"));
    }

    @Test
    void keyIsScopedPerClient() {
        when(ops.setIfAbsent("dedup:c2:k1", "1", Duration.ofHours(24))).thenReturn(true);
        new RedisDeduplicationService(template).isDuplicate("k1", "c2");
        verify(ops).setIfAbsent("dedup:c2:k1", "1", Duration.ofHours(24));
    }
}
