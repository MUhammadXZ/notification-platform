package com.fakhr.notification.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreaker.State;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.junit.jupiter.api.Test;

/** Verifies the documented breaker policy: 15% failure rate over a 10-call window, 3 half-open trials. */
class CircuitBreakerConfigTest {

    private CircuitBreaker newBreaker() {
        Resilience4jConfig cfg = new Resilience4jConfig();
        CircuitBreakerRegistry registry = cfg.circuitBreakerRegistry(cfg.sharedCircuitBreakerConfig());
        return cfg.emailCircuitBreaker(registry);
    }

    private void run(CircuitBreaker cb, int successes, int failures) {
        for (int i = 0; i < successes; i++) {
            cb.executeRunnable(() -> { });
        }
        for (int i = 0; i < failures; i++) {
            try {
                cb.executeRunnable(() -> { throw new IllegalStateException("boom"); });
            } catch (IllegalStateException ignored) {
                // expected
            }
        }
    }

    @Test
    void staysClosedAtTenPercentFailures() {
        CircuitBreaker cb = newBreaker();
        run(cb, 9, 1);
        assertEquals(State.CLOSED, cb.getState());
    }

    @Test
    void opensAtTwentyPercentFailuresOnceWindowIsFull() {
        CircuitBreaker cb = newBreaker();
        run(cb, 8, 2);
        assertEquals(State.OPEN, cb.getState());
        assertThrows(CallNotPermittedException.class, () -> cb.executeRunnable(() -> { }));
    }

    @Test
    void halfOpenAllowsThreeTrialCallsAndClosesOnSuccess() {
        CircuitBreaker cb = newBreaker();
        run(cb, 8, 2);
        cb.transitionToHalfOpenState();
        assertEquals(State.HALF_OPEN, cb.getState());

        run(cb, 3, 0);
        assertEquals(State.CLOSED, cb.getState());
    }

    @Test
    void halfOpenReopensWhenTrialsFail() {
        CircuitBreaker cb = newBreaker();
        run(cb, 8, 2);
        cb.transitionToHalfOpenState();
        run(cb, 0, 3);
        assertEquals(State.OPEN, cb.getState());
    }
}
