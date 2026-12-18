package com.fakhr.notification.consumer;

import com.fakhr.notification.domain.NotificationMessage;
import java.util.concurrent.ThreadLocalRandom;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Stand-in for a real email/SMS/push provider. It logs instead of sending and can inject failures
 * ({@code notification.sender.failure-rate}, 0.0 to 1.0) so retry, DLQ and circuit-breaker behaviour
 * can be exercised without a provider. Replace with a real {@link ChannelSender} to go live.
 */
@Component
public class SimulatedChannelSender implements ChannelSender {

    private static final Logger LOGGER = LoggerFactory.getLogger(SimulatedChannelSender.class);

    private final double failureRate;

    public SimulatedChannelSender(@Value("${notification.sender.failure-rate:0.0}") double failureRate) {
        this.failureRate = failureRate;
    }

    @Override
    public void send(NotificationMessage message) {
        if (failureRate > 0 && ThreadLocalRandom.current().nextDouble() < failureRate) {
            throw new IllegalStateException("Simulated provider failure");
        }
        LOGGER.info("[simulated] {} -> {} (attempt {})", message.channel(), message.recipient(), message.attemptNumber());
    }
}
