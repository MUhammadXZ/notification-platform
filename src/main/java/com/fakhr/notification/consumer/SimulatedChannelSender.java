package com.fakhr.notification.consumer;

import com.fakhr.notification.domain.NotificationChannel;
import com.fakhr.notification.domain.NotificationMessage;
import java.util.concurrent.ThreadLocalRandom;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Stand-in for a provider: logs instead of sending and can inject failures
 * ({@code notification.sender.failure-rate}, 0.0 to 1.0) to exercise retry, DLQ and the breakers.
 */
public class SimulatedChannelSender implements ChannelSender {

    private static final Logger LOGGER = LoggerFactory.getLogger(SimulatedChannelSender.class);

    private final NotificationChannel channel;
    private final double failureRate;

    public SimulatedChannelSender(NotificationChannel channel, double failureRate) {
        this.channel = channel;
        this.failureRate = failureRate;
    }

    @Override
    public NotificationChannel channel() {
        return channel;
    }

    @Override
    public void send(NotificationMessage message) {
        if (failureRate > 0 && ThreadLocalRandom.current().nextDouble() < failureRate) {
            throw new IllegalStateException("Simulated provider failure");
        }
        LOGGER.info("[simulated] {} -> {} (attempt {})", channel, message.recipient(), message.attemptNumber());
    }
}
