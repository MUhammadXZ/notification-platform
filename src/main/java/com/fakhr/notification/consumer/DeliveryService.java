package com.fakhr.notification.consumer;

import com.fakhr.notification.domain.DeliveryOutcome;
import com.fakhr.notification.domain.NotificationChannel;
import com.fakhr.notification.domain.NotificationLog;
import com.fakhr.notification.domain.NotificationMessage;
import com.fakhr.notification.domain.NotificationStatus;
import com.fakhr.notification.orchestrator.KafkaTopicConfig;
import com.fakhr.notification.repository.NotificationLogRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

/**
 * Delivers one message through its channel's circuit breaker. On failure the message goes to
 * {@code notifications.retry} with an incremented attempt, and to {@code notifications.dlq} once
 * {@link #MAX_ATTEMPTS} attempts are used up.
 */
@Service
public class DeliveryService {

    static final int MAX_ATTEMPTS = 3;
    private static final Logger LOGGER = LoggerFactory.getLogger(DeliveryService.class);

    private final ObjectMapper objectMapper;
    private final java.util.Map<NotificationChannel, ChannelSender> senders = new java.util.EnumMap<>(NotificationChannel.class);
    private final CircuitBreaker emailBreaker;
    private final CircuitBreaker smsBreaker;
    private final CircuitBreaker pushBreaker;
    private final NotificationLogRepository logs;
    private final KafkaTemplate<String, String> kafka;

    public DeliveryService(
            ObjectMapper objectMapper,
            java.util.List<ChannelSender> channelSenders,
            @Qualifier("emailCircuitBreaker") CircuitBreaker emailBreaker,
            @Qualifier("smsCircuitBreaker") CircuitBreaker smsBreaker,
            @Qualifier("pushCircuitBreaker") CircuitBreaker pushBreaker,
            NotificationLogRepository logs,
            KafkaTemplate<String, String> kafka
    ) {
        this.objectMapper = objectMapper;
        channelSenders.forEach(sender -> this.senders.put(sender.channel(), sender));
        this.emailBreaker = emailBreaker;
        this.smsBreaker = smsBreaker;
        this.pushBreaker = pushBreaker;
        this.logs = logs;
        this.kafka = kafka;
    }

    public void deliver(String payload) {
        NotificationMessage message = parse(payload);
        if (message == null) {
            return;
        }
        // Kafka is at-least-once: a redelivered message that was already sent must not be sent again.
        boolean alreadySent = logs.findTopByNotificationIdOrderByCreatedAtDesc(message.notificationId())
                .map(entry -> entry.getStatus() == NotificationStatus.SENT).orElse(false);
        if (alreadySent) {
            LOGGER.info("Skipping notificationId={}: already SENT", message.notificationId());
            return;
        }
        CircuitBreaker breaker = switch (message.channel()) {
            case EMAIL -> emailBreaker;
            case SMS -> smsBreaker;
            case PUSH -> pushBreaker;
        };
        try {
            breaker.executeRunnable(() -> senders.get(message.channel()).send(message));
            update(message, NotificationStatus.SENT, DeliveryOutcome.SUCCESS, null);
        } catch (Exception exception) {
            LOGGER.warn("Delivery failed for notificationId={} attempt={}: {}",
                    message.notificationId(), message.attemptNumber(), exception.getMessage());
            handleFailure(message, exception);
        }
    }

    private void handleFailure(NotificationMessage message, Exception exception) {
        String reason = exception.getClass().getSimpleName() + ": " + exception.getMessage();
        if (message.attemptNumber() < MAX_ATTEMPTS) {
            NotificationMessage next = message.nextAttempt();
            update(next, NotificationStatus.PENDING, null, "Retrying after: " + reason);
            kafka.send(KafkaTopicConfig.TOPIC_NOTIFICATIONS_RETRY, next.notificationId(), serialize(next));
        } else {
            update(message, NotificationStatus.FAILED, DeliveryOutcome.PROVIDER_ERROR,
                    "Gave up after " + message.attemptNumber() + " attempts: " + reason);
            kafka.send(KafkaTopicConfig.TOPIC_NOTIFICATIONS_DLQ, message.notificationId(), serialize(message));
        }
    }

    private NotificationMessage parse(String payload) {
        try {
            return objectMapper.readValue(payload, NotificationMessage.class);
        } catch (JsonProcessingException exception) {
            LOGGER.error("Dropping undeserializable payload", exception);
            return null;
        }
    }

    private String serialize(NotificationMessage message) {
        try {
            return objectMapper.writeValueAsString(message);
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException(exception);
        }
    }

    private void update(NotificationMessage message, NotificationStatus status, DeliveryOutcome outcome, String reason) {
        NotificationLog entry = logs.findTopByNotificationIdOrderByCreatedAtDesc(message.notificationId())
                .orElseGet(() -> NotificationLog.builder()
                        .notificationId(message.notificationId())
                        .clientId(message.clientId())
                        .channel(message.channel())
                        .priority(message.priority())
                        .recipient(message.recipient())
                        .build());
        entry.setAttemptNumber(message.attemptNumber());
        entry.setStatus(status);
        entry.setOutcome(outcome);
        entry.setFailureReason(reason);
        logs.save(entry);
    }
}
