package com.fakhr.notification.consumer;

import com.fakhr.notification.domain.NotificationMessage;
import com.fakhr.notification.orchestrator.KafkaTopicConfig;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * One listener per channel and lane. HIGH priority has its own topics and its own consumer
 * threads, so urgent messages (OTPs) never wait behind a backlog of normal traffic.
 */
@Component
public class ChannelListeners {

    private final DeliveryService delivery;
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper objectMapper;
    private final long retryBackoffMs;
    private final DeadLetterService deadLetterService;

    public ChannelListeners(DeadLetterService deadLetterService, DeliveryService delivery, KafkaTemplate<String, String> kafka, ObjectMapper objectMapper,
            @org.springframework.beans.factory.annotation.Value("${notification.retry.backoff-ms:2000}") long retryBackoffMs) {
        this.deadLetterService = deadLetterService;
        this.delivery = delivery;
        this.kafka = kafka;
        this.objectMapper = objectMapper;
        this.retryBackoffMs = retryBackoffMs;
    }

    @KafkaListener(topics = KafkaTopicConfig.TOPIC_NOTIFICATIONS_EMAIL_HIGH)
    public void emailHigh(String payload) { delivery.deliver(payload); }

    @KafkaListener(topics = KafkaTopicConfig.TOPIC_NOTIFICATIONS_EMAIL)
    public void email(String payload) { delivery.deliver(payload); }

    @KafkaListener(topics = KafkaTopicConfig.TOPIC_NOTIFICATIONS_SMS_HIGH)
    public void smsHigh(String payload) { delivery.deliver(payload); }

    @KafkaListener(topics = KafkaTopicConfig.TOPIC_NOTIFICATIONS_SMS)
    public void sms(String payload) { delivery.deliver(payload); }

    @KafkaListener(topics = KafkaTopicConfig.TOPIC_NOTIFICATIONS_PUSH_HIGH)
    public void pushHigh(String payload) { delivery.deliver(payload); }

    @KafkaListener(topics = KafkaTopicConfig.TOPIC_NOTIFICATIONS_PUSH)
    public void push(String payload) { delivery.deliver(payload); }

    /** Waits an exponential backoff, then puts the message back on its channel lane. */
    @KafkaListener(topics = KafkaTopicConfig.TOPIC_NOTIFICATIONS_RETRY)
    public void retry(String payload) throws Exception {
        NotificationMessage message = objectMapper.readValue(payload, NotificationMessage.class);
        // exponential backoff: base, 2x base, 4x base ... (attempt 2 is the first retry)
        Thread.sleep(retryBackoffMs * (1L << Math.max(0, message.attemptNumber() - 2)));
        String topic = com.fakhr.notification.orchestrator.OrchestratorService
                .resolveChannelTopic(message.channel(), message.priority());
        kafka.send(topic, message.notificationId(), payload);
    }

    /** Dead letters are persisted for inspection and manual replay via /api/v1/dlq. */
    @KafkaListener(topics = KafkaTopicConfig.TOPIC_NOTIFICATIONS_DLQ, groupId = "notification-dlq-monitor")
    public void deadLetter(String payload) { deadLetterService.record(payload); }
}
