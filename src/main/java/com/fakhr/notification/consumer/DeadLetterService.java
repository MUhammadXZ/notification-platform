package com.fakhr.notification.consumer;

import com.fakhr.notification.domain.DeadLetter;
import com.fakhr.notification.domain.NotificationLog;
import com.fakhr.notification.domain.NotificationMessage;
import com.fakhr.notification.domain.NotificationStatus;
import com.fakhr.notification.orchestrator.OrchestratorService;
import com.fakhr.notification.repository.DeadLetterRepository;
import com.fakhr.notification.repository.NotificationLogRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

/** Stores dead letters and lets an operator replay them as a fresh first attempt. */
@Service
public class DeadLetterService {

    private static final Logger LOGGER = LoggerFactory.getLogger(DeadLetterService.class);

    private final DeadLetterRepository deadLetters;
    private final NotificationLogRepository logs;
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper objectMapper;

    public DeadLetterService(DeadLetterRepository deadLetters, NotificationLogRepository logs,
            KafkaTemplate<String, String> kafka, ObjectMapper objectMapper) {
        this.deadLetters = deadLetters;
        this.logs = logs;
        this.kafka = kafka;
        this.objectMapper = objectMapper;
    }

    /** Called for every message on the DLQ topic. Redelivery of the same message does not create a second row. */
    public void record(String payload) {
        NotificationMessage message = parse(payload);
        if (message == null) {
            return;
        }
        if (deadLetters.findFirstByNotificationIdAndReplayedAtIsNull(message.notificationId()).isPresent()) {
            return;
        }
        deadLetters.save(DeadLetter.builder().notificationId(message.notificationId()).payload(payload).build());
        LOGGER.error("DEAD LETTER stored for notificationId={} channel={}", message.notificationId(), message.channel());
    }

    public List<DeadLetter> pending() {
        return deadLetters.findByReplayedAtIsNullOrderByCreatedAtDesc();
    }

    /** Re-queues the message on its channel lane with attempt 1. Empty if nothing is waiting for that id. */
    public Optional<NotificationMessage> replay(String notificationId) {
        Optional<DeadLetter> found = deadLetters.findFirstByNotificationIdAndReplayedAtIsNull(notificationId);
        if (found.isEmpty()) {
            return Optional.empty();
        }
        DeadLetter letter = found.get();
        NotificationMessage fresh = parse(letter.getPayload()).firstAttempt();
        String topic = OrchestratorService.resolveChannelTopic(fresh.channel(), fresh.priority());
        try {
            kafka.send(topic, fresh.notificationId(), objectMapper.writeValueAsString(fresh));
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException(exception);
        }
        logs.findTopByNotificationIdOrderByCreatedAtDesc(notificationId).ifPresent(entry -> {
            entry.setStatus(NotificationStatus.PENDING);
            entry.setOutcome(null);
            entry.setAttemptNumber(1);
            entry.setFailureReason("Replayed from dead letter queue");
            logs.save((NotificationLog) entry);
        });
        letter.setReplayedAt(Instant.now());
        deadLetters.save(letter);
        return Optional.of(fresh);
    }

    private NotificationMessage parse(String payload) {
        try {
            return objectMapper.readValue(payload, NotificationMessage.class);
        } catch (JsonProcessingException exception) {
            LOGGER.error("Unreadable dead letter payload", exception);
            return null;
        }
    }
}
