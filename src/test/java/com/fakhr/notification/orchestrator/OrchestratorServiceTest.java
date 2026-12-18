package com.fakhr.notification.orchestrator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fakhr.notification.domain.DeliveryOutcome;
import com.fakhr.notification.domain.NotificationChannel;
import com.fakhr.notification.domain.NotificationLog;
import com.fakhr.notification.domain.NotificationMessage;
import com.fakhr.notification.domain.NotificationPriority;
import com.fakhr.notification.domain.NotificationStatus;
import com.fakhr.notification.repository.NotificationLogRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

class OrchestratorServiceTest {

    private final ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
    private RedisDeduplicationService dedup;
    private RedisRateLimiter limiter;
    private NotificationLogRepository logs;
    private KafkaTemplate<String, String> kafka;
    private OrchestratorService service;

    @SuppressWarnings("unchecked")
    @BeforeEach
    void setUp() {
        dedup = mock(RedisDeduplicationService.class);
        limiter = mock(RedisRateLimiter.class);
        logs = mock(NotificationLogRepository.class);
        kafka = mock(KafkaTemplate.class);
        when(logs.findTopByNotificationIdOrderByCreatedAtDesc(any())).thenReturn(Optional.empty());
        when(kafka.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.<SendResult<String, String>>completedFuture(null));
        service = new OrchestratorService(mapper, dedup, limiter, logs, kafka);
    }

    private String payload(NotificationChannel channel, NotificationPriority priority) throws Exception {
        return mapper.writeValueAsString(NotificationMessage.create(
                "c1", channel, priority, "to@example.com", "s", "b", "k1"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void routesEachChannelToItsTopicWithPriorityHeader() throws Exception {
        String[][] cases = {
                {"EMAIL", "notifications.email.high"}, {"SMS", "notifications.sms.high"}, {"PUSH", "notifications.push.high"}};
        for (String[] c : cases) {
            KafkaTemplate<String, String> k = mock(KafkaTemplate.class);
            when(k.send(any(ProducerRecord.class)))
                    .thenReturn(CompletableFuture.<SendResult<String, String>>completedFuture(null));
            OrchestratorService s = new OrchestratorService(mapper, dedup, limiter, logs, k);

            s.processIncomingNotification(payload(NotificationChannel.valueOf(c[0]), NotificationPriority.HIGH));

            ArgumentCaptor<ProducerRecord<String, String>> cap = ArgumentCaptor.forClass(ProducerRecord.class);
            verify(k).send(cap.capture());
            assertEquals(c[1], cap.getValue().topic());
            assertEquals("HIGH", new String(cap.getValue().headers().lastHeader("priority").value(),
                    StandardCharsets.UTF_8));
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void normalPriorityUsesTheNormalLane() throws Exception {
        service.processIncomingNotification(payload(NotificationChannel.EMAIL, NotificationPriority.NORMAL));
        ArgumentCaptor<ProducerRecord<String, String>> cap = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafka).send(cap.capture());
        assertEquals("notifications.email", cap.getValue().topic());
    }

    @Test
    @SuppressWarnings("unchecked")
    void duplicateIsNotRoutedAndIsLoggedAsDeduplicated() throws Exception {
        when(dedup.isDuplicate("k1", "c1")).thenReturn(true);

        service.processIncomingNotification(payload(NotificationChannel.EMAIL, NotificationPriority.NORMAL));

        verify(kafka, never()).send(any(ProducerRecord.class));
        ArgumentCaptor<NotificationLog> cap = ArgumentCaptor.forClass(NotificationLog.class);
        verify(logs).save(cap.capture());
        assertEquals(DeliveryOutcome.DEDUPLICATED, cap.getValue().getOutcome());
        assertEquals(NotificationStatus.FAILED, cap.getValue().getStatus());
    }

    @Test
    @SuppressWarnings("unchecked")
    void rateLimitedIsNotRoutedAndIsLoggedAsRateLimited() throws Exception {
        when(limiter.isRateLimited("c1")).thenReturn(true);

        service.processIncomingNotification(payload(NotificationChannel.SMS, NotificationPriority.NORMAL));

        verify(kafka, never()).send(any(ProducerRecord.class));
        ArgumentCaptor<NotificationLog> cap = ArgumentCaptor.forClass(NotificationLog.class);
        verify(logs).save(cap.capture());
        assertEquals(DeliveryOutcome.RATE_LIMITED, cap.getValue().getOutcome());
        // the idempotency key is released so the client can retry later
        verify(dedup).release("k1", "c1");
    }

    @Test
    @SuppressWarnings("unchecked")
    void malformedPayloadIsDroppedWithoutSideEffects() {
        service.processIncomingNotification("{not json");
        verify(kafka, never()).send(any(ProducerRecord.class));
        verify(logs, never()).save(any());
    }
}
