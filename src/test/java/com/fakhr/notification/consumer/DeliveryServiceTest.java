package com.fakhr.notification.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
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
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;

class DeliveryServiceTest {

    private final ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
    private ChannelSender sender;
    private NotificationLogRepository logs;
    private KafkaTemplate<String, String> kafka;
    private DeliveryService service;

    @SuppressWarnings("unchecked")
    @BeforeEach
    void setUp() {
        sender = mock(ChannelSender.class);
        when(sender.channel()).thenReturn(NotificationChannel.EMAIL);
        logs = mock(NotificationLogRepository.class);
        kafka = mock(KafkaTemplate.class);
        when(logs.findTopByNotificationIdOrderByCreatedAtDesc(any())).thenReturn(Optional.empty());
        Resilience4jConfig cfg = new Resilience4jConfig();
        var registry = cfg.circuitBreakerRegistry(cfg.sharedCircuitBreakerConfig());
        service = new DeliveryService(mapper, java.util.List.of(sender), cfg.emailCircuitBreaker(registry),
                cfg.smsCircuitBreaker(registry), cfg.pushCircuitBreaker(registry), logs, kafka);
    }

    private NotificationMessage msg(int attempt) {
        NotificationMessage m = NotificationMessage.create("c1", NotificationChannel.EMAIL,
                NotificationPriority.NORMAL, "a@b.c", "s", "b", "k1");
        for (int i = 1; i < attempt; i++) {
            m = m.nextAttempt();
        }
        return m;
    }

    private NotificationLog savedLog() {
        ArgumentCaptor<NotificationLog> cap = ArgumentCaptor.forClass(NotificationLog.class);
        verify(logs).save(cap.capture());
        return cap.getValue();
    }

    @Test
    void successMarksSent() throws Exception {
        service.deliver(mapper.writeValueAsString(msg(1)));
        assertEquals(NotificationStatus.SENT, savedLog().getStatus());
        assertEquals(DeliveryOutcome.SUCCESS, savedLog().getOutcome());
        verify(kafka, never()).send(any(String.class), any(String.class), any(String.class));
    }

    @Test
    void redeliveredMessageAlreadySentIsNotSentAgain() throws Exception {
        NotificationMessage m = msg(1);
        when(logs.findTopByNotificationIdOrderByCreatedAtDesc(m.notificationId())).thenReturn(Optional.of(
                NotificationLog.builder().notificationId(m.notificationId()).status(NotificationStatus.SENT).build()));

        service.deliver(mapper.writeValueAsString(m));

        verify(sender, never()).send(any());
        verify(logs, never()).save(any());
    }

    @Test
    void firstFailureGoesToRetryWithNextAttempt() throws Exception {
        doThrow(new IllegalStateException("down")).when(sender).send(any());
        service.deliver(mapper.writeValueAsString(msg(1)));

        ArgumentCaptor<String> body = ArgumentCaptor.forClass(String.class);
        verify(kafka).send(eq("notifications.retry"), any(String.class), body.capture());
        assertEquals(2, mapper.readValue(body.getValue(), NotificationMessage.class).attemptNumber());
        assertEquals(NotificationStatus.PENDING, savedLog().getStatus());
        assertEquals(2, savedLog().getAttemptNumber());
    }

    @Test
    void failureOnLastAttemptGoesToDlq() throws Exception {
        doThrow(new IllegalStateException("down")).when(sender).send(any());
        service.deliver(mapper.writeValueAsString(msg(DeliveryService.MAX_ATTEMPTS)));

        verify(kafka).send(eq("notifications.dlq"), any(String.class), any(String.class));
        assertEquals(NotificationStatus.FAILED, savedLog().getStatus());
        assertTrue(savedLog().getFailureReason().contains("Gave up"));
    }
}
