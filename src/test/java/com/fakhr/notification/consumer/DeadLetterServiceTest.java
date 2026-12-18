package com.fakhr.notification.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fakhr.notification.domain.DeadLetter;
import com.fakhr.notification.domain.NotificationChannel;
import com.fakhr.notification.domain.NotificationLog;
import com.fakhr.notification.domain.NotificationMessage;
import com.fakhr.notification.domain.NotificationPriority;
import com.fakhr.notification.domain.NotificationStatus;
import com.fakhr.notification.repository.DeadLetterRepository;
import com.fakhr.notification.repository.NotificationLogRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;

class DeadLetterServiceTest {

    private final ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
    private DeadLetterRepository letters;
    private NotificationLogRepository logs;
    private KafkaTemplate<String, String> kafka;
    private DeadLetterService service;
    private NotificationMessage exhausted;
    private String payload;

    @SuppressWarnings("unchecked")
    @BeforeEach
    void setUp() throws Exception {
        letters = mock(DeadLetterRepository.class);
        logs = mock(NotificationLogRepository.class);
        kafka = mock(KafkaTemplate.class);
        service = new DeadLetterService(letters, logs, kafka, mapper);
        exhausted = NotificationMessage.create("c1", NotificationChannel.EMAIL, NotificationPriority.HIGH,
                "a@b.c", "s", "b", "k1").nextAttempt().nextAttempt();
        payload = mapper.writeValueAsString(exhausted);
    }

    @Test
    void recordStoresOnceEvenIfRedelivered() {
        when(letters.findFirstByNotificationIdAndReplayedAtIsNull(exhausted.notificationId()))
                .thenReturn(Optional.empty(), Optional.of(new DeadLetter()));
        service.record(payload);
        service.record(payload);
        verify(letters, org.mockito.Mockito.times(1)).save(any());
    }

    @Test
    void replaySendsFreshFirstAttemptToItsLaneAndMarksReplayed() throws Exception {
        DeadLetter letter = DeadLetter.builder().notificationId(exhausted.notificationId()).payload(payload).build();
        when(letters.findFirstByNotificationIdAndReplayedAtIsNull(exhausted.notificationId()))
                .thenReturn(Optional.of(letter));
        NotificationLog entry = NotificationLog.builder().notificationId(exhausted.notificationId())
                .status(NotificationStatus.FAILED).attemptNumber(3).build();
        when(logs.findTopByNotificationIdOrderByCreatedAtDesc(exhausted.notificationId()))
                .thenReturn(Optional.of(entry));

        assertTrue(service.replay(exhausted.notificationId()).isPresent());

        ArgumentCaptor<String> body = ArgumentCaptor.forClass(String.class);
        verify(kafka).send(eq("notifications.email.high"), eq(exhausted.notificationId()), body.capture());
        assertEquals(1, mapper.readValue(body.getValue(), NotificationMessage.class).attemptNumber());
        assertEquals(NotificationStatus.PENDING, entry.getStatus());
        assertEquals(1, entry.getAttemptNumber());
        assertNotNull(letter.getReplayedAt());
    }

    @Test
    void replayOfUnknownIdDoesNothing() {
        when(letters.findFirstByNotificationIdAndReplayedAtIsNull("nope")).thenReturn(Optional.empty());
        assertTrue(service.replay("nope").isEmpty());
        verify(kafka, never()).send(any(String.class), any(String.class), any(String.class));
    }
}
