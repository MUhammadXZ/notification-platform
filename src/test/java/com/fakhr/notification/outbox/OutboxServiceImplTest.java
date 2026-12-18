package com.fakhr.notification.outbox;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import com.fakhr.notification.api.NotificationResponse;
import com.fakhr.notification.api.SendNotificationRequest;
import com.fakhr.notification.domain.NotificationChannel;
import com.fakhr.notification.domain.NotificationLog;
import com.fakhr.notification.domain.NotificationPriority;
import com.fakhr.notification.domain.NotificationStatus;
import com.fakhr.notification.domain.OutboxEvent;
import com.fakhr.notification.repository.NotificationLogRepository;
import com.fakhr.notification.repository.OutboxEventRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class OutboxServiceImplTest {

    @Test
    void writesLogAndOutboxEventWithSameNotificationId() {
        NotificationLogRepository logs = mock(NotificationLogRepository.class);
        OutboxEventRepository outbox = mock(OutboxEventRepository.class);
        OutboxService service = new OutboxService(logs, outbox,
                new ObjectMapper().registerModule(new JavaTimeModule()));

        NotificationResponse response = service.publishNotification(new SendNotificationRequest(
                NotificationChannel.EMAIL, NotificationPriority.HIGH, "a@b.c", "s", "body", "c1", "k1"), "c1");

        ArgumentCaptor<NotificationLog> log = ArgumentCaptor.forClass(NotificationLog.class);
        ArgumentCaptor<OutboxEvent> event = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(logs).save(log.capture());
        verify(outbox).save(event.capture());

        assertEquals(NotificationStatus.PENDING, log.getValue().getStatus());
        assertEquals(response.notificationId(), log.getValue().getNotificationId());
        assertEquals(response.notificationId(), event.getValue().getAggregateId());
        assertFalse(event.getValue().isPublished());
    }
}
