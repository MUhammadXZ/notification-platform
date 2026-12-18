package com.fakhr.notification.consumer;

import com.fakhr.notification.domain.NotificationMessage;

/** Delivery to an external provider. Throws if the provider call fails. */
public interface ChannelSender {
    void send(NotificationMessage message);
}
