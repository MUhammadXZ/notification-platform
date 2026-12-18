package com.fakhr.notification.consumer;

import com.fakhr.notification.domain.NotificationChannel;
import com.fakhr.notification.domain.NotificationMessage;

/** Delivery to an external provider for one channel. Throws if the provider call fails. */
public interface ChannelSender {
    NotificationChannel channel();

    void send(NotificationMessage message);
}
