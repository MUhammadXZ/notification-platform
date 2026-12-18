package com.fakhr.notification.orchestrator;

import org.apache.kafka.clients.admin.NewTopic;
import java.util.Map;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    public static final String TOPIC_NOTIFICATIONS_INCOMING = "notifications.incoming";
    public static final String TOPIC_NOTIFICATIONS_EMAIL = "notifications.email";
    public static final String TOPIC_NOTIFICATIONS_SMS = "notifications.sms";
    public static final String TOPIC_NOTIFICATIONS_PUSH = "notifications.push";
    public static final String HIGH_SUFFIX = ".high";
    public static final String TOPIC_NOTIFICATIONS_EMAIL_HIGH = TOPIC_NOTIFICATIONS_EMAIL + HIGH_SUFFIX;
    public static final String TOPIC_NOTIFICATIONS_SMS_HIGH = TOPIC_NOTIFICATIONS_SMS + HIGH_SUFFIX;
    public static final String TOPIC_NOTIFICATIONS_PUSH_HIGH = TOPIC_NOTIFICATIONS_PUSH + HIGH_SUFFIX;
    public static final String TOPIC_NOTIFICATIONS_RETRY = "notifications.retry";
    public static final String TOPIC_NOTIFICATIONS_DLQ = "notifications.dlq";

    // Declared explicitly: without a KafkaAdmin bean the NewTopic beans below are silently ignored
    // and, with broker auto-creation disabled, no topic ever exists.
    @Bean
    public KafkaAdmin kafkaAdmin(@Value("${spring.kafka.bootstrap-servers}") String bootstrapServers) {
        KafkaAdmin admin = new KafkaAdmin(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers));
        admin.setFatalIfBrokerNotAvailable(true);
        return admin;
    }

    @Bean
    public NewTopic notificationsIncomingTopic() {
        return TopicBuilder.name(TOPIC_NOTIFICATIONS_INCOMING)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic notificationsEmailTopic() {
        return TopicBuilder.name(TOPIC_NOTIFICATIONS_EMAIL)
                .partitions(2)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic notificationsSmsTopic() {
        return TopicBuilder.name(TOPIC_NOTIFICATIONS_SMS)
                .partitions(2)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic notificationsPushTopic() {
        return TopicBuilder.name(TOPIC_NOTIFICATIONS_PUSH)
                .partitions(2)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic notificationsRetryTopic() {
        return TopicBuilder.name(TOPIC_NOTIFICATIONS_RETRY)
                .partitions(1)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic notificationsDlqTopic() {
        return TopicBuilder.name(TOPIC_NOTIFICATIONS_DLQ)
                .partitions(1)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic notificationsEmailHighTopic() {
        return TopicBuilder.name(TOPIC_NOTIFICATIONS_EMAIL_HIGH).partitions(2).replicas(1).build();
    }

    @Bean
    public NewTopic notificationsSmsHighTopic() {
        return TopicBuilder.name(TOPIC_NOTIFICATIONS_SMS_HIGH).partitions(2).replicas(1).build();
    }

    @Bean
    public NewTopic notificationsPushHighTopic() {
        return TopicBuilder.name(TOPIC_NOTIFICATIONS_PUSH_HIGH).partitions(2).replicas(1).build();
    }
}
