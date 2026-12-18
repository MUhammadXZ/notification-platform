package com.fakhr.notification.consumer;

import com.fakhr.notification.domain.NotificationChannel;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Email goes over SMTP when {@code notification.sender.email.host} is set, otherwise it is simulated.
 * SMS and push have no provider yet and are always simulated.
 */
@Configuration
public class SenderConfig {

    @Bean
    @ConditionalOnExpression("'${notification.sender.email.host:}' != ''")
    public ChannelSender smtpEmailSender(
            @Value("${notification.sender.email.host}") String host,
            @Value("${notification.sender.email.port:25}") int port,
            @Value("${notification.sender.email.from:notifications@localhost}") String from,
            @Value("${notification.sender.failure-rate:0.0}") double failureRate) {
        return new SmtpEmailSender(host, port, from, failureRate);
    }

    @Bean
    @ConditionalOnExpression("'${notification.sender.email.host:}' == ''")
    public ChannelSender simulatedEmailSender(@Value("${notification.sender.failure-rate:0.0}") double failureRate) {
        return new SimulatedChannelSender(NotificationChannel.EMAIL, failureRate);
    }

    @Bean
    public ChannelSender simulatedSmsSender(@Value("${notification.sender.failure-rate:0.0}") double failureRate) {
        return new SimulatedChannelSender(NotificationChannel.SMS, failureRate);
    }

    @Bean
    public ChannelSender simulatedPushSender(@Value("${notification.sender.failure-rate:0.0}") double failureRate) {
        return new SimulatedChannelSender(NotificationChannel.PUSH, failureRate);
    }
}
