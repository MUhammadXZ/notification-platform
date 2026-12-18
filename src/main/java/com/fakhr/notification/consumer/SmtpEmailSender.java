package com.fakhr.notification.consumer;

import com.fakhr.notification.domain.NotificationChannel;
import com.fakhr.notification.domain.NotificationMessage;
import jakarta.mail.Message;
import jakarta.mail.MessagingException;
import jakarta.mail.Session;
import jakarta.mail.Transport;
import jakarta.mail.internet.InternetAddress;
import jakarta.mail.internet.MimeMessage;
import java.util.Properties;

/** Sends email over plain SMTP (no auth/TLS), e.g. to Mailpit locally or an internal relay. */
public class SmtpEmailSender implements ChannelSender {

    private final Session session;
    private final String from;
    private final double failureRate;

    public SmtpEmailSender(String host, int port, String from, double failureRate) {
        Properties props = new Properties();
        props.put("mail.smtp.host", host);
        props.put("mail.smtp.port", String.valueOf(port));
        props.put("mail.smtp.connectiontimeout", "5000");
        props.put("mail.smtp.timeout", "5000");
        this.session = Session.getInstance(props);
        this.from = from;
        this.failureRate = failureRate;
    }

    @Override
    public NotificationChannel channel() {
        return NotificationChannel.EMAIL;
    }

    @Override
    public void send(NotificationMessage message) {
        if (failureRate > 0 && java.util.concurrent.ThreadLocalRandom.current().nextDouble() < failureRate) {
            throw new IllegalStateException("Simulated provider failure");
        }
        try {
            MimeMessage mime = new MimeMessage(session);
            mime.setFrom(new InternetAddress(from));
            mime.setRecipients(Message.RecipientType.TO, InternetAddress.parse(message.recipient()));
            mime.setSubject(message.subject() == null ? "" : message.subject(), "UTF-8");
            mime.setText(message.body(), "UTF-8");
            Transport.send(mime);
        } catch (MessagingException exception) {
            throw new IllegalStateException("SMTP send failed: " + exception.getMessage(), exception);
        }
    }
}
