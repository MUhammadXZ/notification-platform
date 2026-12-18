package com.fakhr.notification.repository;

import com.fakhr.notification.domain.DeadLetter;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface DeadLetterRepository extends JpaRepository<DeadLetter, UUID> {

    List<DeadLetter> findByReplayedAtIsNullOrderByCreatedAtDesc();

    Optional<DeadLetter> findFirstByNotificationIdAndReplayedAtIsNull(String notificationId);
}
