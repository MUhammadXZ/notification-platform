package com.fakhr.notification.api;

import com.fakhr.notification.consumer.DeadLetterService;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Operator endpoints for dead letters. There is no authentication yet: do not expose publicly. */
@RestController
@RequestMapping("/api/v1/dlq")
public class DeadLetterController {

    public record DeadLetterView(String notificationId, Instant createdAt, String payload) { }

    private final DeadLetterService service;

    public DeadLetterController(DeadLetterService service) {
        this.service = service;
    }

    @GetMapping
    public List<DeadLetterView> list() {
        return service.pending().stream()
                .map(d -> new DeadLetterView(d.getNotificationId(), d.getCreatedAt(), d.getPayload()))
                .toList();
    }

    @PostMapping("/{notificationId}/replay")
    public ResponseEntity<Map<String, String>> replay(@PathVariable String notificationId) {
        return service.replay(notificationId)
                .map(m -> ResponseEntity.accepted().body(Map.of("notificationId", m.notificationId(), "status", "REPLAYED")))
                .orElseGet(() -> ResponseEntity.status(404).body(Map.of("message", "No pending dead letter for that id")));
    }
}
