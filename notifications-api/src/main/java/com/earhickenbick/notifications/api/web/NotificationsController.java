package com.earhickenbick.notifications.api.web;

import com.earhickenbick.notifications.api.service.NotificationHubService;
import com.earhickenbick.notifications.api.stream.SseSubscriptionManager;
import com.earhickenbick.notifications.core.BackpressurePolicy;
import com.earhickenbick.notifications.core.NotificationEvent;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/v1")
public class NotificationsController {

    private final NotificationHubService hubService;
    private final SseSubscriptionManager sseManager;

    public NotificationsController(NotificationHubService hubService, SseSubscriptionManager sseManager) {
        this.hubService = hubService;
        this.sseManager = sseManager;
    }

    public record PublishRequest(
            @NotBlank @Pattern(regexp = "^[a-zA-Z0-9][a-zA-Z0-9._-]{0,79}$") String type,
            Map<String, Object> payload
    ) {}

    public record AckRequest(
            @NotBlank @Size(max = 120) String subscriberId
    ) {}

    @PostMapping("/topics/{topic}/events")
    public ResponseEntity<NotificationHubService.PublishResult> publish(
            @PathVariable String topic,
            @Valid @RequestBody PublishRequest req,
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey
    ) {
        var result = hubService.publish(topic, req.type(), req.payload(), idempotencyKey);
        return ResponseEntity.status(result.replayed() ? HttpStatus.OK : HttpStatus.CREATED).body(result);
    }

    @GetMapping(value = "/topics/{topic}/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter streamTopic(
            @PathVariable String topic,
            @RequestHeader(value = "Last-Event-ID", required = false) Long lastEventIdHeader,
            @RequestParam(value = "lastEventId", required = false) Long lastEventIdParam,
            @RequestParam(value = "maxBuffer", required = false) Integer maxBuffer,
            @RequestParam(value = "policy", required = false) BackpressurePolicy policy
    ) {
        Long effectiveLastId = lastEventIdHeader != null ? lastEventIdHeader : lastEventIdParam;
        return sseManager.openStream(topic, effectiveLastId, maxBuffer, policy);
    }

    @GetMapping("/topics/{topic}/events")
    public List<NotificationEvent> listEvents(
            @PathVariable String topic,
            @RequestParam(defaultValue = "0") long afterId,
            @RequestParam(defaultValue = "50") int limit
    ) {
        if (afterId < 0 || limit < 1 || limit > 500) {
            throw new ApiExceptionHandler.BadRequestException("afterId must be >= 0 and limit between 1 and 500");
        }
        return hubService.replayAfter(topic, afterId, limit);
    }

    @PostMapping("/events/{eventId}/ack")
    public Map<String, Object> acknowledge(
            @PathVariable String eventId,
            @Valid @RequestBody AckRequest req
    ) {
        return hubService.acknowledge(req.subscriberId(), eventId);
    }

    @GetMapping("/subscribers/{subscriberId}/undelivered")
    public List<NotificationEvent> undelivered(
            @PathVariable String subscriberId,
            @RequestParam String topic,
            @RequestParam(defaultValue = "50") int limit
    ) {
        if (limit < 1 || limit > 500) {
            throw new ApiExceptionHandler.BadRequestException("limit must be between 1 and 500");
        }
        return hubService.getUndelivered(subscriberId, topic, limit);
    }

    @GetMapping("/hub/stats")
    public Map<String, Object> stats() {
        return hubService.getStats();
    }
}
