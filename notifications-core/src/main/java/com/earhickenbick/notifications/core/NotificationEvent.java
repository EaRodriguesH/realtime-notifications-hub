package com.earhickenbick.notifications.core;

import java.time.Instant;
import java.util.Objects;

public record NotificationEvent(
        long sequenceId,
        String eventId,
        String topic,
        String type,
        String payloadJson,
        Instant createdAt
) {
    public NotificationEvent {
        if (sequenceId < 1) {
            throw new IllegalArgumentException("sequenceId must be >= 1");
        }
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(topic, "topic must not be null");
        Objects.requireNonNull(type, "type must not be null");
        Objects.requireNonNull(payloadJson, "payloadJson must not be null");
        Objects.requireNonNull(createdAt, "createdAt must not be null");
    }
}
