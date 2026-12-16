package com.earhickenbick.notifications.api.stream;

import com.earhickenbick.notifications.api.service.NotificationHubService;
import com.earhickenbick.notifications.core.BackpressurePolicy;
import com.earhickenbick.notifications.core.BoundedSubscriberBuffer;
import com.earhickenbick.notifications.core.NotificationEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.TextWebSocketHandler;
import org.springframework.web.util.UriComponentsBuilder;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * WebSocket handler supporting topic subscription, paginated gapless Last-Event-ID replay,
 * client ACK frames, and per-connection bounded buffer backpressure.
 */
@Component
public class NotificationWebSocketHandler extends TextWebSocketHandler {

    private final NotificationHubService hubService;
    private final ObjectMapper objectMapper;
    private final int defaultMaxBuffer;
    private final BackpressurePolicy defaultPolicy;
    private final int replayMaxBatch;
    private final ExecutorService senderExecutor = Executors.newVirtualThreadPerTaskExecutor();
    private final ConcurrentHashMap<String, SessionState> sessions = new ConcurrentHashMap<>();

    @EventListener(ContextClosedEvent.class)
    @PreDestroy
    public void shutdown() {
        senderExecutor.shutdownNow();
    }

    private record SessionState(
            String subscriberId,
            BoundedSubscriberBuffer buffer,
            AutoCloseable busSubscription,
            AtomicBoolean closed,
            AtomicBoolean draining
    ) {}

    public NotificationWebSocketHandler(
            NotificationHubService hubService,
            ObjectMapper objectMapper,
            @Value("${notifications.connection.max-buffer-size:64}") int defaultMaxBuffer,
            @Value("${notifications.connection.backpressure-policy:DISCONNECT_SLOW_CONSUMER}") BackpressurePolicy defaultPolicy,
            @Value("${notifications.connection.replay-max-batch:200}") int replayMaxBatch
    ) {
        this.hubService = hubService;
        this.objectMapper = objectMapper;
        this.defaultMaxBuffer = defaultMaxBuffer;
        this.defaultPolicy = defaultPolicy;
        this.replayMaxBatch = replayMaxBatch;
    }

    @Override
    public void afterConnectionEstablished(WebSocketSession session) throws Exception {
        var params = UriComponentsBuilder.fromUri(session.getUri()).build().getQueryParams();
        String topic = params.getFirst("topic");
        if (topic == null || topic.isBlank()) {
            session.close(CloseStatus.BAD_DATA.withReason("Missing required query param: topic"));
            return;
        }
        NotificationHubService.validateTopic(topic);
        String subscriberId = params.getFirst("subscriberId");
        String lastEventIdStr = params.getFirst("lastEventId");
        Long lastEventId = null;
        if (lastEventIdStr != null && !lastEventIdStr.isBlank()) {
            try {
                lastEventId = Long.parseLong(lastEventIdStr);
            } catch (NumberFormatException e) {
                session.close(CloseStatus.BAD_DATA.withReason("Invalid lastEventId"));
                return;
            }
        }

        BoundedSubscriberBuffer buffer = new BoundedSubscriberBuffer(defaultMaxBuffer, defaultPolicy);
        AtomicBoolean closed = new AtomicBoolean(false);
        AtomicBoolean draining = new AtomicBoolean(false);
        boolean needsReplay = lastEventId != null && lastEventId >= 0;
        AtomicBoolean replayCompleted = new AtomicBoolean(!needsReplay);
        AtomicLong maxReplayedId = new AtomicLong(needsReplay ? lastEventId : 0L);

        Runnable scheduleDrain = () -> {
            if (!replayCompleted.get()) {
                return;
            }
            if (draining.compareAndSet(false, true)) {
                senderExecutor.execute(() -> {
                    try {
                        while (!closed.get() && session.isOpen()) {
                            NotificationEvent next = buffer.poll();
                            if (next == null) {
                                draining.set(false);
                                if (buffer.size() > 0 && replayCompleted.get() && draining.compareAndSet(false, true)) {
                                    continue;
                                }
                                break;
                            }
                            if (next.sequenceId() <= maxReplayedId.get()) {
                                continue;
                            }
                            synchronized (session) {
                                if (session.isOpen()) {
                                    session.sendMessage(new TextMessage(objectMapper.writeValueAsString(next)));
                                    hubService.recordDelivered();
                                }
                            }
                        }
                    } catch (Exception ex) {
                        closeQuietly(session, CloseStatus.SERVER_ERROR);
                    }
                });
            }
        };

        AutoCloseable sub = hubService.getTopicBus().subscribe(topic, event -> {
            if (closed.get() || !session.isOpen()) return;
            var outcome = buffer.offer(event);
            if (outcome == BoundedSubscriberBuffer.OfferOutcome.DROPPED_OLDEST_AND_ENQUEUED) {
                hubService.recordDropped();
            } else if (outcome == BoundedSubscriberBuffer.OfferOutcome.SLOW_CONSUMER_DISCONNECT) {
                hubService.recordSlowConsumerDisconnect();
                closeQuietly(session, CloseStatus.POLICY_VIOLATION.withReason("Slow consumer buffer overflow"));
                return;
            }
            if (replayCompleted.get()) {
                scheduleDrain.run();
            }
        });

        sessions.put(session.getId(), new SessionState(subscriberId, buffer, sub, closed, draining));
        hubService.incrementWs();

        if (needsReplay) {
            long cursor = lastEventId;
            while (!closed.get() && session.isOpen()) {
                List<NotificationEvent> batch = hubService.replayAfter(topic, cursor, replayMaxBatch);
                if (batch.isEmpty()) {
                    break;
                }
                for (NotificationEvent ev : batch) {
                    synchronized (session) {
                        if (session.isOpen()) {
                            session.sendMessage(new TextMessage(objectMapper.writeValueAsString(ev)));
                            hubService.recordDelivered();
                            cursor = ev.sequenceId();
                            maxReplayedId.set(cursor);
                        }
                    }
                }
                if (batch.size() < replayMaxBatch) {
                    break;
                }
            }
            replayCompleted.set(true);
            scheduleDrain.run();
        }
    }

    @Override
    protected void handleTextMessage(WebSocketSession session, TextMessage message) throws Exception {
        SessionState state = sessions.get(session.getId());
        if (state == null) return;
        JsonNode node = objectMapper.readTree(message.getPayload());
        if ("ack".equals(node.path("action").asText())) {
            String eventId = node.path("eventId").asText();
            String subId = node.has("subscriberId") ? node.get("subscriberId").asText() : state.subscriberId();
            if (subId != null && !subId.isBlank() && !eventId.isBlank()) {
                Map<String, Object> ackRes = hubService.acknowledge(subId, eventId);
                synchronized (session) {
                    if (session.isOpen()) {
                        session.sendMessage(new TextMessage(objectMapper.writeValueAsString(
                                Map.of("type", "ack_confirmed", "data", ackRes))));
                    }
                }
            }
        }
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        SessionState state = sessions.remove(session.getId());
        if (state != null && state.closed().compareAndSet(false, true)) {
            hubService.decrementWs();
            try {
                state.busSubscription().close();
            } catch (Exception ignored) {}
        }
    }

    private void closeQuietly(WebSocketSession session, CloseStatus status) {
        try {
            if (session.isOpen()) {
                session.close(status);
            }
        } catch (Exception ignored) {}
    }
}
