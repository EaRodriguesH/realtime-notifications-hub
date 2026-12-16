package com.earhickenbick.notifications.api.stream;

import com.earhickenbick.notifications.api.service.NotificationHubService;
import com.earhickenbick.notifications.core.BackpressurePolicy;
import com.earhickenbick.notifications.core.BoundedSubscriberBuffer;
import com.earhickenbick.notifications.core.NotificationEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Manages SSE connections with paginated gapless Last-Event-ID resume and bounded per-connection backpressure.
 */
@Component
public class SseSubscriptionManager {

    private final NotificationHubService hubService;
    private final ObjectMapper objectMapper;
    private final int defaultMaxBuffer;
    private final BackpressurePolicy defaultPolicy;
    private final int replayMaxBatch;
    private final ExecutorService senderExecutor = Executors.newVirtualThreadPerTaskExecutor();
    private final Set<SseEmitter> activeEmitters = ConcurrentHashMap.newKeySet();

    @EventListener(ContextClosedEvent.class)
    @PreDestroy
    public void shutdown() {
        for (SseEmitter emitter : activeEmitters) {
            try { emitter.complete(); } catch (Exception ignored) {}
        }
        activeEmitters.clear();
        senderExecutor.shutdownNow();
    }

    public SseSubscriptionManager(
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

    public SseEmitter openStream(String topic, Long lastEventId, Integer bufferSizeOverride, BackpressurePolicy policyOverride) {
        NotificationHubService.validateTopic(topic);
        int capacity = bufferSizeOverride != null ? Math.max(1, Math.min(bufferSizeOverride, 1024)) : defaultMaxBuffer;
        BackpressurePolicy policy = policyOverride != null ? policyOverride : defaultPolicy;

        SseEmitter emitter = new SseEmitter(0L);
        BoundedSubscriberBuffer buffer = new BoundedSubscriberBuffer(capacity, policy);
        AtomicBoolean closed = new AtomicBoolean(false);
        AtomicBoolean draining = new AtomicBoolean(false);
        // N2: Hold live drain until paginated replay finishes so Last-Event-ID never jumps over unsent events
        boolean needsReplay = lastEventId != null && lastEventId >= 0;
        AtomicBoolean replayCompleted = new AtomicBoolean(!needsReplay);
        AtomicLong maxReplayedId = new AtomicLong(needsReplay ? lastEventId : 0L);

        hubService.incrementSse();
        activeEmitters.add(emitter);

        final AutoCloseable[] subscriptionHolder = new AutoCloseable[1];
        Runnable cleanup = () -> {
            if (closed.compareAndSet(false, true)) {
                activeEmitters.remove(emitter);
                hubService.decrementSse();
                try {
                    if (subscriptionHolder[0] != null) {
                        subscriptionHolder[0].close();
                    }
                } catch (Exception ignored) {}
            }
        };

        Runnable scheduleDrain = () -> {
            if (!replayCompleted.get()) {
                return;
            }
            if (draining.compareAndSet(false, true)) {
                senderExecutor.execute(() -> {
                    try {
                        while (!closed.get()) {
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
                            sendSse(emitter, next);
                            hubService.recordDelivered();
                        }
                    } catch (Exception ex) {
                        cleanup.run();
                        emitter.completeWithError(ex);
                    }
                });
            }
        };

        // 1. Subscribe FIRST so live events during DB replay are buffered (zero gap)
        subscriptionHolder[0] = hubService.getTopicBus().subscribe(topic, event -> {
            if (closed.get()) return;
            var outcome = buffer.offer(event);
            if (outcome == BoundedSubscriberBuffer.OfferOutcome.DROPPED_OLDEST_AND_ENQUEUED) {
                hubService.recordDropped();
            } else if (outcome == BoundedSubscriberBuffer.OfferOutcome.SLOW_CONSUMER_DISCONNECT) {
                hubService.recordSlowConsumerDisconnect();
                cleanup.run();
                emitter.complete();
                return;
            }
            if (replayCompleted.get()) {
                scheduleDrain.run();
            }
        });

        emitter.onCompletion(cleanup);
        emitter.onTimeout(() -> { cleanup.run(); emitter.complete(); });
        emitter.onError(e -> cleanup.run());

        // 2. N1+N2: Paginate replay until reaching the end of persisted events, then enable live drain
        if (needsReplay) {
            senderExecutor.execute(() -> {
                try {
                    long cursor = lastEventId;
                    while (!closed.get()) {
                        List<NotificationEvent> batch = hubService.replayAfter(topic, cursor, replayMaxBatch);
                        if (batch.isEmpty()) {
                            break;
                        }
                        for (NotificationEvent ev : batch) {
                            if (closed.get()) return;
                            sendSse(emitter, ev);
                            hubService.recordDelivered();
                            cursor = ev.sequenceId();
                            maxReplayedId.set(cursor);
                        }
                        if (batch.size() < replayMaxBatch) {
                            break;
                        }
                    }
                    replayCompleted.set(true);
                    scheduleDrain.run();
                } catch (Exception ex) {
                    cleanup.run();
                    emitter.completeWithError(ex);
                }
            });
        }

        return emitter;
    }

    private void sendSse(SseEmitter emitter, NotificationEvent event) throws IOException {
        String json = objectMapper.writeValueAsString(event);
        emitter.send(SseEmitter.event()
                .id(String.valueOf(event.sequenceId()))
                .name(event.type())
                .data(json));
    }
}
