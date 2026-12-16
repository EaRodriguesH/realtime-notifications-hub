package com.earhickenbick.notifications.api.service;

import com.earhickenbick.notifications.api.domain.EventAckEntity;
import com.earhickenbick.notifications.api.domain.NotificationEventEntity;
import com.earhickenbick.notifications.api.domain.PublishIdempotencyEntity;
import com.earhickenbick.notifications.api.domain.SubscriberCursorEntity;
import com.earhickenbick.notifications.api.repo.EventAckRepository;
import com.earhickenbick.notifications.api.repo.NotificationEventRepository;
import com.earhickenbick.notifications.api.repo.PublishIdempotencyRepository;
import com.earhickenbick.notifications.api.repo.SubscriberCursorRepository;
import com.earhickenbick.notifications.api.web.ApiExceptionHandler;
import com.earhickenbick.notifications.core.NotificationEvent;
import com.earhickenbick.notifications.core.TopicBus;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

@Service
public class NotificationHubService {

    private static final int TOPIC_LOCK_STRIPES = 256;
    private final ReentrantLock[] topicLocks = new ReentrantLock[TOPIC_LOCK_STRIPES];

    private final NotificationEventRepository eventRepo;
    private final SubscriberCursorRepository cursorRepo;
    private final EventAckRepository ackRepo;
    private final PublishIdempotencyRepository idempotencyRepo;
    private final TopicBus topicBus;
    private final ObjectMapper objectMapper;
    private final TransactionTemplate txTemplate;
    private final TransactionTemplate requiresNewTx;
    private final Clock clock;

    private final AtomicLong publishedCount = new AtomicLong();
    private final AtomicLong deliveredCount = new AtomicLong();
    private final AtomicLong droppedCount = new AtomicLong();
    private final AtomicLong slowConsumerDisconnects = new AtomicLong();
    private final AtomicInteger activeSseConnections = new AtomicInteger();
    private final AtomicInteger activeWsConnections = new AtomicInteger();

    public NotificationHubService(
            NotificationEventRepository eventRepo,
            SubscriberCursorRepository cursorRepo,
            EventAckRepository ackRepo,
            PublishIdempotencyRepository idempotencyRepo,
            TopicBus topicBus,
            ObjectMapper objectMapper,
            PlatformTransactionManager txManager,
            Clock clock
    ) {
        this.eventRepo = eventRepo;
        this.cursorRepo = cursorRepo;
        this.ackRepo = ackRepo;
        this.idempotencyRepo = idempotencyRepo;
        this.topicBus = topicBus;
        this.objectMapper = objectMapper;
        this.txTemplate = new TransactionTemplate(txManager);
        this.requiresNewTx = new TransactionTemplate(txManager);
        this.requiresNewTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.clock = clock;
        for (int i = 0; i < TOPIC_LOCK_STRIPES; i++) {
            this.topicLocks[i] = new ReentrantLock();
        }
    }

    public record PublishResult(NotificationEvent event, boolean replayed) {}

    public PublishResult publish(String topic, String type, Map<String, Object> payload, String idempotencyKey) {
        validateTopic(topic);
        validateEventType(type);
        String payloadJson = toJson(payload == null ? Map.of() : payload);
        String reqHash = sha256(topic + "|" + type + "|" + payloadJson);

        if (idempotencyKey != null && !idempotencyKey.isBlank()) {
            PublishIdempotencyEntity existing = idempotencyRepo.findByIdemKey(idempotencyKey.trim()).orElse(null);
            if (existing != null) {
                return handleReplay(existing, reqHash);
            }
        }

        // N2: Serialize DB commit + bus fan-out per topic so sequenceId is strictly monotonic in commit order
        ReentrantLock topicLock = topicLocks[Math.floorMod(topic.hashCode(), TOPIC_LOCK_STRIPES)];
        topicLock.lock();
        try {
            if (idempotencyKey != null && !idempotencyKey.isBlank()) {
                PublishIdempotencyEntity existing = idempotencyRepo.findByIdemKey(idempotencyKey.trim()).orElse(null);
                if (existing != null) {
                    return handleReplay(existing, reqHash);
                }
            }

            PublishResult result;
            try {
                result = txTemplate.execute(status -> {
                    Instant now = clock.instant().truncatedTo(ChronoUnit.MILLIS);
                    NotificationEventEntity entity = new NotificationEventEntity();
                    entity.setEventId("evt_" + UUID.randomUUID().toString().replace("-", "").substring(0, 18));
                    entity.setTopic(topic);
                    entity.setEventType(type);
                    entity.setPayloadJson(payloadJson);
                    entity.setCreatedAt(now);
                    entity = eventRepo.saveAndFlush(entity);

                    if (idempotencyKey != null && !idempotencyKey.isBlank()) {
                        PublishIdempotencyEntity idem = new PublishIdempotencyEntity();
                        idem.setIdemKey(idempotencyKey.trim());
                        idem.setRequestHash(reqHash);
                        idem.setEventId(entity.getEventId());
                        idem.setSequenceId(entity.getId());
                        idem.setCreatedAt(now);
                        idempotencyRepo.saveAndFlush(idem);
                    }
                    return new PublishResult(toDomain(entity), false);
                });
            } catch (DataIntegrityViolationException race) {
                if (idempotencyKey != null && !idempotencyKey.isBlank()) {
                    PublishIdempotencyEntity winner = idempotencyRepo.findByIdemKey(idempotencyKey.trim())
                            .orElseThrow(() -> race);
                    return handleReplay(winner, reqHash);
                }
                throw race;
            }

            // Fan-out ONLY after DB transaction commits (still inside per-topic lock so order matches DB sequence)
            if (result != null && !result.replayed()) {
                publishedCount.incrementAndGet();
                topicBus.publish(result.event());
            }
            return result;
        } finally {
            topicLock.unlock();
        }
    }

    @Transactional(readOnly = true)
    public List<NotificationEvent> replayAfter(String topic, long afterSequenceId, int limit) {
        validateTopic(topic);
        int bounded = Math.max(1, Math.min(limit, 500));
        return eventRepo.findByTopicAfterId(topic, Math.max(0L, afterSequenceId), PageRequest.of(0, bounded))
                .stream()
                .map(this::toDomain)
                .toList();
    }

    public Map<String, Object> acknowledge(String subscriberId, String eventId) {
        NotificationEventEntity event = eventRepo.findByEventId(eventId)
                .orElseThrow(() -> new ApiExceptionHandler.NotFoundException("Event not found: " + eventId));
        Instant now = clock.instant().truncatedTo(ChronoUnit.MILLIS);

        // N5: Race-safe ACK insert in REQUIRES_NEW so concurrent ACKs never mark outer tx rollback-only
        boolean newlyAcked = false;
        if (!ackRepo.existsBySubscriberIdAndEventId(subscriberId, eventId)) {
            try {
                newlyAcked = Boolean.TRUE.equals(requiresNewTx.execute(status -> {
                    EventAckEntity ack = new EventAckEntity();
                    ack.setSubscriberId(subscriberId);
                    ack.setEventId(eventId);
                    ack.setAckedAt(now);
                    ackRepo.saveAndFlush(ack);
                    return true;
                }));
            } catch (DataIntegrityViolationException duplicate) {
                newlyAcked = false;
            }
        }

        // N5: Race-safe cursor upsert in REQUIRES_NEW with retry on unique constraint race
        long lastAckedSeq = upsertCursorIdempotently(subscriberId, event.getTopic(), event.getId(), now);

        return Map.of(
                "subscriberId", subscriberId,
                "eventId", eventId,
                "sequenceId", event.getId(),
                "newlyAcked", newlyAcked,
                "lastAckedSequenceId", lastAckedSeq
        );
    }

    private long upsertCursorIdempotently(String subscriberId, String topic, long sequenceId, Instant now) {
        for (int attempt = 0; attempt < 3; attempt++) {
            try {
                Long result = requiresNewTx.execute(status -> {
                    SubscriberCursorEntity cursor = cursorRepo.findBySubscriberIdAndTopic(subscriberId, topic)
                            .orElseGet(() -> {
                                SubscriberCursorEntity c = new SubscriberCursorEntity();
                                c.setSubscriberId(subscriberId);
                                c.setTopic(topic);
                                c.setLastAckedSequenceId(0L);
                                c.setUpdatedAt(now);
                                return c;
                            });
                    if (sequenceId > cursor.getLastAckedSequenceId()) {
                        cursor.setLastAckedSequenceId(sequenceId);
                        cursor.setUpdatedAt(now);
                        cursorRepo.saveAndFlush(cursor);
                    }
                    return cursor.getLastAckedSequenceId();
                });
                return result == null ? sequenceId : result;
            } catch (DataIntegrityViolationException race) {
                // Concurrent first insert on (subscriber_id, topic); retry update on next iteration
            }
        }
        return cursorRepo.findBySubscriberIdAndTopic(subscriberId, topic)
                .map(SubscriberCursorEntity::getLastAckedSequenceId)
                .orElse(sequenceId);
    }

    @Transactional(readOnly = true)
    public List<NotificationEvent> getUndelivered(String subscriberId, String topic, int limit) {
        validateTopic(topic);
        int bounded = Math.max(1, Math.min(limit, 500));
        // N6: Compute undelivered from actual per-event ACKs so ACKing event #2 never hides un-acked event #1
        return eventRepo.findUnackedByTopicForSubscriber(topic, subscriberId, PageRequest.of(0, bounded))
                .stream()
                .map(this::toDomain)
                .toList();
    }

    public TopicBus getTopicBus() {
        return topicBus;
    }

    public void recordDelivered() { deliveredCount.incrementAndGet(); }
    public void recordDropped() { droppedCount.incrementAndGet(); }
    public void recordSlowConsumerDisconnect() { slowConsumerDisconnects.incrementAndGet(); }
    public void incrementSse() { activeSseConnections.incrementAndGet(); }
    public void decrementSse() { activeSseConnections.decrementAndGet(); }
    public void incrementWs() { activeWsConnections.incrementAndGet(); }
    public void decrementWs() { activeWsConnections.decrementAndGet(); }

    public Map<String, Object> getStats() {
        return Map.of(
                "publishedCount", publishedCount.get(),
                "deliveredCount", deliveredCount.get(),
                "droppedCount", droppedCount.get(),
                "slowConsumerDisconnects", slowConsumerDisconnects.get(),
                "activeSseConnections", activeSseConnections.get(),
                "activeWsConnections", activeWsConnections.get()
        );
    }

    private PublishResult handleReplay(PublishIdempotencyEntity existing, String reqHash) {
        if (!existing.getRequestHash().equals(reqHash)) {
            throw new ApiExceptionHandler.ConflictException("Idempotency-Key reused with different event payload");
        }
        NotificationEventEntity entity = eventRepo.findByEventId(existing.getEventId())
                .orElseThrow(() -> new ApiExceptionHandler.NotFoundException("Original event not found"));
        return new PublishResult(toDomain(entity), true);
    }

    private NotificationEvent toDomain(NotificationEventEntity e) {
        return new NotificationEvent(e.getId(), e.getEventId(), e.getTopic(), e.getEventType(), e.getPayloadJson(), e.getCreatedAt());
    }

    public static void validateTopic(String topic) {
        if (topic == null || !topic.matches("^[a-zA-Z0-9][a-zA-Z0-9._-]{0,99}$")) {
            throw new ApiExceptionHandler.BadRequestException("Invalid topic name: " + topic);
        }
    }

    public static void validateEventType(String type) {
        if (type == null || !type.matches("^[a-zA-Z0-9][a-zA-Z0-9._-]{0,79}$")) {
            throw new ApiExceptionHandler.BadRequestException("Invalid event type: must match ^[a-zA-Z0-9][a-zA-Z0-9._-]{0,79}$");
        }
    }

    private String toJson(Object value) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to serialize JSON", e);
        }
    }

    private static String sha256(String input) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(md.digest(input.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }
}
