package com.earhickenbick.notifications.core;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class NotificationsCoreTest {

    private static NotificationEvent evt(long seq) {
        return new NotificationEvent(seq, "evt-" + seq, "orders", "ORDER_CREATED", "{}", Instant.now());
    }

    @Test
    void boundedBufferDropOldestKeepsNewestWithinCapacity() {
        var buf = new BoundedSubscriberBuffer(3, BackpressurePolicy.DROP_OLDEST);
        assertThat(buf.offer(evt(1))).isEqualTo(BoundedSubscriberBuffer.OfferOutcome.ENQUEUED);
        assertThat(buf.offer(evt(2))).isEqualTo(BoundedSubscriberBuffer.OfferOutcome.ENQUEUED);
        assertThat(buf.offer(evt(3))).isEqualTo(BoundedSubscriberBuffer.OfferOutcome.ENQUEUED);
        assertThat(buf.offer(evt(4))).isEqualTo(BoundedSubscriberBuffer.OfferOutcome.DROPPED_OLDEST_AND_ENQUEUED);
        assertThat(buf.offer(evt(5))).isEqualTo(BoundedSubscriberBuffer.OfferOutcome.DROPPED_OLDEST_AND_ENQUEUED);

        assertThat(buf.getDroppedCount()).isEqualTo(2);
        List<NotificationEvent> drained = buf.drain(10);
        assertThat(drained).extracting(NotificationEvent::sequenceId).containsExactly(3L, 4L, 5L);
    }

    @Test
    void boundedBufferDisconnectsSlowConsumerWhenFull() {
        var buf = new BoundedSubscriberBuffer(2, BackpressurePolicy.DISCONNECT_SLOW_CONSUMER);
        assertThat(buf.offer(evt(1))).isEqualTo(BoundedSubscriberBuffer.OfferOutcome.ENQUEUED);
        assertThat(buf.offer(evt(2))).isEqualTo(BoundedSubscriberBuffer.OfferOutcome.ENQUEUED);
        assertThat(buf.offer(evt(3))).isEqualTo(BoundedSubscriberBuffer.OfferOutcome.SLOW_CONSUMER_DISCONNECT);
        assertThat(buf.isDisconnected()).isTrue();
        assertThat(buf.size()).isZero();
    }

    @Test
    void clientDeduplicatorFiltersDuplicatesWithBoundedLru() {
        var dedupe = new ClientDeduplicator(3);
        assertThat(dedupe.acceptIfNew("e1")).isTrue();
        assertThat(dedupe.acceptIfNew("e1")).isFalse();
        assertThat(dedupe.acceptIfNew("e2")).isTrue();
        assertThat(dedupe.acceptIfNew("e3")).isTrue();
        assertThat(dedupe.acceptIfNew("e4")).isTrue(); // evicts e1
        assertThat(dedupe.trackedCount()).isEqualTo(3);
        assertThat(dedupe.acceptIfNew("e1")).isTrue();
    }

    @Test
    void inMemoryTopicBusIsolatesFailingListeners() throws Exception {
        var bus = new TopicBus.InMemory();
        AtomicInteger received = new AtomicInteger();
        var sub1 = bus.subscribe("orders", e -> { throw new RuntimeException("boom"); });
        var sub2 = bus.subscribe("orders", e -> received.incrementAndGet());

        bus.publish(evt(1));
        assertThat(received.get()).isEqualTo(1);
        assertThat(bus.subscriberCount("orders")).isEqualTo(2);

        sub1.close();
        sub2.close();
        assertThat(bus.subscriberCount("orders")).isZero();
    }
}
