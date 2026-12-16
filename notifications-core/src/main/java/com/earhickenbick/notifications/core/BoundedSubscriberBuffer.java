package com.earhickenbick.notifications.core;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Bounded per-connection buffer protecting the hub from slow consumers (backpressure).
 * Thread-safe; enforces strict memory cap per subscriber.
 */
public final class BoundedSubscriberBuffer {

    public enum OfferOutcome {
        ENQUEUED,
        DROPPED_OLDEST_AND_ENQUEUED,
        SLOW_CONSUMER_DISCONNECT
    }

    private final int maxCapacity;
    private final BackpressurePolicy policy;
    private final ArrayDeque<NotificationEvent> queue;
    private long droppedCount = 0;
    private boolean disconnected = false;

    public BoundedSubscriberBuffer(int maxCapacity, BackpressurePolicy policy) {
        if (maxCapacity < 1) {
            throw new IllegalArgumentException("maxCapacity must be >= 1");
        }
        this.maxCapacity = maxCapacity;
        this.policy = Objects.requireNonNull(policy, "policy must not be null");
        this.queue = new ArrayDeque<>(Math.min(maxCapacity, 64));
    }

    public synchronized OfferOutcome offer(NotificationEvent event) {
        Objects.requireNonNull(event, "event must not be null");
        if (disconnected) {
            return OfferOutcome.SLOW_CONSUMER_DISCONNECT;
        }
        if (queue.size() < maxCapacity) {
            queue.addLast(event);
            return OfferOutcome.ENQUEUED;
        }
        if (policy == BackpressurePolicy.DROP_OLDEST) {
            queue.pollFirst();
            droppedCount++;
            queue.addLast(event);
            return OfferOutcome.DROPPED_OLDEST_AND_ENQUEUED;
        }
        disconnected = true;
        queue.clear();
        return OfferOutcome.SLOW_CONSUMER_DISCONNECT;
    }

    public synchronized List<NotificationEvent> drain(int maxItems) {
        int count = Math.min(maxItems, queue.size());
        List<NotificationEvent> out = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            out.add(queue.pollFirst());
        }
        return out;
    }

    public synchronized NotificationEvent poll() {
        return queue.pollFirst();
    }

    public synchronized int size() {
        return queue.size();
    }

    public synchronized long getDroppedCount() {
        return droppedCount;
    }

    public synchronized boolean isDisconnected() {
        return disconnected;
    }

    public int getMaxCapacity() {
        return maxCapacity;
    }

    public BackpressurePolicy getPolicy() {
        return policy;
    }
}
