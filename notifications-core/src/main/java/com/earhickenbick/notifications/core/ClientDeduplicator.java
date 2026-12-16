package com.earhickenbick.notifications.core;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Bounded LRU deduplicator for at-least-once notification consumers.
 * Returns true on first sight of an eventId, false on duplicate deliveries.
 */
public final class ClientDeduplicator {

    private final Map<String, Boolean> seen;

    public ClientDeduplicator(int maxEntries) {
        if (maxEntries < 1) {
            throw new IllegalArgumentException("maxEntries must be >= 1");
        }
        this.seen = Collections.synchronizedMap(new LinkedHashMap<>(Math.min(maxEntries, 128), 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
                return size() > maxEntries;
            }
        });
    }

    public boolean acceptIfNew(String eventId) {
        synchronized (seen) {
            if (seen.containsKey(eventId)) {
                return false;
            }
            seen.put(eventId, Boolean.TRUE);
            return true;
        }
    }

    public int trackedCount() {
        return seen.size();
    }
}
