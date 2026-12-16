package com.earhickenbick.notifications.core;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

public interface TopicBus {

    AutoCloseable subscribe(String topic, Consumer<NotificationEvent> listener);

    void publish(NotificationEvent event);

    int subscriberCount(String topic);

    final class InMemory implements TopicBus {

        private final ConcurrentHashMap<String, Set<Consumer<NotificationEvent>>> topics = new ConcurrentHashMap<>();

        @Override
        public AutoCloseable subscribe(String topic, Consumer<NotificationEvent> listener) {
            Set<Consumer<NotificationEvent>> set = topics.computeIfAbsent(topic, k -> ConcurrentHashMap.newKeySet());
            set.add(listener);
            return () -> {
                Set<Consumer<NotificationEvent>> current = topics.get(topic);
                if (current != null) {
                    current.remove(listener);
                }
            };
        }

        @Override
        public void publish(NotificationEvent event) {
            Set<Consumer<NotificationEvent>> listeners = topics.get(event.topic());
            if (listeners == null || listeners.isEmpty()) {
                return;
            }
            for (Consumer<NotificationEvent> listener : listeners) {
                try {
                    listener.accept(event);
                } catch (Exception ignored) {
                    // Individual listener errors must never block fan-out to healthy subscribers
                }
            }
        }

        @Override
        public int subscriberCount(String topic) {
            Set<Consumer<NotificationEvent>> listeners = topics.get(topic);
            return listeners == null ? 0 : listeners.size();
        }
    }
}
