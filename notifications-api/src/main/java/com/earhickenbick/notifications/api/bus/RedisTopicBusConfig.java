package com.earhickenbick.notifications.api.bus;

import com.earhickenbick.notifications.core.NotificationEvent;
import com.earhickenbick.notifications.core.TopicBus;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;

import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

/**
 * Multi-instance Redis Pub/Sub TopicBus enabled when notifications.bus.mode=redis.
 */
@Configuration
@ConditionalOnProperty(name = "notifications.bus.mode", havingValue = "redis")
public class RedisTopicBusConfig {

    @Bean
    public RedisMessageListenerContainer redisMessageListenerContainer(RedisConnectionFactory factory) {
        RedisMessageListenerContainer container = new RedisMessageListenerContainer();
        container.setConnectionFactory(factory);
        return container;
    }

    @Bean
    public TopicBus redisTopicBus(
            StringRedisTemplate redisTemplate,
            RedisMessageListenerContainer container,
            ObjectMapper objectMapper
    ) {
        return new RedisTopicBus(redisTemplate, container, objectMapper);
    }

    static final class RedisTopicBus implements TopicBus {

        private static final String CHANNEL_PREFIX = "notifications:topic:";

        private final StringRedisTemplate redisTemplate;
        private final RedisMessageListenerContainer container;
        private final ObjectMapper objectMapper;
        private final ConcurrentHashMap<String, Set<Consumer<NotificationEvent>>> listeners = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<String, MessageListener> redisBindings = new ConcurrentHashMap<>();

        RedisTopicBus(StringRedisTemplate redisTemplate, RedisMessageListenerContainer container, ObjectMapper objectMapper) {
            this.redisTemplate = redisTemplate;
            this.container = container;
            this.objectMapper = objectMapper;
        }

        @Override
        public AutoCloseable subscribe(String topic, Consumer<NotificationEvent> listener) {
            Set<Consumer<NotificationEvent>> set = listeners.computeIfAbsent(topic, k -> ConcurrentHashMap.newKeySet());
            set.add(listener);
            redisBindings.computeIfAbsent(topic, t -> {
                MessageListener ml = (Message message, byte[] pattern) -> {
                    try {
                        String json = new String(message.getBody(), StandardCharsets.UTF_8);
                        NotificationEvent event = objectMapper.readValue(json, NotificationEvent.class);
                        Set<Consumer<NotificationEvent>> current = listeners.get(t);
                        if (current != null) {
                            for (Consumer<NotificationEvent> c : current) {
                                try { c.accept(event); } catch (Exception ignored) {}
                            }
                        }
                    } catch (Exception ignored) {}
                };
                container.addMessageListener(ml, new ChannelTopic(CHANNEL_PREFIX + t));
                return ml;
            });
            return () -> {
                Set<Consumer<NotificationEvent>> current = listeners.get(topic);
                if (current != null) {
                    current.remove(listener);
                }
            };
        }

        @Override
        public void publish(NotificationEvent event) {
            try {
                String json = objectMapper.writeValueAsString(event);
                redisTemplate.convertAndSend(CHANNEL_PREFIX + event.topic(), json);
            } catch (Exception e) {
                throw new IllegalStateException("Failed to publish event to Redis Pub/Sub", e);
            }
        }

        @Override
        public int subscriberCount(String topic) {
            Set<Consumer<NotificationEvent>> set = listeners.get(topic);
            return set == null ? 0 : set.size();
        }
    }
}
