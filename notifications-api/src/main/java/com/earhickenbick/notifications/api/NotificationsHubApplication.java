package com.earhickenbick.notifications.api;

import com.earhickenbick.notifications.core.TopicBus;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.data.web.config.EnableSpringDataWebSupport;

import java.time.Clock;

@SpringBootApplication
@EnableSpringDataWebSupport(pageSerializationMode = EnableSpringDataWebSupport.PageSerializationMode.VIA_DTO)
public class NotificationsHubApplication {

    public static void main(String[] args) {
        SpringApplication.run(NotificationsHubApplication.class, args);
    }

    @Bean
    public Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    @ConditionalOnProperty(name = "notifications.bus.mode", havingValue = "memory", matchIfMissing = true)
    public TopicBus inMemoryTopicBus() {
        return new TopicBus.InMemory();
    }
}
