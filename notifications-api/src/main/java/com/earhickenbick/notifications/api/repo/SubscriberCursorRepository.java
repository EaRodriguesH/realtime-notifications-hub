package com.earhickenbick.notifications.api.repo;

import com.earhickenbick.notifications.api.domain.EventAckEntity;
import com.earhickenbick.notifications.api.domain.PublishIdempotencyEntity;
import com.earhickenbick.notifications.api.domain.SubscriberCursorEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;

public interface SubscriberCursorRepository extends JpaRepository<SubscriberCursorEntity, Long> {
    Optional<SubscriberCursorEntity> findBySubscriberIdAndTopic(String subscriberId, String topic);
}
