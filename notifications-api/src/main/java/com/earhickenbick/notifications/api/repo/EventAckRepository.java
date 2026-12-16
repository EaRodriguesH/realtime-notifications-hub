package com.earhickenbick.notifications.api.repo;

import com.earhickenbick.notifications.api.domain.EventAckEntity;
import org.springframework.data.jpa.repository.JpaRepository;

public interface EventAckRepository extends JpaRepository<EventAckEntity, Long> {
    boolean existsBySubscriberIdAndEventId(String subscriberId, String eventId);
}
