package com.earhickenbick.notifications.api.repo;

import com.earhickenbick.notifications.api.domain.NotificationEventEntity;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.Optional;

public interface NotificationEventRepository extends JpaRepository<NotificationEventEntity, Long> {
    Optional<NotificationEventEntity> findByEventId(String eventId);

    @Query("SELECT e FROM NotificationEventEntity e WHERE e.topic = :topic AND e.id > :afterId ORDER BY e.id ASC")
    List<NotificationEventEntity> findByTopicAfterId(@Param("topic") String topic, @Param("afterId") long afterId, Pageable pageable);

    @Query("""
           SELECT e FROM NotificationEventEntity e
           WHERE e.topic = :topic
             AND NOT EXISTS (
               SELECT 1 FROM EventAckEntity a
               WHERE a.subscriberId = :subscriberId AND a.eventId = e.eventId
             )
           ORDER BY e.id ASC
           """)
    List<NotificationEventEntity> findUnackedByTopicForSubscriber(
            @Param("topic") String topic,
            @Param("subscriberId") String subscriberId,
            Pageable pageable);
}
