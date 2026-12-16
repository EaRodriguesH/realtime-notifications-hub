package com.earhickenbick.notifications.api.domain;

import jakarta.persistence.*;
import java.time.Instant;

@Entity
@Table(name = "event_acknowledgements",
       uniqueConstraints = @UniqueConstraint(name = "uq_sub_event_ack", columnNames = {"subscriber_id", "event_id"}))
public class EventAckEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "subscriber_id", nullable = false, length = 120)
    private String subscriberId;

    @Column(name = "event_id", nullable = false, length = 80)
    private String eventId;

    @Column(name = "acked_at", nullable = false, updatable = false)
    private Instant ackedAt;

    public Long getId() { return id; }
    public String getSubscriberId() { return subscriberId; }
    public void setSubscriberId(String subscriberId) { this.subscriberId = subscriberId; }
    public String getEventId() { return eventId; }
    public void setEventId(String eventId) { this.eventId = eventId; }
    public Instant getAckedAt() { return ackedAt; }
    public void setAckedAt(Instant ackedAt) { this.ackedAt = ackedAt; }
}
