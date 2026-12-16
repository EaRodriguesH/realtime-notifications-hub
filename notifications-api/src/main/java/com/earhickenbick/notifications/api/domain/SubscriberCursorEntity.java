package com.earhickenbick.notifications.api.domain;

import jakarta.persistence.*;
import java.time.Instant;

@Entity
@Table(name = "subscriber_cursors",
       uniqueConstraints = @UniqueConstraint(name = "uq_sub_topic", columnNames = {"subscriber_id", "topic"}))
public class SubscriberCursorEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "subscriber_id", nullable = false, length = 120)
    private String subscriberId;

    @Column(nullable = false, length = 100)
    private String topic;

    @Column(name = "last_acked_sequence_id", nullable = false)
    private long lastAckedSequenceId;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    public Long getId() { return id; }
    public String getSubscriberId() { return subscriberId; }
    public void setSubscriberId(String subscriberId) { this.subscriberId = subscriberId; }
    public String getTopic() { return topic; }
    public void setTopic(String topic) { this.topic = topic; }
    public long getLastAckedSequenceId() { return lastAckedSequenceId; }
    public void setLastAckedSequenceId(long lastAckedSequenceId) { this.lastAckedSequenceId = lastAckedSequenceId; }
    public Instant getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(Instant updatedAt) { this.updatedAt = updatedAt; }
}
