CREATE TABLE notification_events (
    id BIGSERIAL PRIMARY KEY,
    event_id VARCHAR(80) NOT NULL UNIQUE,
    topic VARCHAR(100) NOT NULL,
    event_type VARCHAR(80) NOT NULL,
    payload_json TEXT NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE INDEX idx_notif_topic_id ON notification_events(topic, id);

CREATE TABLE subscriber_cursors (
    id BIGSERIAL PRIMARY KEY,
    subscriber_id VARCHAR(120) NOT NULL,
    topic VARCHAR(100) NOT NULL,
    last_acked_sequence_id BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT uq_sub_topic UNIQUE (subscriber_id, topic)
);

CREATE TABLE event_acknowledgements (
    id BIGSERIAL PRIMARY KEY,
    subscriber_id VARCHAR(120) NOT NULL,
    event_id VARCHAR(80) NOT NULL,
    acked_at TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT uq_sub_event_ack UNIQUE (subscriber_id, event_id)
);

CREATE TABLE publish_idempotency (
    id BIGSERIAL PRIMARY KEY,
    idem_key VARCHAR(120) NOT NULL UNIQUE,
    request_hash VARCHAR(64) NOT NULL,
    event_id VARCHAR(80) NOT NULL,
    sequence_id BIGINT NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL
);
