package com.example.main.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "dead_letter_events")
public class DeadLetterEvent {

    @Id
    private UUID id;

    @Column(name = "original_topic", nullable = false, length = 128)
    private String originalTopic;

    @Column(name = "dlt_topic", nullable = false, length = 128)
    private String dltTopic;

    @Column(name = "message_key", length = 128)
    private String messageKey;

    @Column(name = "payload", nullable = false, columnDefinition = "text")
    private String payload;

    @Column(name = "exception_message", columnDefinition = "text")
    private String exceptionMessage;

    @Column(name = "status", nullable = false, length = 20)
    private String status;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "resolved_at")
    private Instant resolvedAt;

    protected DeadLetterEvent() {}

    public DeadLetterEvent(
            String originalTopic, String dltTopic, String messageKey, String payload, String exceptionMessage) {
        this.id = UUID.randomUUID();
        this.originalTopic = originalTopic;
        this.dltTopic = dltTopic;
        this.messageKey = messageKey;
        this.payload = payload;
        this.exceptionMessage = exceptionMessage;
        this.status = DeadLetterStatus.UNRESOLVED;
        this.createdAt = Instant.now();
    }

    public UUID getId() {
        return id;
    }

    public String getOriginalTopic() {
        return originalTopic;
    }

    public String getDltTopic() {
        return dltTopic;
    }

    public String getMessageKey() {
        return messageKey;
    }

    public String getPayload() {
        return payload;
    }

    public String getExceptionMessage() {
        return exceptionMessage;
    }

    public String getStatus() {
        return status;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getResolvedAt() {
        return resolvedAt;
    }

    public void markRetried(Instant resolvedAt) {
        this.status = DeadLetterStatus.RETRIED;
        this.resolvedAt = resolvedAt;
    }

    public void markDiscarded(Instant resolvedAt) {
        this.status = DeadLetterStatus.DISCARDED;
        this.resolvedAt = resolvedAt;
    }
}
