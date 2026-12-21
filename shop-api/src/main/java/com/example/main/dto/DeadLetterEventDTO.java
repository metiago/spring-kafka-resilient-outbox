package com.example.main.dto;

import com.example.main.model.DeadLetterEvent;
import java.time.Instant;
import java.util.UUID;

public record DeadLetterEventDTO(
        UUID id,
        String originalTopic,
        String dltTopic,
        String messageKey,
        String payload,
        String exceptionMessage,
        String status,
        Instant createdAt,
        Instant resolvedAt) {

    public static DeadLetterEventDTO from(DeadLetterEvent event) {
        return new DeadLetterEventDTO(
                event.getId(),
                event.getOriginalTopic(),
                event.getDltTopic(),
                event.getMessageKey(),
                event.getPayload(),
                event.getExceptionMessage(),
                event.getStatus(),
                event.getCreatedAt(),
                event.getResolvedAt());
    }
}
