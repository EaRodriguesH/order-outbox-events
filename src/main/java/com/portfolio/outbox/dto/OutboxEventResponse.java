package com.portfolio.outbox.dto;

import com.portfolio.outbox.model.OutboxEvent;
import com.portfolio.outbox.model.OutboxStatus;

import java.time.Instant;

public record OutboxEventResponse(
        Long id,
        String eventId,
        String aggregateType,
        Long aggregateId,
        String eventType,
        OutboxStatus status,
        int attemptCount,
        int maxAttempts,
        Instant nextAttemptAt,
        String claimedBy,
        Instant publishedAt,
        String lastError,
        Instant createdAt
) {
    public static OutboxEventResponse from(OutboxEvent event) {
        return new OutboxEventResponse(
                event.getId(),
                event.getEventId(),
                event.getAggregateType(),
                event.getAggregateId(),
                event.getEventType(),
                event.getStatus(),
                event.getAttemptCount(),
                event.getMaxAttempts(),
                event.getNextAttemptAt(),
                event.getClaimedBy(),
                event.getPublishedAt(),
                event.getLastError(),
                event.getCreatedAt()
        );
    }
}
