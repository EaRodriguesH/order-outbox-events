package com.portfolio.outbox.service;

import com.portfolio.outbox.broker.OutboxMessage;
import com.portfolio.outbox.model.OutboxEvent;

import java.time.Instant;

public record ClaimedOutboxEvent(
        Long id,
        String eventId,
        String aggregateType,
        Long aggregateId,
        String eventType,
        String payloadJson,
        Instant createdAt
) {
    public static ClaimedOutboxEvent from(OutboxEvent event) {
        return new ClaimedOutboxEvent(
                event.getId(),
                event.getEventId(),
                event.getAggregateType(),
                event.getAggregateId(),
                event.getEventType(),
                event.getPayloadJson(),
                event.getCreatedAt()
        );
    }

    public OutboxMessage toMessage() {
        return new OutboxMessage(eventId, aggregateType, aggregateId, eventType, payloadJson, createdAt);
    }
}
