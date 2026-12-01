package com.portfolio.outbox.broker;

import java.time.Instant;

public record OutboxMessage(
        String eventId,
        String aggregateType,
        Long aggregateId,
        String eventType,
        String payloadJson,
        Instant occurredAt
) {
}
