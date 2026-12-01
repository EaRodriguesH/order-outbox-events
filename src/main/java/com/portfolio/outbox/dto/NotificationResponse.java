package com.portfolio.outbox.dto;

import com.portfolio.outbox.model.OrderNotification;

import java.time.Instant;

public record NotificationResponse(
        Long id,
        String eventId,
        Long orderId,
        String eventType,
        String summary,
        Instant createdAt
) {
    public static NotificationResponse from(OrderNotification notification) {
        return new NotificationResponse(
                notification.getId(),
                notification.getEventId(),
                notification.getOrderId(),
                notification.getEventType(),
                notification.getSummary(),
                notification.getCreatedAt()
        );
    }
}
