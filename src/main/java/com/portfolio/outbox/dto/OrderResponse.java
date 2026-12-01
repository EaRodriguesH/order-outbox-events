package com.portfolio.outbox.dto;

import com.portfolio.outbox.model.Order;
import com.portfolio.outbox.model.OrderStatus;

import java.time.Instant;

public record OrderResponse(
        Long id,
        String customerName,
        String currency,
        long totalCents,
        OrderStatus status,
        Instant createdAt,
        Instant updatedAt
) {
    public static OrderResponse from(Order order) {
        return new OrderResponse(
                order.getId(),
                order.getCustomerName(),
                order.getCurrency(),
                order.getTotalCents(),
                order.getStatus(),
                order.getCreatedAt(),
                order.getUpdatedAt()
        );
    }
}
