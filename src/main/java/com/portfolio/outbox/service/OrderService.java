package com.portfolio.outbox.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.portfolio.outbox.config.OutboxProperties;
import com.portfolio.outbox.dto.CreateOrderRequest;
import com.portfolio.outbox.dto.OrderResponse;
import com.portfolio.outbox.exception.InvalidOrderStateException;
import com.portfolio.outbox.exception.InvalidRequestException;
import com.portfolio.outbox.exception.ResourceNotFoundException;
import com.portfolio.outbox.model.Order;
import com.portfolio.outbox.model.OrderStatus;
import com.portfolio.outbox.model.OutboxEvent;
import com.portfolio.outbox.repository.OrderRepository;
import com.portfolio.outbox.repository.OutboxEventRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Currency;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

@Service
public class OrderService {

    private static final String AGGREGATE_TYPE = "ORDER";

    private final OrderRepository orderRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;
    private final OutboxProperties properties;
    private final Clock clock;

    public OrderService(
            OrderRepository orderRepository,
            OutboxEventRepository outboxEventRepository,
            ObjectMapper objectMapper,
            OutboxProperties properties,
            Clock clock) {
        this.orderRepository = orderRepository;
        this.outboxEventRepository = outboxEventRepository;
        this.objectMapper = objectMapper;
        this.properties = properties;
        this.clock = clock;
    }

    @Transactional
    public OrderResponse createOrder(CreateOrderRequest request) {
        validateIsoCurrency(request.currency());
        Instant now = Instant.now(clock).truncatedTo(ChronoUnit.MILLIS);

        Order order = orderRepository.save(
                new Order(request.customerName(), request.currency(), request.totalCents(), now));

        enqueueEvent(order, "ORDER_CREATED", now);
        return OrderResponse.from(order);
    }

    @Transactional
    public OrderResponse cancelOrder(Long orderId) {
        Order order = orderRepository.findByIdForUpdate(orderId)
                .orElseThrow(() -> new ResourceNotFoundException("Order not found: " + orderId));
        if (order.getStatus() == OrderStatus.CANCELLED) {
            throw new InvalidOrderStateException("Order is already cancelled: " + orderId);
        }

        Instant now = Instant.now(clock).truncatedTo(ChronoUnit.MILLIS);
        order.cancel(now);
        orderRepository.save(order);

        enqueueEvent(order, "ORDER_CANCELLED", now);
        return OrderResponse.from(order);
    }

    @Transactional(readOnly = true)
    public OrderResponse getOrder(Long orderId) {
        Order order = orderRepository.findById(orderId)
                .orElseThrow(() -> new ResourceNotFoundException("Order not found: " + orderId));
        return OrderResponse.from(order);
    }

    private void enqueueEvent(Order order, String eventType, Instant now) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("orderId", order.getId());
        payload.put("customerName", order.getCustomerName());
        payload.put("currency", order.getCurrency());
        payload.put("totalCents", order.getTotalCents());
        payload.put("status", order.getStatus().name());
        payload.put("occurredAt", now.toString());

        String json;
        try {
            json = objectMapper.writeValueAsString(payload);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize outbox payload", ex);
        }

        outboxEventRepository.save(new OutboxEvent(
                UUID.randomUUID().toString(),
                AGGREGATE_TYPE,
                order.getId(),
                eventType,
                json,
                properties.getRelay().getMaxAttempts(),
                now));
    }

    private void validateIsoCurrency(String currency) {
        try {
            Currency.getInstance(currency);
        } catch (IllegalArgumentException ex) {
            throw new InvalidRequestException("Unsupported ISO-4217 currency code: " + currency);
        }
    }
}
