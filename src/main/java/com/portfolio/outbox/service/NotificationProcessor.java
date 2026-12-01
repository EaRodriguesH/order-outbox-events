package com.portfolio.outbox.service;

import com.portfolio.outbox.broker.OutboxMessage;
import com.portfolio.outbox.model.OrderNotification;
import com.portfolio.outbox.model.ProcessedEvent;
import com.portfolio.outbox.model.ProcessedEventId;
import com.portfolio.outbox.repository.OrderNotificationRepository;
import com.portfolio.outbox.repository.ProcessedEventRepository;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;

@Component
public class NotificationProcessor {

    private final ProcessedEventRepository processedEventRepository;
    private final OrderNotificationRepository orderNotificationRepository;
    private final Clock clock;

    public NotificationProcessor(
            ProcessedEventRepository processedEventRepository,
            OrderNotificationRepository orderNotificationRepository,
            Clock clock) {
        this.processedEventRepository = processedEventRepository;
        this.orderNotificationRepository = orderNotificationRepository;
        this.clock = clock;
    }

    @Transactional
    public boolean processOnce(String consumerName, OutboxMessage message) {
        ProcessedEventId id = new ProcessedEventId(message.eventId(), consumerName);
        if (processedEventRepository.existsById(id)) {
            return false;
        }

        Instant now = Instant.now(clock).truncatedTo(ChronoUnit.MILLIS);
        processedEventRepository.saveAndFlush(new ProcessedEvent(message.eventId(), consumerName, now));

        String summary = message.eventType() + " for order #" + message.aggregateId();
        orderNotificationRepository.saveAndFlush(new OrderNotification(
                message.eventId(),
                message.aggregateId(),
                message.eventType(),
                summary,
                now));
        return true;
    }
}
