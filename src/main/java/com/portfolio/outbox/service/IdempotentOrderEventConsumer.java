package com.portfolio.outbox.service;

import com.portfolio.outbox.broker.EventBroker;
import com.portfolio.outbox.broker.EventConsumer;
import com.portfolio.outbox.broker.OutboxMessage;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Component;

@Component
public class IdempotentOrderEventConsumer implements EventConsumer {

    public static final String CONSUMER_NAME = "order-notification-consumer";

    private static final Logger log = LoggerFactory.getLogger(IdempotentOrderEventConsumer.class);

    private final EventBroker eventBroker;
    private final NotificationProcessor notificationProcessor;

    public IdempotentOrderEventConsumer(
            EventBroker eventBroker,
            NotificationProcessor notificationProcessor) {
        this.eventBroker = eventBroker;
        this.notificationProcessor = notificationProcessor;
    }

    @PostConstruct
    void subscribe() {
        eventBroker.subscribe(this);
    }

    @Override
    public void onMessage(OutboxMessage message) {
        try {
            boolean applied = notificationProcessor.processOnce(CONSUMER_NAME, message);
            if (!applied) {
                log.debug("Duplicate event {} ignored by {}", message.eventId(), CONSUMER_NAME);
            }
        } catch (DataIntegrityViolationException ex) {
            log.debug("Concurrent duplicate event {} ignored by {}", message.eventId(), CONSUMER_NAME);
        }
    }
}
