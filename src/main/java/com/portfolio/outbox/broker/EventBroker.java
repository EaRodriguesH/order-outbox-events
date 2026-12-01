package com.portfolio.outbox.broker;

public interface EventBroker {

    void publish(OutboxMessage message);

    void subscribe(EventConsumer consumer);
}
