package com.portfolio.outbox.broker;

@FunctionalInterface
public interface EventConsumer {

    void onMessage(OutboxMessage message);
}
