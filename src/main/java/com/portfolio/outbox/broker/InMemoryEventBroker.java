package com.portfolio.outbox.broker;

import com.portfolio.outbox.config.OutboxProperties;
import org.springframework.stereotype.Component;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * In-process, in-memory broker behind {@link EventBroker}.
 * No external broker (such as Kafka or RabbitMQ) is used.
 */
@Component
public class InMemoryEventBroker implements EventBroker {

    private final List<EventConsumer> consumers = new CopyOnWriteArrayList<>();
    private final Deque<OutboxMessage> history = new ArrayDeque<>();
    private final int maxHistorySize;

    public InMemoryEventBroker(OutboxProperties properties) {
        this.maxHistorySize = Math.max(1, properties.getBroker().getMaxHistorySize());
    }

    @Override
    public void publish(OutboxMessage message) {
        recordHistory(message);
        for (EventConsumer consumer : consumers) {
            consumer.onMessage(message);
        }
    }

    @Override
    public void subscribe(EventConsumer consumer) {
        if (!consumers.contains(consumer)) {
            consumers.add(consumer);
        }
    }

    public synchronized List<OutboxMessage> getHistorySnapshot() {
        return List.copyOf(history);
    }

    public synchronized void clearHistory() {
        history.clear();
    }

    private synchronized void recordHistory(OutboxMessage message) {
        if (history.size() >= maxHistorySize) {
            history.removeFirst();
        }
        history.addLast(message);
    }
}
