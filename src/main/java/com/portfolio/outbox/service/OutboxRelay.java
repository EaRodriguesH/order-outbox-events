package com.portfolio.outbox.service;

import com.portfolio.outbox.broker.EventBroker;
import com.portfolio.outbox.config.OutboxProperties;
import com.portfolio.outbox.dto.RelayCycleResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;

@Service
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final OutboxClaimStore claimStore;
    private final EventBroker eventBroker;
    private final OutboxProperties properties;
    private final Clock clock;
    private final String instanceId;

    public OutboxRelay(
            OutboxClaimStore claimStore,
            EventBroker eventBroker,
            OutboxProperties properties,
            Clock clock) {
        this.claimStore = claimStore;
        this.eventBroker = eventBroker;
        this.properties = properties;
        this.clock = clock;
        this.instanceId = "relay-" + UUID.randomUUID().toString().substring(0, 8);
    }

    @Scheduled(fixedDelayString = "${outbox.relay.fixed-delay-ms:5000}")
    public void scheduledRelay() {
        if (!properties.getRelay().isSchedulingEnabled()) {
            return;
        }
        relayOnce();
    }

    public RelayCycleResult relayOnce() {
        String cycleOwnerId = instanceId + "-" + UUID.randomUUID();
        return relayOnce(cycleOwnerId);
    }

    public RelayCycleResult relayOnce(String workerId) {
        Instant now = Instant.now(clock).truncatedTo(ChronoUnit.MILLIS);
        List<ClaimedOutboxEvent> batch = claimStore.claimBatch(
                workerId,
                properties.getRelay().getBatchSize(),
                now,
                properties.getRelay().getLeaseDuration());

        int published = 0;
        int retried = 0;
        int deadLettered = 0;

        for (ClaimedOutboxEvent event : batch) {
            if (!claimStore.refreshLeaseIfOwned(event.id(), workerId, Instant.now(clock))) {
                continue;
            }
            try {
                eventBroker.publish(event.toMessage());
                if (claimStore.markPublished(event.id(), workerId, Instant.now(clock))) {
                    published++;
                }
            } catch (RuntimeException ex) {
                log.warn("Outbox relay {} failed to publish event {}: {}", workerId, event.eventId(), ex.getMessage());
                OutboxClaimStore.FailureOutcome outcome = claimStore.markFailed(
                        event.id(),
                        workerId,
                        ex.getMessage() == null ? ex.getClass().getSimpleName() : ex.getMessage(),
                        Instant.now(clock),
                        properties.getRelay().getInitialBackoff(),
                        properties.getRelay().getMaxBackoff());
                if (outcome == OutboxClaimStore.FailureOutcome.DEAD_LETTERED) {
                    deadLettered++;
                } else if (outcome == OutboxClaimStore.FailureOutcome.RETRIED) {
                    retried++;
                }
            }
        }

        return new RelayCycleResult(batch.size(), published, retried, deadLettered);
    }
}
