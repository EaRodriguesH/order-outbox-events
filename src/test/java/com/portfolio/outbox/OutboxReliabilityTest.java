package com.portfolio.outbox;

import com.portfolio.outbox.broker.BrokerPublishException;
import com.portfolio.outbox.broker.EventBroker;
import com.portfolio.outbox.broker.EventConsumer;
import com.portfolio.outbox.broker.InMemoryEventBroker;
import com.portfolio.outbox.broker.OutboxMessage;
import com.portfolio.outbox.config.OutboxProperties;
import com.portfolio.outbox.dto.CreateOrderRequest;
import com.portfolio.outbox.dto.RelayCycleResult;
import com.portfolio.outbox.model.OutboxEvent;
import com.portfolio.outbox.model.OutboxStatus;
import com.portfolio.outbox.repository.OrderNotificationRepository;
import com.portfolio.outbox.repository.OrderRepository;
import com.portfolio.outbox.repository.OutboxEventRepository;
import com.portfolio.outbox.repository.ProcessedEventRepository;
import com.portfolio.outbox.service.ClaimedOutboxEvent;
import com.portfolio.outbox.service.IdempotentOrderEventConsumer;
import com.portfolio.outbox.service.OrderService;
import com.portfolio.outbox.service.OutboxClaimStore;
import com.portfolio.outbox.service.OutboxRelay;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@ActiveProfiles("test")
class OutboxReliabilityTest {

    @Autowired
    private OrderService orderService;

    @Autowired
    private OutboxClaimStore claimStore;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private ProcessedEventRepository processedEventRepository;

    @Autowired
    private OrderNotificationRepository notificationRepository;

    @Autowired
    private InMemoryEventBroker realBroker;

    @Autowired
    private IdempotentOrderEventConsumer consumer;

    @Autowired
    private OutboxProperties properties;

    @BeforeEach
    void cleanState() {
        notificationRepository.deleteAll();
        processedEventRepository.deleteAll();
        outboxEventRepository.deleteAll();
        orderRepository.deleteAll();
        realBroker.clearHistory();
    }

    @Test
    void shouldRetryWithExponentialBackoffAndEventuallyPublish() {
        orderService.createOrder(new CreateOrderRequest("Bruno", "USD", 2_500L));
        MutableClock clock = new MutableClock(Instant.now().plusSeconds(1));

        AtomicInteger remainingFailures = new AtomicInteger(2);
        EventBroker flakyBroker = new EventBroker() {
            @Override
            public void publish(OutboxMessage message) {
                if (remainingFailures.getAndDecrement() > 0) {
                    throw new BrokerPublishException("Transient broker outage");
                }
                realBroker.publish(message);
            }

            @Override
            public void subscribe(EventConsumer c) {
                realBroker.subscribe(c);
            }
        };

        OutboxRelay relay = new OutboxRelay(claimStore, flakyBroker, properties, clock);

        // Attempt 1 fails -> backoff = 2s
        RelayCycleResult first = relay.relayOnce("worker-1");
        assertThat(first.retried()).isEqualTo(1);
        OutboxEvent afterFirst = outboxEventRepository.findAll().getFirst();
        assertThat(afterFirst.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(afterFirst.getAttemptCount()).isEqualTo(1);

        // Too early (only +1s) -> nothing claimed
        clock.advance(Duration.ofSeconds(1));
        assertThat(relay.relayOnce("worker-1").claimed()).isZero();

        // Advance past 2s -> Attempt 2 fails -> backoff = 4s
        clock.advance(Duration.ofSeconds(2));
        RelayCycleResult second = relay.relayOnce("worker-1");
        assertThat(second.retried()).isEqualTo(1);
        assertThat(outboxEventRepository.findAll().getFirst().getAttemptCount()).isEqualTo(2);

        // Advance only +3s -> still waiting for 4s backoff
        clock.advance(Duration.ofSeconds(3));
        assertThat(relay.relayOnce("worker-1").claimed()).isZero();

        // Advance +2s (total 5s >= 4s) -> Attempt 3 succeeds
        clock.advance(Duration.ofSeconds(2));
        RelayCycleResult third = relay.relayOnce("worker-1");
        assertThat(third.published()).isEqualTo(1);

        OutboxEvent published = outboxEventRepository.findAll().getFirst();
        assertThat(published.getStatus()).isEqualTo(OutboxStatus.PUBLISHED);
        assertThat(notificationRepository.count()).isEqualTo(1);
    }

    @Test
    void shouldMoveToDeadLetterAfterMaxAttemptsAndAllowManualRequeue() {
        orderService.createOrder(new CreateOrderRequest("Diego", "BRL", 8_900L));
        MutableClock clock = new MutableClock(Instant.now().plusSeconds(1));

        EventBroker alwaysFailingBroker = new EventBroker() {
            @Override
            public void publish(OutboxMessage message) {
                throw new BrokerPublishException("Permanent schema rejection");
            }

            @Override
            public void subscribe(EventConsumer c) {
            }
        };

        OutboxRelay failingRelay = new OutboxRelay(claimStore, alwaysFailingBroker, properties, clock);

        // max-attempts is 3 in test profile
        assertThat(failingRelay.relayOnce("worker-dlq").retried()).isEqualTo(1);
        clock.advance(Duration.ofSeconds(5));
        assertThat(failingRelay.relayOnce("worker-dlq").retried()).isEqualTo(1);
        clock.advance(Duration.ofSeconds(10));
        assertThat(failingRelay.relayOnce("worker-dlq").deadLettered()).isEqualTo(1);

        OutboxEvent dead = outboxEventRepository.findAll().getFirst();
        assertThat(dead.getStatus()).isEqualTo(OutboxStatus.DEAD_LETTER);
        assertThat(dead.getAttemptCount()).isEqualTo(3);
        assertThat(dead.getLastError()).contains("Permanent schema rejection");
        assertThat(notificationRepository.count()).isZero();

        // Requeue manually and publish with healthy broker
        claimStore.requeueDeadLetter(dead.getId(), clock.instant());
        OutboxRelay healthyRelay = new OutboxRelay(claimStore, realBroker, properties, clock);
        RelayCycleResult recovered = healthyRelay.relayOnce("worker-healthy");

        assertThat(recovered.published()).isEqualTo(1);
        assertThat(outboxEventRepository.findById(dead.getId()).orElseThrow().getStatus())
                .isEqualTo(OutboxStatus.PUBLISHED);
        assertThat(notificationRepository.count()).isEqualTo(1);
    }

    @Test
    void shouldRecoverAfterMidSendCrashAndPreventDuplicateConsumerSideEffects() {
        orderService.createOrder(new CreateOrderRequest("Elena", "USD", 1_999L));
        MutableClock clock = new MutableClock(Instant.now().plusSeconds(1));

        // Publisher 1 claims the event, delivers to the broker, then crashes before marking PUBLISHED
        List<ClaimedOutboxEvent> claimedByCrashedWorker = claimStore.claimBatch(
                "worker-crashed", 5, clock.instant(), properties.getRelay().getLeaseDuration());
        assertThat(claimedByCrashedWorker).hasSize(1);
        realBroker.publish(claimedByCrashedWorker.getFirst().toMessage());
        assertThat(notificationRepository.count()).isEqualTo(1);
        assertThat(outboxEventRepository.findAll().getFirst().getStatus()).isEqualTo(OutboxStatus.PROCESSING);

        // Before lease expires (30s), a restarted publisher does NOT steal the in-flight event
        OutboxRelay restartedRelay = new OutboxRelay(claimStore, realBroker, properties, clock);
        clock.advance(Duration.ofSeconds(10));
        assertThat(restartedRelay.relayOnce("worker-restarted").claimed()).isZero();

        // After lease expires, restarted publisher reclaims, re-publishes, and marks PUBLISHED
        clock.advance(Duration.ofSeconds(25));
        RelayCycleResult result = restartedRelay.relayOnce("worker-restarted");
        assertThat(result.claimed()).isEqualTo(1);
        assertThat(result.published()).isEqualTo(1);

        // Event is PUBLISHED, broker delivered twice, but idempotent consumer applied side-effect only ONCE
        assertThat(outboxEventRepository.findAll().getFirst().getStatus()).isEqualTo(OutboxStatus.PUBLISHED);
        assertThat(realBroker.getHistorySnapshot()).hasSize(2);
        assertThat(notificationRepository.count()).isEqualTo(1);
        assertThat(processedEventRepository.count()).isEqualTo(1);
    }

    @Test
    void shouldDeduplicateConcurrentDuplicateDeliveriesInConsumer() throws Exception {
        OutboxMessage duplicate = new OutboxMessage(
                "evt-dup-concurrent-1",
                "ORDER",
                42L,
                "ORDER_CREATED",
                "{\"orderId\":42}",
                Instant.now());

        int threads = 10;
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    start.await(5, TimeUnit.SECONDS);
                    consumer.onMessage(duplicate);
                    return null;
                }));
            }
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();
            for (Future<?> f : futures) {
                f.get(15, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }

        assertThat(processedEventRepository.count()).isEqualTo(1);
        assertThat(notificationRepository.count()).isEqualTo(1);
    }

    @Test
    void shouldCoordinateMultiplePublisherInstancesWithoutDuplicateEffects() throws Exception {
        int totalOrders = 20;
        for (int i = 0; i < totalOrders; i++) {
            orderService.createOrder(new CreateOrderRequest("Customer " + i, "USD", 1_000L + i));
        }

        MutableClock clock = new MutableClock(Instant.now().plusSeconds(1));
        int workerCount = 5;
        CountDownLatch ready = new CountDownLatch(workerCount);
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(workerCount);

        try {
            List<Future<Integer>> futures = new ArrayList<>();
            for (int w = 0; w < workerCount; w++) {
                final String workerId = "relay-instance-" + w;
                OutboxRelay instance = new OutboxRelay(claimStore, realBroker, properties, clock);
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    start.await(5, TimeUnit.SECONDS);
                    int publishedByWorker = 0;
                    while (true) {
                        RelayCycleResult cycle = instance.relayOnce(workerId);
                        publishedByWorker += cycle.published();
                        if (cycle.claimed() == 0) {
                            break;
                        }
                    }
                    return publishedByWorker;
                }));
            }

            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();

            int totalPublished = 0;
            for (Future<Integer> future : futures) {
                totalPublished += future.get(20, TimeUnit.SECONDS);
            }

            assertThat(totalPublished).isEqualTo(totalOrders);
            assertThat(outboxEventRepository.countByStatus(OutboxStatus.PUBLISHED)).isEqualTo(totalOrders);
            assertThat(outboxEventRepository.countByStatus(OutboxStatus.PENDING)).isZero();
            assertThat(realBroker.getHistorySnapshot()).hasSize(totalOrders);
            assertThat(notificationRepository.count()).isEqualTo(totalOrders);
            assertThat(processedEventRepository.count()).isEqualTo(totalOrders);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void shouldNotLetStaleWorkerOverwritePublishedEventAfterLeaseExpiry() {
        orderService.createOrder(new CreateOrderRequest("Fabi", "USD", 3_000L));
        MutableClock clock = new MutableClock(Instant.now().plusSeconds(1));

        // Worker A claims the event
        List<ClaimedOutboxEvent> claimedByA = claimStore.claimBatch(
                "worker-A", 5, clock.instant(), properties.getRelay().getLeaseDuration());
        assertThat(claimedByA).hasSize(1);
        long outboxId = claimedByA.getFirst().id();

        // Lease expires; Worker B reclaims and publishes successfully
        clock.advance(Duration.ofSeconds(35));
        OutboxRelay workerB = new OutboxRelay(claimStore, realBroker, properties, clock);
        assertThat(workerB.relayOnce("worker-B").published()).isEqualTo(1);
        assertThat(outboxEventRepository.findById(outboxId).orElseThrow().getStatus())
                .isEqualTo(OutboxStatus.PUBLISHED);

        // Stale Worker A wakes up and reports failure -> MUST NOT revert PUBLISHED to PENDING or DEAD_LETTER
        claimStore.markFailed(
                outboxId,
                "worker-A",
                "Late timeout from stale worker A",
                clock.instant(),
                properties.getRelay().getInitialBackoff(),
                properties.getRelay().getMaxBackoff());

        OutboxEvent afterStaleFailure = outboxEventRepository.findById(outboxId).orElseThrow();
        assertThat(afterStaleFailure.getStatus()).isEqualTo(OutboxStatus.PUBLISHED);
        assertThat(afterStaleFailure.getAttemptCount()).isZero();
        assertThat(afterStaleFailure.getLastError()).isNull();
    }

    @Test
    void shouldHandleConcurrentCancellationsWithout500() throws Exception {
        long orderId = orderService.createOrder(new CreateOrderRequest("Gabi", "USD", 5_000L)).id();

        int threads = 8;
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<String>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    start.await(5, TimeUnit.SECONDS);
                    try {
                        orderService.cancelOrder(orderId);
                        return "CANCELLED";
                    } catch (com.portfolio.outbox.exception.InvalidOrderStateException ex) {
                        return "CONFLICT";
                    }
                }));
            }
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();

            List<String> results = new ArrayList<>();
            for (Future<String> f : futures) {
                results.add(f.get(10, TimeUnit.SECONDS));
            }
            assertThat(results.stream().filter("CANCELLED"::equals).count()).isEqualTo(1);
            assertThat(results.stream().filter("CONFLICT"::equals).count()).isEqualTo(threads - 1);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void shouldIsolateConcurrentDefaultRelayOnceCyclesWithUniqueLeaseOwnerPerCycle() throws Exception {
        orderService.createOrder(new CreateOrderRequest("Helena", "USD", 4_200L));
        MutableClock clock = new MutableClock(Instant.now().plusSeconds(1));

        CountDownLatch cycle1InsideBroker = new CountDownLatch(1);
        CountDownLatch cycle2InsideBroker = new CountDownLatch(1);
        CountDownLatch cycle1Failed = new CountDownLatch(1);
        CountDownLatch releaseCycle1Failure = new CountDownLatch(1);
        AtomicInteger publishCalls = new AtomicInteger(0);

        EventBroker staggeredBroker = new EventBroker() {
            @Override
            public void publish(OutboxMessage message) {
                int call = publishCalls.incrementAndGet();
                if (call == 1) {
                    cycle1InsideBroker.countDown();
                    try {
                        releaseCycle1Failure.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    throw new BrokerPublishException("Delayed failure from cycle 1");
                }
                // Cycle 2 is actively sending while Cycle 1 wakes up and fails
                cycle2InsideBroker.countDown();
                try {
                    cycle1Failed.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                realBroker.publish(message);
            }

            @Override
            public void subscribe(EventConsumer c) {
                realBroker.subscribe(c);
            }
        };

        OutboxRelay singleRelayInstance = new OutboxRelay(claimStore, staggeredBroker, properties, clock);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<RelayCycleResult> cycle1Future = pool.submit(() -> {
                RelayCycleResult res = singleRelayInstance.relayOnce();
                cycle1Failed.countDown();
                return res;
            });
            assertThat(cycle1InsideBroker.await(5, TimeUnit.SECONDS)).isTrue();

            // Lease expires; Cycle 2 claims via relayOnce() and enters broker
            clock.advance(properties.getRelay().getLeaseDuration().plusSeconds(5));
            Future<RelayCycleResult> cycle2Future = pool.submit(() -> singleRelayInstance.relayOnce());
            assertThat(cycle2InsideBroker.await(5, TimeUnit.SECONDS)).isTrue();

            // Cycle 1 fails while Cycle 2 is still in-flight (PROCESSING)
            releaseCycle1Failure.countDown();

            RelayCycleResult cycle1Result = cycle1Future.get(10, TimeUnit.SECONDS);
            RelayCycleResult cycle2Result = cycle2Future.get(10, TimeUnit.SECONDS);

            assertThat(cycle1Result.retried()).isZero();
            assertThat(cycle2Result.published()).isEqualTo(1);

            OutboxEvent finalEvent = outboxEventRepository.findAll().getFirst();
            assertThat(finalEvent.getStatus()).isEqualTo(OutboxStatus.PUBLISHED);
            assertThat(finalEvent.getAttemptCount()).isZero();
            assertThat(notificationRepository.count()).isEqualTo(1);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void shouldNotDuplicatePublishInSlowBatchWhenDefaultRelayOnceOverlaps() throws Exception {
        for (int i = 0; i < 5; i++) {
            orderService.createOrder(new CreateOrderRequest("SlowBatch-" + i, "USD", 1_000L + i));
        }
        MutableClock clock = new MutableClock(Instant.now().plusSeconds(1));

        CountDownLatch cycle1OnFirstEvent = new CountDownLatch(1);
        CountDownLatch cycle2Finished = new CountDownLatch(1);
        AtomicInteger brokerCalls = new AtomicInteger(0);

        EventBroker slowBroker = new EventBroker() {
            @Override
            public void publish(OutboxMessage message) {
                int call = brokerCalls.incrementAndGet();
                if (call == 1) {
                    cycle1OnFirstEvent.countDown();
                    try {
                        cycle2Finished.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                realBroker.publish(message);
            }

            @Override
            public void subscribe(EventConsumer c) {
                realBroker.subscribe(c);
            }
        };

        OutboxRelay singleRelayInstance = new OutboxRelay(claimStore, slowBroker, properties, clock);
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            Future<RelayCycleResult> cycle1Future = pool.submit(() -> singleRelayInstance.relayOnce());
            assertThat(cycle1OnFirstEvent.await(5, TimeUnit.SECONDS)).isTrue();

            // Lease expires while cycle 1 is stalled on event #1; cycle 2 claims remaining/expired events
            clock.advance(properties.getRelay().getLeaseDuration().plusSeconds(5));
            singleRelayInstance.relayOnce();
            cycle2Finished.countDown();

            cycle1Future.get(10, TimeUnit.SECONDS);

            // Event #1 was already in broker when lease expired (at-least-once => 2 sends for #1),
            // but events #2..#5 must NOT be sent again by cycle 1 because cycle 2 owns/published them.
            assertThat(brokerCalls.get()).isEqualTo(6);
            assertThat(outboxEventRepository.countByStatus(OutboxStatus.PUBLISHED)).isEqualTo(5);
            assertThat(notificationRepository.count()).isEqualTo(5);
        } finally {
            pool.shutdownNow();
        }
    }
}
