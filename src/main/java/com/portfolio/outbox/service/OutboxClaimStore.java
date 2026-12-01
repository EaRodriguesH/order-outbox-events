package com.portfolio.outbox.service;

import com.portfolio.outbox.dto.OutboxEventResponse;
import com.portfolio.outbox.dto.PagedResponse;
import com.portfolio.outbox.exception.InvalidOrderStateException;
import com.portfolio.outbox.exception.InvalidRequestException;
import com.portfolio.outbox.exception.ResourceNotFoundException;
import com.portfolio.outbox.model.OutboxEvent;
import com.portfolio.outbox.model.OutboxStatus;
import com.portfolio.outbox.repository.OutboxEventRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Objects;

@Component
public class OutboxClaimStore {

    public enum FailureOutcome {
        RETRIED,
        DEAD_LETTERED,
        IGNORED_STALE_OWNER
    }

    private static final Logger log = LoggerFactory.getLogger(OutboxClaimStore.class);
    private static final int MAX_PAGE_SIZE = 100;
    private static final int MAX_PAGE_NUMBER = 10_000;

    private final OutboxEventRepository outboxEventRepository;

    public OutboxClaimStore(OutboxEventRepository outboxEventRepository) {
        this.outboxEventRepository = outboxEventRepository;
    }

    @Transactional
    public List<ClaimedOutboxEvent> claimBatch(
            String workerId,
            int batchSize,
            Instant rawNow,
            Duration leaseDuration) {
        Instant now = truncateMillis(rawNow);
        Instant leaseCutoff = now.minus(leaseDuration);
        List<OutboxEvent> due = outboxEventRepository.findDueForClaim(
                now,
                leaseCutoff,
                PageRequest.of(0, Math.max(1, batchSize)));

        for (OutboxEvent event : due) {
            event.markClaimed(workerId, now);
        }
        outboxEventRepository.saveAll(due);
        return due.stream().map(ClaimedOutboxEvent::from).toList();
    }

    @Transactional
    public boolean refreshLeaseIfOwned(Long outboxId, String workerId, Instant rawNow) {
        Instant now = truncateMillis(rawNow);
        OutboxEvent event = outboxEventRepository.findByIdForUpdate(outboxId).orElse(null);
        if (event == null || !isOwnedProcessing(event, workerId)) {
            log.warn("Worker {} lost lease for outbox event {} before publish", workerId, outboxId);
            return false;
        }
        event.markClaimed(workerId, now);
        outboxEventRepository.save(event);
        return true;
    }

    @Transactional
    public boolean markPublished(Long outboxId, String workerId, Instant rawNow) {
        Instant now = truncateMillis(rawNow);
        OutboxEvent event = outboxEventRepository.findByIdForUpdate(outboxId)
                .orElseThrow(() -> new ResourceNotFoundException("Outbox event not found: " + outboxId));
        if (!isOwnedProcessing(event, workerId)) {
            log.warn("Ignoring stale markPublished from worker {} on outbox event {} (status={}, owner={})",
                    workerId, outboxId, event.getStatus(), event.getClaimedBy());
            return false;
        }
        event.markPublished(now);
        outboxEventRepository.save(event);
        return true;
    }

    @Transactional
    public FailureOutcome markFailed(
            Long outboxId,
            String workerId,
            String errorMessage,
            Instant rawNow,
            Duration initialBackoff,
            Duration maxBackoff) {
        Instant now = truncateMillis(rawNow);
        OutboxEvent event = outboxEventRepository.findByIdForUpdate(outboxId)
                .orElseThrow(() -> new ResourceNotFoundException("Outbox event not found: " + outboxId));
        if (!isOwnedProcessing(event, workerId)) {
            log.warn("Ignoring stale markFailed from worker {} on outbox event {} (status={}, owner={})",
                    workerId, outboxId, event.getStatus(), event.getClaimedBy());
            return FailureOutcome.IGNORED_STALE_OWNER;
        }

        int exponent = Math.min(event.getAttemptCount(), 20);
        long delayMs = initialBackoff.toMillis() * (1L << exponent);
        long boundedMs = Math.min(delayMs, maxBackoff.toMillis());
        Instant nextAttemptAt = now.plusMillis(Math.max(1L, boundedMs));

        boolean deadLettered = event.recordFailure(errorMessage, nextAttemptAt);
        outboxEventRepository.save(event);
        return deadLettered ? FailureOutcome.DEAD_LETTERED : FailureOutcome.RETRIED;
    }

    @Transactional
    public OutboxEventResponse requeueDeadLetter(Long outboxId, Instant rawNow) {
        Instant now = truncateMillis(rawNow);
        OutboxEvent event = outboxEventRepository.findByIdForUpdate(outboxId)
                .orElseThrow(() -> new ResourceNotFoundException("Outbox event not found: " + outboxId));
        if (event.getStatus() != OutboxStatus.DEAD_LETTER) {
            throw new InvalidOrderStateException(
                    "Only DEAD_LETTER events can be requeued; current status is " + event.getStatus());
        }
        event.requeue(now);
        return OutboxEventResponse.from(outboxEventRepository.save(event));
    }

    @Transactional(readOnly = true)
    public PagedResponse<OutboxEventResponse> listEvents(OutboxStatus status, int page, int size) {
        if (page < 0 || page > MAX_PAGE_NUMBER) {
            throw new InvalidRequestException("Parameter 'page' must be between 0 and " + MAX_PAGE_NUMBER);
        }
        if (size < 1 || size > MAX_PAGE_SIZE) {
            throw new InvalidRequestException("Parameter 'size' must be between 1 and " + MAX_PAGE_SIZE);
        }
        Page<OutboxEvent> result = status == null
                ? outboxEventRepository.findAllByOrderByIdDesc(PageRequest.of(page, size))
                : outboxEventRepository.findByStatusOrderByIdDesc(status, PageRequest.of(page, size));
        return PagedResponse.from(result.map(OutboxEventResponse::from));
    }

    private boolean isOwnedProcessing(OutboxEvent event, String workerId) {
        return event.getStatus() == OutboxStatus.PROCESSING
                && Objects.equals(event.getClaimedBy(), workerId);
    }

    private Instant truncateMillis(Instant instant) {
        return instant.truncatedTo(ChronoUnit.MILLIS);
    }
}
