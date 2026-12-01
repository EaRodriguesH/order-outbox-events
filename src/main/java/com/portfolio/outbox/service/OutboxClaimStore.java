package com.portfolio.outbox.service;

import com.portfolio.outbox.dto.OutboxEventResponse;
import com.portfolio.outbox.dto.PagedResponse;
import com.portfolio.outbox.exception.InvalidOrderStateException;
import com.portfolio.outbox.exception.ResourceNotFoundException;
import com.portfolio.outbox.model.OutboxEvent;
import com.portfolio.outbox.model.OutboxStatus;
import com.portfolio.outbox.repository.OutboxEventRepository;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

@Component
public class OutboxClaimStore {

    private static final int MAX_PAGE_SIZE = 100;

    private final OutboxEventRepository outboxEventRepository;

    public OutboxClaimStore(OutboxEventRepository outboxEventRepository) {
        this.outboxEventRepository = outboxEventRepository;
    }

    @Transactional
    public List<ClaimedOutboxEvent> claimBatch(
            String workerId,
            int batchSize,
            Instant now,
            Duration leaseDuration) {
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
    public void markPublished(Long outboxId, Instant now) {
        OutboxEvent event = outboxEventRepository.findById(outboxId)
                .orElseThrow(() -> new ResourceNotFoundException("Outbox event not found: " + outboxId));
        event.markPublished(now);
        outboxEventRepository.save(event);
    }

    @Transactional
    public boolean markFailed(
            Long outboxId,
            String errorMessage,
            Instant now,
            Duration initialBackoff,
            Duration maxBackoff) {
        OutboxEvent event = outboxEventRepository.findById(outboxId)
                .orElseThrow(() -> new ResourceNotFoundException("Outbox event not found: " + outboxId));

        int exponent = Math.min(event.getAttemptCount(), 20);
        long delayMs = initialBackoff.toMillis() * (1L << exponent);
        long boundedMs = Math.min(delayMs, maxBackoff.toMillis());
        Instant nextAttemptAt = now.plusMillis(Math.max(1L, boundedMs));

        boolean deadLettered = event.recordFailure(errorMessage, nextAttemptAt);
        outboxEventRepository.save(event);
        return deadLettered;
    }

    @Transactional
    public OutboxEventResponse requeueDeadLetter(Long outboxId, Instant now) {
        OutboxEvent event = outboxEventRepository.findById(outboxId)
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
        int safePage = Math.max(page, 0);
        int safeSize = Math.clamp(size, 1, MAX_PAGE_SIZE);
        Page<OutboxEvent> result = status == null
                ? outboxEventRepository.findAllByOrderByIdDesc(PageRequest.of(safePage, safeSize))
                : outboxEventRepository.findByStatusOrderByIdDesc(status, PageRequest.of(safePage, safeSize));
        return PagedResponse.from(result.map(OutboxEventResponse::from));
    }
}
