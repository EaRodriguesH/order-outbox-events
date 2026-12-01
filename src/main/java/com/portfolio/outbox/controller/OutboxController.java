package com.portfolio.outbox.controller;

import com.portfolio.outbox.dto.NotificationResponse;
import com.portfolio.outbox.dto.OutboxEventResponse;
import com.portfolio.outbox.dto.PagedResponse;
import com.portfolio.outbox.dto.RelayCycleResult;
import com.portfolio.outbox.model.OutboxStatus;
import com.portfolio.outbox.repository.OrderNotificationRepository;
import com.portfolio.outbox.service.OutboxClaimStore;
import com.portfolio.outbox.service.OutboxRelay;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Clock;
import java.time.Instant;
import java.util.List;

@RestController
@RequestMapping("/api/v1")
public class OutboxController {

    private final OutboxClaimStore claimStore;
    private final OutboxRelay outboxRelay;
    private final OrderNotificationRepository notificationRepository;
    private final Clock clock;

    public OutboxController(
            OutboxClaimStore claimStore,
            OutboxRelay outboxRelay,
            OrderNotificationRepository notificationRepository,
            Clock clock) {
        this.claimStore = claimStore;
        this.outboxRelay = outboxRelay;
        this.notificationRepository = notificationRepository;
        this.clock = clock;
    }

    @GetMapping("/outbox")
    public PagedResponse<OutboxEventResponse> listOutbox(
            @RequestParam(required = false) OutboxStatus status,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size) {
        return claimStore.listEvents(status, page, size);
    }

    @PostMapping("/outbox/relay")
    public RelayCycleResult triggerRelay() {
        return outboxRelay.relayOnce();
    }

    @PostMapping("/outbox/{id}/requeue")
    public OutboxEventResponse requeueDeadLetter(@PathVariable Long id) {
        return claimStore.requeueDeadLetter(id, Instant.now(clock));
    }

    @GetMapping("/notifications")
    public List<NotificationResponse> listNotifications() {
        return notificationRepository.findAllByOrderByIdDesc().stream()
                .map(NotificationResponse::from)
                .toList();
    }
}
