package com.portfolio.outbox.repository;

import com.portfolio.outbox.model.ProcessedEvent;
import com.portfolio.outbox.model.ProcessedEventId;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, ProcessedEventId> {
}
