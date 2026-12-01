package com.portfolio.outbox.repository;

import com.portfolio.outbox.model.OutboxEvent;
import com.portfolio.outbox.model.OutboxStatus;
import jakarta.persistence.LockModeType;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, Long> {

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select e from OutboxEvent e where e.id = :id")
    Optional<OutboxEvent> findByIdForUpdate(@Param("id") Long id);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("""
            select e from OutboxEvent e
            where (e.status = com.portfolio.outbox.model.OutboxStatus.PENDING and e.nextAttemptAt <= :now)
               or (e.status = com.portfolio.outbox.model.OutboxStatus.PROCESSING and e.claimedAt <= :leaseCutoff)
            order by e.id asc
            """)
    List<OutboxEvent> findDueForClaim(
            @Param("now") Instant now,
            @Param("leaseCutoff") Instant leaseCutoff,
            Pageable pageable);

    Page<OutboxEvent> findByStatusOrderByIdDesc(OutboxStatus status, Pageable pageable);

    Page<OutboxEvent> findAllByOrderByIdDesc(Pageable pageable);

    long countByStatus(OutboxStatus status);
}
