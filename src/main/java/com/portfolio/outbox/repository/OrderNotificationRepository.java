package com.portfolio.outbox.repository;

import com.portfolio.outbox.model.OrderNotification;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface OrderNotificationRepository extends JpaRepository<OrderNotification, Long> {

    List<OrderNotification> findAllByOrderByIdDesc();
}
