package com.portfolio.outbox.repository;

import com.portfolio.outbox.model.Order;
import org.springframework.data.jpa.repository.JpaRepository;

public interface OrderRepository extends JpaRepository<Order, Long> {
}
