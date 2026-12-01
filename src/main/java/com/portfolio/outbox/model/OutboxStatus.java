package com.portfolio.outbox.model;

public enum OutboxStatus {
    PENDING,
    PROCESSING,
    PUBLISHED,
    DEAD_LETTER
}
