package com.portfolio.outbox.dto;

public record RelayCycleResult(
        int claimed,
        int published,
        int retried,
        int deadLettered
) {
}
