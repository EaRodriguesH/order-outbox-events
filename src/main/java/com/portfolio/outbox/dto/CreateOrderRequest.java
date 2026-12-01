package com.portfolio.outbox.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import java.util.Locale;

public record CreateOrderRequest(
        @NotBlank(message = "Customer name is required")
        @Size(min = 2, max = 120, message = "Customer name must be between 2 and 120 characters")
        String customerName,

        @NotBlank(message = "Currency is required")
        @Pattern(regexp = "^[A-Z]{3}$", message = "Currency must be a 3-letter ISO-4217 code")
        String currency,

        @NotNull(message = "Total in cents is required")
        @Min(value = 1, message = "Total must be at least 1 cent")
        @Max(value = 100_000_000_000L, message = "Total exceeds maximum allowed limit")
        Long totalCents
) {
    public CreateOrderRequest {
        customerName = customerName == null ? null : customerName.trim();
        currency = currency == null ? null : currency.trim().toUpperCase(Locale.ROOT);
    }
}
