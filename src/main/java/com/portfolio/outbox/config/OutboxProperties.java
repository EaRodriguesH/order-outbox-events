package com.portfolio.outbox.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;

@Validated
@ConfigurationProperties(prefix = "outbox")
public class OutboxProperties {

    @Valid
    private final Relay relay = new Relay();

    @Valid
    private final Broker broker = new Broker();

    public Relay getRelay() {
        return relay;
    }

    public Broker getBroker() {
        return broker;
    }

    public static class Relay {
        private boolean schedulingEnabled = true;

        @Min(100)
        private long fixedDelayMs = 5000L;

        @Min(1)
        private int batchSize = 20;

        @Min(1)
        private int maxAttempts = 4;

        @NotNull
        private Duration initialBackoff = Duration.ofSeconds(2);

        @NotNull
        private Duration maxBackoff = Duration.ofSeconds(60);

        @NotNull
        private Duration leaseDuration = Duration.ofSeconds(30);

        @AssertTrue(message = "initialBackoff, maxBackoff and leaseDuration must be positive")
        public boolean isDurationsPositive() {
            return initialBackoff != null && !initialBackoff.isZero() && !initialBackoff.isNegative()
                    && maxBackoff != null && !maxBackoff.isZero() && !maxBackoff.isNegative()
                    && leaseDuration != null && !leaseDuration.isZero() && !leaseDuration.isNegative();
        }

        public boolean isSchedulingEnabled() {
            return schedulingEnabled;
        }

        public void setSchedulingEnabled(boolean schedulingEnabled) {
            this.schedulingEnabled = schedulingEnabled;
        }

        public long getFixedDelayMs() {
            return fixedDelayMs;
        }

        public void setFixedDelayMs(long fixedDelayMs) {
            this.fixedDelayMs = fixedDelayMs;
        }

        public int getBatchSize() {
            return batchSize;
        }

        public void setBatchSize(int batchSize) {
            this.batchSize = batchSize;
        }

        public int getMaxAttempts() {
            return maxAttempts;
        }

        public void setMaxAttempts(int maxAttempts) {
            this.maxAttempts = maxAttempts;
        }

        public Duration getInitialBackoff() {
            return initialBackoff;
        }

        public void setInitialBackoff(Duration initialBackoff) {
            this.initialBackoff = initialBackoff;
        }

        public Duration getMaxBackoff() {
            return maxBackoff;
        }

        public void setMaxBackoff(Duration maxBackoff) {
            this.maxBackoff = maxBackoff;
        }

        public Duration getLeaseDuration() {
            return leaseDuration;
        }

        public void setLeaseDuration(Duration leaseDuration) {
            this.leaseDuration = leaseDuration;
        }
    }

    public static class Broker {
        @Min(1)
        private int maxHistorySize = 1000;

        public int getMaxHistorySize() {
            return maxHistorySize;
        }

        public void setMaxHistorySize(int maxHistorySize) {
            this.maxHistorySize = maxHistorySize;
        }
    }
}
