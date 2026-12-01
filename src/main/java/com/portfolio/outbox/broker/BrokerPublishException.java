package com.portfolio.outbox.broker;

public class BrokerPublishException extends RuntimeException {

    public BrokerPublishException(String message) {
        super(message);
    }

    public BrokerPublishException(String message, Throwable cause) {
        super(message, cause);
    }
}
