package com.portfolio.outbox;

import com.portfolio.outbox.config.OutboxProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
@EnableConfigurationProperties(OutboxProperties.class)
public class OrderOutboxEventsApplication {

    public static void main(String[] args) {
        SpringApplication.run(OrderOutboxEventsApplication.class, args);
    }
}
