package com.portfolio.outbox;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.portfolio.outbox.broker.InMemoryEventBroker;
import com.portfolio.outbox.broker.OutboxMessage;
import com.portfolio.outbox.config.OutboxProperties;
import com.portfolio.outbox.repository.OrderNotificationRepository;
import com.portfolio.outbox.repository.OrderRepository;
import com.portfolio.outbox.repository.OutboxEventRepository;
import com.portfolio.outbox.repository.ProcessedEventRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.hasSize;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
class OrderOutboxIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private ProcessedEventRepository processedEventRepository;

    @Autowired
    private OrderNotificationRepository notificationRepository;

    @Autowired
    private InMemoryEventBroker broker;

    @BeforeEach
    void cleanState() {
        notificationRepository.deleteAll();
        processedEventRepository.deleteAll();
        outboxEventRepository.deleteAll();
        orderRepository.deleteAll();
        broker.clearHistory();
    }

    @Test
    void shouldPersistOrderAndOutboxAtomicallyAndDeliverOnRelay() throws Exception {
        MvcResult createResult = mockMvc.perform(post("/api/v1/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"customerName": "Clara Silva", "currency": "USD", "totalCents": 4990}
                                """))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.status").value("CREATED"))
                .andExpect(jsonPath("$.totalCents").value(4990))
                .andReturn();

        long orderId = objectMapper.readTree(createResult.getResponse().getContentAsString()).get("id").asLong();

        mockMvc.perform(get("/api/v1/outbox").param("status", "PENDING"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(1))
                .andExpect(jsonPath("$.content[0].eventType").value("ORDER_CREATED"));

        mockMvc.perform(post("/api/v1/outbox/relay"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.claimed").value(1))
                .andExpect(jsonPath("$.published").value(1))
                .andExpect(jsonPath("$.retried").value(0))
                .andExpect(jsonPath("$.deadLettered").value(0));

        mockMvc.perform(get("/api/v1/notifications"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(1)))
                .andExpect(jsonPath("$[0].orderId").value(orderId))
                .andExpect(jsonPath("$[0].eventType").value("ORDER_CREATED"));

        mockMvc.perform(post("/api/v1/orders/{id}/cancel", orderId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("CANCELLED"));

        mockMvc.perform(post("/api/v1/orders/{id}/cancel", orderId))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.title").value("Invalid State Transition"));

        mockMvc.perform(post("/api/v1/outbox/relay"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.published").value(1));

        mockMvc.perform(get("/api/v1/notifications"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(2)));
    }

    @Test
    void shouldRejectRequeueWhenEventIsNotDeadLetter() throws Exception {
        mockMvc.perform(post("/api/v1/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"customerName": "Ana", "currency": "BRL", "totalCents": 1000}
                                """))
                .andExpect(status().isCreated());

        long outboxId = outboxEventRepository.findAll().getFirst().getId();

        mockMvc.perform(post("/api/v1/outbox/{id}/requeue", outboxId))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.title").value("Invalid State Transition"));
    }

    @Test
    void shouldBoundInMemoryBrokerHistorySize() {
        OutboxProperties props = new OutboxProperties();
        props.getBroker().setMaxHistorySize(3);
        InMemoryEventBroker bounded = new InMemoryEventBroker(props);

        for (int i = 1; i <= 10; i++) {
            bounded.publish(new OutboxMessage("ev-" + i, "ORDER", (long) i, "ORDER_CREATED", "{}", Instant.now()));
        }

        assertThat(bounded.getHistorySnapshot())
                .extracting(OutboxMessage::eventId)
                .containsExactly("ev-8", "ev-9", "ev-10");
    }

    @Test
    void shouldReturnProblemDetailForClientErrors() throws Exception {
        mockMvc.perform(post("/api/v1/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"customerName": "  a  ", "currency": "USD", "totalCents": 100}
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors.customerName").exists());

        mockMvc.perform(post("/api/v1/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"customerName": "Alice", "currency": "ZZZ", "totalCents": 100}
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.title").value("Invalid Request"));

        mockMvc.perform(post("/api/v1/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{bad-json"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.title").value("Malformed Request"));

        mockMvc.perform(delete("/api/v1/orders"))
                .andExpect(status().isMethodNotAllowed())
                .andExpect(jsonPath("$.status").value(405));

        mockMvc.perform(post("/api/v1/orders")
                        .contentType(MediaType.TEXT_PLAIN)
                        .content("plain"))
                .andExpect(status().isUnsupportedMediaType())
                .andExpect(jsonPath("$.status").value(415));

        mockMvc.perform(get("/api/v1/orders/99999"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.title").value("Resource Not Found"));

        mockMvc.perform(post("/api/v1/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"customerName": "Alice", "currency": "USD", "totalCents": 19.99}
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.title").value("Malformed Request"));

        mockMvc.perform(get("/api/v1/outbox").param("page", "2147483647"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.title").value("Invalid Request"));
    }
}
