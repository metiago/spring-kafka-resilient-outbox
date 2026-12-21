package com.example.rabbitmq;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.rabbitmq.config.RabbitTopologyConfig;
import com.example.rabbitmq.dto.ShopOrderEvent;
import com.example.rabbitmq.events.RabbitOutboxPoller;
import com.example.rabbitmq.events.ShopOrderListener;
import com.example.rabbitmq.model.ShopOrder;
import com.example.rabbitmq.repository.OutboxEventRepository;
import com.example.rabbitmq.repository.ProcessedEventRepository;
import com.example.rabbitmq.repository.ShopOrderRepository;
import com.example.rabbitmq.service.ShopOrderService;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.annotation.Import;
import tools.jackson.databind.ObjectMapper;

@SpringBootTest(
        properties = {"outbox.poll-interval=3600000", "shop.rabbit.retry-ttl-ms=1000", "shop.rabbit.max-retries=2"})
@Import(TestcontainersConfig.class)
@ExtendWith(OutputCaptureExtension.class)
class ShopRabbitMqIntegrationTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    @Autowired
    ShopOrderService orderService;

    @Autowired
    RabbitOutboxPoller outboxPoller;

    @Autowired
    ShopOrderRepository orders;

    @Autowired
    OutboxEventRepository outbox;

    @Autowired
    ProcessedEventRepository processed;

    @Autowired
    RabbitTemplate rabbitTemplate;

    @Autowired
    ObjectMapper json;

    @Autowired
    Queue shopQueue;

    @Autowired
    Queue shopRetryQueue;

    @Autowired
    Queue shopDlq;

    @Test
    void queuesAreConfiguredAsQuorumQueues() {
        assertThat(shopQueue.getArguments()).containsEntry("x-queue-type", "quorum");
        assertThat(shopRetryQueue.getArguments()).containsEntry("x-queue-type", "quorum");
        assertThat(shopDlq.getArguments()).containsEntry("x-queue-type", "quorum");
    }

    @Test
    void outboxRelaysToQuorumQueueAndIdempotentConsumerIgnoresDuplicates(CapturedOutput output) {
        ShopOrderEvent created = orderService.createOrder("buyer-rabbit-1");
        assertThat(orders.findByIdentifier(created.identifier()).orElseThrow().getStatus())
                .isEqualTo(ShopOrder.PENDING);

        outboxPoller.publishPending();
        outboxPoller.publishPending(); // second pass must not re-send acknowledged row

        assertThat(outbox.findAll())
                .filteredOn(e -> e.getEventId().equals(created.eventId()))
                .singleElement()
                .satisfies(e -> assertThat(e.isPublished()).isTrue());

        await().atMost(TIMEOUT)
                .until(() -> ShopOrder.SUCCESS.equals(orders.findByIdentifier(created.identifier())
                        .orElseThrow()
                        .getStatus()));
        assertThat(processed.existsById(created.eventId())).isTrue();

        // Simulate at-least-once duplicate delivery of the exact same eventId.
        publishRawEvent(created);
        await().atMost(TIMEOUT)
                .until(() -> output.getOut().contains("Skipping duplicate or missing eventId: " + created.eventId()));

        assertThat(orders.findByIdentifier(created.identifier()).orElseThrow().getStatus())
                .isEqualTo(ShopOrder.SUCCESS);
    }

    @Test
    void transientFailureRetriesViaDlxTtlAndSucceedsOnceOrderExists(CapturedOutput output) {
        String orderId = "transient-" + UUID.randomUUID();
        String eventId = UUID.randomUUID().toString();
        ShopOrderEvent event = new ShopOrderEvent(eventId, orderId, "buyer-retry", ShopOrder.PENDING);

        publishRawEvent(event);

        // Wait for attempt 1 to fail and dead-letter into shop.retry.1s (1s TTL).
        await().atMost(TIMEOUT)
                .until(() -> output.getOut().contains("Attempt 1 failed for RabbitMQ message")
                        && output.getOut().contains("Unknown shop order " + orderId));
        assertThat(processed.existsById(eventId)).isFalse();

        // Fix the transient condition before the TTL expires and replays the message to shop.queue.
        orders.save(new ShopOrder(orderId, "buyer-retry", ShopOrder.PENDING));

        await().atMost(TIMEOUT)
                .until(() -> ShopOrder.SUCCESS.equals(orders.findByIdentifier(orderId)
                        .map(ShopOrder::getStatus)
                        .orElse(null)));
        assertThat(processed.existsById(eventId)).isTrue();
    }

    @Test
    void permanentFailureExhaustsDlxRetriesAndRoutesToDlq() {
        String missingOrderId = "perm-fail-" + UUID.randomUUID();
        String eventId = UUID.randomUUID().toString();
        ShopOrderEvent event = new ShopOrderEvent(eventId, missingOrderId, "buyer-dlq", ShopOrder.PENDING);

        publishRawEvent(event);

        Message dlqMessage = await().atMost(TIMEOUT)
                .until(
                        () -> rabbitTemplate.receive(RabbitTopologyConfig.SHOP_DLQ, 500),
                        msg -> msg != null
                                && new String(msg.getBody(), StandardCharsets.UTF_8).contains(missingOrderId));

        ShopOrderEvent deadEvent =
                json.readValue(new String(dlqMessage.getBody(), StandardCharsets.UTF_8), ShopOrderEvent.class);
        assertThat(deadEvent.eventId()).isEqualTo(eventId);
        assertThat(deadEvent.identifier()).isEqualTo(missingOrderId);
        assertThat(((Number) dlqMessage.getMessageProperties().getHeader(ShopOrderListener.HEADER_RETRY_COUNT))
                        .longValue())
                .isEqualTo(2L);
        assertThat((String) dlqMessage.getMessageProperties().getHeader(ShopOrderListener.HEADER_EXCEPTION_MESSAGE))
                .contains("Unknown shop order " + missingOrderId);
        assertThat(processed.existsById(eventId)).isFalse();
    }

    private void publishRawEvent(ShopOrderEvent event) {
        String payload = json.writeValueAsString(event);
        rabbitTemplate.convertAndSend(
                RabbitTopologyConfig.SHOP_EXCHANGE, RabbitTopologyConfig.SHOP_CREATED_ROUTING_KEY, payload, msg -> {
                    msg.getMessageProperties().setDeliveryMode(MessageDeliveryMode.PERSISTENT);
                    msg.getMessageProperties().setContentType(MessageProperties.CONTENT_TYPE_JSON);
                    msg.getMessageProperties().setMessageId(event.eventId());
                    return msg;
                });
    }
}
