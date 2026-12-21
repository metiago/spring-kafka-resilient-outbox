package com.example.rabbitmq.events;

import com.example.rabbitmq.model.OutboxEvent;
import com.example.rabbitmq.repository.OutboxEventRepository;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Relays outbox rows to RabbitMQ Quorum Queues with at-least-once semantics. Marks a row published only after RabbitMQ
 * returns a positive publisher confirm ({@code ack=true}), mirroring {@code kafka.send(...).get()} in {@code shop-api}.
 */
@Component
public class RabbitOutboxPoller {

    private static final Logger LOGGER = LoggerFactory.getLogger(RabbitOutboxPoller.class);

    private final OutboxEventRepository repository;
    private final RabbitTemplate rabbitTemplate;
    private final int batchSize;

    public RabbitOutboxPoller(
            OutboxEventRepository repository,
            RabbitTemplate rabbitTemplate,
            @Value("${outbox.batch-size:100}") int batchSize) {
        this.repository = repository;
        this.rabbitTemplate = rabbitTemplate;
        this.batchSize = batchSize;
    }

    @Scheduled(fixedDelayString = "${outbox.poll-interval:1000}")
    @Transactional
    public void publishPending() {
        for (OutboxEvent event : repository.lockNextUnpublished(batchSize)) {
            try {
                CorrelationData correlation = new CorrelationData(event.getEventId());
                rabbitTemplate.convertAndSend(
                        event.getExchangeName(),
                        event.getRoutingKey(),
                        event.getPayload(),
                        message -> {
                            message.getMessageProperties().setDeliveryMode(MessageDeliveryMode.PERSISTENT);
                            message.getMessageProperties().setContentType(MessageProperties.CONTENT_TYPE_JSON);
                            message.getMessageProperties().setMessageId(event.getEventId());
                            return message;
                        },
                        correlation);
                CorrelationData.Confirm confirm = correlation.getFuture().get(10, TimeUnit.SECONDS);
                if (!confirm.ack()) {
                    LOGGER.error(
                            "RabbitMQ NACKed outbox event {} ({}); retrying on next poll",
                            event.getEventId(),
                            confirm.reason());
                    return;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                LOGGER.warn("Outbox relay interrupted before event {} was confirmed", event.getEventId());
                return;
            } catch (Exception e) {
                LOGGER.error("Outbox publish failed for event {}; retrying on next poll", event.getEventId(), e);
                return;
            }
            event.markPublished();
        }
    }
}
