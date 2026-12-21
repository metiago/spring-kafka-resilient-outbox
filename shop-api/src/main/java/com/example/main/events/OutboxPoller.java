package com.example.main.events;

import com.example.main.model.OutboxEvent;
import com.example.main.repository.OutboxEventRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Relays outbox rows to Kafka with at-least-once semantics. Payloads are already JSON strings and go out through
 * {@code StringSerializer} unchanged. A row is marked published only after the broker acknowledged the write.
 */
@Component
@ConditionalOnProperty(name = "outbox.poller.enabled", havingValue = "true", matchIfMissing = true)
public class OutboxPoller {

    private static final Logger LOGGER = LoggerFactory.getLogger(OutboxPoller.class);

    private final OutboxEventRepository repository;
    private final KafkaTemplate<String, String> kafka;
    private final int batchSize;

    public OutboxPoller(
            OutboxEventRepository repository,
            KafkaTemplate<String, String> kafka,
            @Value("${outbox.batch-size:100}") int batchSize) {
        this.repository = repository;
        this.kafka = kafka;
        this.batchSize = batchSize;
    }

    @Scheduled(fixedDelayString = "${outbox.poll-interval:1000}")
    @Transactional
    public void publishPending() {
        for (OutboxEvent event : repository.lockNextUnpublished(batchSize)) {
            try {
                kafka.send(event.getTopic(), event.getMessageKey(), event.getPayload())
                        .get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                LOGGER.warn("Outbox relay interrupted before event {} was acknowledged", event.getEventId());
                return;
            } catch (Exception e) {
                // Stop the batch but keep the rows already acknowledged as published: rethrowing here would roll
                // back their flags and re-send them on the next poll. This row stays unpublished and is retried.
                LOGGER.error("Outbox publish failed for event {}; retrying on next poll", event.getEventId(), e);
                return;
            }
            event.markPublished();
        }
    }
}
