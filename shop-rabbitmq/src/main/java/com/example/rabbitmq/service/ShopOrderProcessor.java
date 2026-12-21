package com.example.rabbitmq.service;

import com.example.rabbitmq.dto.ShopOrderEvent;
import com.example.rabbitmq.model.ShopOrder;
import com.example.rabbitmq.repository.ProcessedEventRepository;
import com.example.rabbitmq.repository.ShopOrderRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class ShopOrderProcessor {

    private static final Logger LOGGER = LoggerFactory.getLogger(ShopOrderProcessor.class);

    private final ProcessedEventRepository processedRepository;
    private final ShopOrderRepository orderRepository;

    public ShopOrderProcessor(ProcessedEventRepository processedRepository, ShopOrderRepository orderRepository) {
        this.processedRepository = processedRepository;
        this.orderRepository = orderRepository;
    }

    /**
     * Atomically claims {@code eventId} via {@code INSERT ... ON CONFLICT DO NOTHING} and transitions the order to
     * {@code SUCCESS} in a single database transaction. If the order is missing or processing throws, the transaction
     * rolls back both the order change and the {@code processed_events} claim so a delayed retry can succeed later.
     *
     * @return {@code true} if the event was processed, {@code false} if it was skipped as a duplicate
     */
    @Transactional
    public boolean process(ShopOrderEvent event) {
        if (event.eventId() == null || processedRepository.claim(event.eventId()) == 0) {
            LOGGER.info("Skipping duplicate or missing eventId: {}", event.eventId());
            return false;
        }

        ShopOrder order = orderRepository
                .findByIdentifier(event.identifier())
                .orElseThrow(() -> new IllegalStateException("Unknown shop order " + event.identifier()));

        order.markSuccess();
        orderRepository.save(order);
        LOGGER.info("Processed RabbitMQ event {} for order [{}] -> SUCCESS", event.eventId(), event.identifier());
        return true;
    }
}
