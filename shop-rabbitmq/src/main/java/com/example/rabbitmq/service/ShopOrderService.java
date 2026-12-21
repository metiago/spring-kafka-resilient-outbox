package com.example.rabbitmq.service;

import com.example.rabbitmq.config.RabbitTopologyConfig;
import com.example.rabbitmq.dto.ShopOrderEvent;
import com.example.rabbitmq.model.OutboxEvent;
import com.example.rabbitmq.model.ShopOrder;
import com.example.rabbitmq.repository.OutboxEventRepository;
import com.example.rabbitmq.repository.ShopOrderRepository;
import java.util.List;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

@Service
public class ShopOrderService {

    private final ShopOrderRepository orderRepository;
    private final OutboxEventRepository outboxRepository;
    private final ObjectMapper objectMapper;

    public ShopOrderService(
            ShopOrderRepository orderRepository, OutboxEventRepository outboxRepository, ObjectMapper objectMapper) {
        this.orderRepository = orderRepository;
        this.outboxRepository = outboxRepository;
        this.objectMapper = objectMapper;
    }

    @Transactional(readOnly = true)
    public List<ShopOrder> findAll() {
        return orderRepository.findAll();
    }

    /**
     * Persists a {@code PENDING} order and its {@code outbox_events} row in a single database transaction — the exact
     * same transactional outbox invariant used in the Kafka service.
     */
    @Transactional
    public ShopOrderEvent createOrder(String buyerIdentifier) {
        String identifier = UUID.randomUUID().toString();
        String eventId = UUID.randomUUID().toString();

        orderRepository.save(new ShopOrder(identifier, buyerIdentifier, ShopOrder.PENDING));

        ShopOrderEvent event = new ShopOrderEvent(eventId, identifier, buyerIdentifier, ShopOrder.PENDING);
        String payload = objectMapper.writeValueAsString(event);
        outboxRepository.save(new OutboxEvent(
                eventId, RabbitTopologyConfig.SHOP_EXCHANGE, RabbitTopologyConfig.SHOP_CREATED_ROUTING_KEY, payload));
        return event;
    }
}
