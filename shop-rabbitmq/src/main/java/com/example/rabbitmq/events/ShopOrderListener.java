package com.example.rabbitmq.events;

import com.example.rabbitmq.config.RabbitTopologyConfig;
import com.example.rabbitmq.dto.ShopOrderEvent;
import com.example.rabbitmq.service.ShopOrderProcessor;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

/**
 * Consumes from {@code shop.queue} and implements native RabbitMQ delayed retries via DLX + per-retry-queue TTL:
 *
 * <ul>
 *   <li>While {@code x-death} rejection count &lt; {@code maxRetries}: throws {@link AmqpRejectAndDontRequeueException}
 *       so RabbitMQ dead-letters the message to {@code shop.retry.1s}, which expires it back to {@code shop.queue}.
 *   <li>Once retries are exhausted: publishes the message (with failure metadata) to {@code shop.dlx -> shop.dlq} with
 *       publisher confirms and ACKs the original delivery.
 * </ul>
 */
@Component
public class ShopOrderListener {

    private static final Logger LOGGER = LoggerFactory.getLogger(ShopOrderListener.class);
    public static final String HEADER_EXCEPTION_MESSAGE = "x-exception-message";
    public static final String HEADER_RETRY_COUNT = "x-retry-count";

    private final ShopOrderProcessor processor;
    private final RabbitTemplate rabbitTemplate;
    private final ObjectMapper objectMapper;
    private final int maxRetries;

    public ShopOrderListener(
            ShopOrderProcessor processor,
            RabbitTemplate rabbitTemplate,
            ObjectMapper objectMapper,
            @Value("${shop.rabbit.max-retries:2}") int maxRetries) {
        this.processor = processor;
        this.rabbitTemplate = rabbitTemplate;
        this.objectMapper = objectMapper;
        this.maxRetries = maxRetries;
    }

    @RabbitListener(queues = RabbitTopologyConfig.SHOP_QUEUE)
    public void onMessage(Message message) {
        String body = new String(message.getBody(), StandardCharsets.UTF_8);
        try {
            ShopOrderEvent event = objectMapper.readValue(body, ShopOrderEvent.class);
            processor.process(event);
        } catch (Exception ex) {
            long retries = retryCount(message, RabbitTopologyConfig.SHOP_QUEUE);
            if (retries < maxRetries) {
                LOGGER.warn(
                        "Attempt {} failed for RabbitMQ message; dead-lettering to {} for delayed retry. Reason: {}",
                        retries + 1,
                        RabbitTopologyConfig.SHOP_RETRY_QUEUE,
                        ex.getMessage());
                throw new AmqpRejectAndDontRequeueException("Routing to retry queue after failure", ex);
            }

            LOGGER.error(
                    "Max retries ({}) exhausted for RabbitMQ message; routing to {}. Reason: {}",
                    maxRetries,
                    RabbitTopologyConfig.SHOP_DLQ,
                    ex.getMessage());
            publishToDlq(body, message, retries, ex);
        }
    }

    private void publishToDlq(String body, Message original, long retries, Exception ex) {
        try {
            CorrelationData correlation =
                    new CorrelationData(original.getMessageProperties().getMessageId());
            rabbitTemplate.convertAndSend(
                    RabbitTopologyConfig.SHOP_DLX,
                    RabbitTopologyConfig.SHOP_DLQ_ROUTING_KEY,
                    body,
                    dlqMessage -> {
                        dlqMessage.getMessageProperties().setDeliveryMode(MessageDeliveryMode.PERSISTENT);
                        dlqMessage
                                .getMessageProperties()
                                .setContentType(original.getMessageProperties().getContentType());
                        dlqMessage
                                .getMessageProperties()
                                .setMessageId(original.getMessageProperties().getMessageId());
                        dlqMessage.getMessageProperties().setHeader(HEADER_RETRY_COUNT, retries);
                        dlqMessage
                                .getMessageProperties()
                                .setHeader(HEADER_EXCEPTION_MESSAGE, ex.getMessage() != null ? ex.getMessage() : "");
                        return dlqMessage;
                    },
                    correlation);
            CorrelationData.Confirm confirm = correlation.getFuture().get(10, TimeUnit.SECONDS);
            if (!confirm.ack()) {
                throw new IllegalStateException("RabbitMQ NACKed DLQ publish: " + confirm.reason());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while publishing message to DLQ", e);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to publish message to DLQ", e);
        }
    }

    static long retryCount(Message message, String queueName) {
        List<Map<String, ?>> xDeath = message.getMessageProperties().getXDeathHeader();
        if (xDeath == null) {
            return 0;
        }
        long count = 0;
        for (Map<String, ?> entry : xDeath) {
            if (queueName.equals(String.valueOf(entry.get("queue")))
                    && "rejected".equals(String.valueOf(entry.get("reason")))) {
                Object rawCount = entry.get("count");
                if (rawCount instanceof Number number) {
                    count += number.longValue();
                }
            }
        }
        return count;
    }
}
