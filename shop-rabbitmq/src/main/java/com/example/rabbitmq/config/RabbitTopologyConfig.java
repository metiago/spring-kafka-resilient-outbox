package com.example.rabbitmq.config;

import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Declares a Raft-replicated Quorum Queue topology with native DLX + TTL delayed retries:
 *
 * <pre>
 * shop.exchange (shop.created) -> shop.queue (quorum)
 *                                    | (nack, requeue=false)
 *                                    v
 *                         shop.retry.exchange (shop.retry)
 *                                    |
 *                                    v
 *                            shop.retry.1s (quorum, TTL)
 *                                    | (TTL expires -> DLX back to shop.exchange)
 *                                    v
 *                              shop.queue  ---(max retries exhausted)---> shop.dlx -> shop.dlq (quorum)
 * </pre>
 */
@Configuration
public class RabbitTopologyConfig {

    public static final String SHOP_EXCHANGE = "shop.exchange";
    public static final String SHOP_RETRY_EXCHANGE = "shop.retry.exchange";
    public static final String SHOP_DLX = "shop.dlx";

    public static final String SHOP_QUEUE = "shop.queue";
    public static final String SHOP_RETRY_QUEUE = "shop.retry.1s";
    public static final String SHOP_DLQ = "shop.dlq";

    public static final String SHOP_CREATED_ROUTING_KEY = "shop.created";
    public static final String SHOP_RETRY_ROUTING_KEY = "shop.retry";
    public static final String SHOP_DLQ_ROUTING_KEY = "shop.dlq";

    @Bean
    DirectExchange shopExchange() {
        return new DirectExchange(SHOP_EXCHANGE, true, false);
    }

    @Bean
    DirectExchange shopRetryExchange() {
        return new DirectExchange(SHOP_RETRY_EXCHANGE, true, false);
    }

    @Bean
    DirectExchange shopDlx() {
        return new DirectExchange(SHOP_DLX, true, false);
    }

    @Bean
    Queue shopQueue() {
        return QueueBuilder.durable(SHOP_QUEUE)
                .quorum()
                .deadLetterExchange(SHOP_RETRY_EXCHANGE)
                .deadLetterRoutingKey(SHOP_RETRY_ROUTING_KEY)
                .build();
    }

    @Bean
    Queue shopRetryQueue(@Value("${shop.rabbit.retry-ttl-ms:1000}") int retryTtlMs) {
        return QueueBuilder.durable(SHOP_RETRY_QUEUE)
                .quorum()
                .ttl(retryTtlMs)
                .deadLetterExchange(SHOP_EXCHANGE)
                .deadLetterRoutingKey(SHOP_CREATED_ROUTING_KEY)
                .build();
    }

    @Bean
    Queue shopDlq() {
        return QueueBuilder.durable(SHOP_DLQ).quorum().build();
    }

    @Bean
    Binding shopQueueBinding(Queue shopQueue, DirectExchange shopExchange) {
        return BindingBuilder.bind(shopQueue).to(shopExchange).with(SHOP_CREATED_ROUTING_KEY);
    }

    @Bean
    Binding shopRetryBinding(Queue shopRetryQueue, DirectExchange shopRetryExchange) {
        return BindingBuilder.bind(shopRetryQueue).to(shopRetryExchange).with(SHOP_RETRY_ROUTING_KEY);
    }

    @Bean
    Binding shopDlqBinding(Queue shopDlq, DirectExchange shopDlx) {
        return BindingBuilder.bind(shopDlq).to(shopDlx).with(SHOP_DLQ_ROUTING_KEY);
    }
}
