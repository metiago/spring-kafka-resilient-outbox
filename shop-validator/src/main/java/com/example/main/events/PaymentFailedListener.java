package com.example.main.events;

import com.example.main.dto.ShopDTO;
import com.example.main.dto.ShopItemDTO;
import com.example.main.repository.ProcessedEventRepository;
import com.example.main.repository.ProductRepository;
import com.example.main.service.DeadLetterService;
import java.util.Comparator;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class PaymentFailedListener {

    private static final Logger LOGGER = LoggerFactory.getLogger(PaymentFailedListener.class);

    private final ProductRepository products;
    private final ProcessedEventRepository processed;
    private final KafkaTemplate<String, ShopDTO> kafka;
    private final DeadLetterService deadLetterService;

    public PaymentFailedListener(
            ProductRepository products,
            ProcessedEventRepository processed,
            KafkaTemplate<String, ShopDTO> kafka,
            DeadLetterService deadLetterService) {
        this.products = products;
        this.processed = processed;
        this.kafka = kafka;
        this.deadLetterService = deadLetterService;
    }

    /**
     * Compensating Saga transaction: when payment fails in {@code shop-payment}, restores reserved inventory in sorted
     * {@code productIdentifier} order (preventing deadlocks with concurrent reservations) and synchronously publishes
     * {@code ERROR} to {@code SHOP_TOPIC_EVENT}. Uses a distinct {@code COMPENSATE:} prefix in {@code processed_events}
     * so it cannot collide with the original reservation event id.
     */
    @RetryableTopic(
            attempts = "${shop.retry.attempts:4}",
            backOff =
                    @BackOff(
                            delayString = "${shop.retry.delay:1000}",
                            multiplier = 2.0,
                            maxDelayString = "${shop.retry.max-delay:10000}"))
    @KafkaListener(topics = ReceiveKafkaMessage.PAYMENT_FAILED_TOPIC, groupId = "shop-validator")
    @Transactional
    public void listenPaymentFailed(ShopDTO shop) {
        if (shop.eventId() == null) {
            LOGGER.info("Skipping payment-failed event with missing eventId for order [{}]", shop.identifier());
            return;
        }

        String compensationKey = ReceiveKafkaMessage.COMPENSATION_PREFIX + shop.eventId();
        if (processed.existsById(compensationKey) || processed.claim(compensationKey) == 0) {
            LOGGER.info("Skipping duplicate compensation event: {}", compensationKey);
            return;
        }

        if (shop.items() != null) {
            shop.items().stream()
                    .sorted(Comparator.comparing(ShopItemDTO::productIdentifier))
                    .forEach(item -> {
                        if (item.amount() != null && item.amount() > 0) {
                            products.incrementStock(item.productIdentifier(), item.amount());
                        }
                    });
        }

        LOGGER.info(
                "Compensated inventory for order [{}] (payment-failed event {}); publishing ERROR to [{}]",
                shop.identifier(),
                shop.eventId(),
                ReceiveKafkaMessage.EVENT_TOPIC);

        var result = new ShopDTO(
                UUID.randomUUID().toString(),
                shop.identifier(),
                shop.dateShop(),
                ReceiveKafkaMessage.ERROR,
                shop.buyerIdentifier(),
                shop.items());

        try {
            kafka.send(ReceiveKafkaMessage.EVENT_TOPIC, shop.identifier(), result)
                    .get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(
                    "Interrupted while publishing compensation ERROR for event " + shop.eventId(), e);
        } catch (ExecutionException e) {
            throw new IllegalStateException(
                    "Broker did not acknowledge compensation ERROR for event " + shop.eventId(), e.getCause());
        }
    }

    @DltHandler
    public void handleDlt(
            @Payload(required = false) ShopDTO payload,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(value = KafkaHeaders.ORIGINAL_TOPIC, required = false) String originalTopic,
            @Header(value = KafkaHeaders.RECEIVED_KEY, required = false) String messageKey,
            @Header(value = KafkaHeaders.EXCEPTION_MESSAGE, required = false) String exceptionMessage) {
        LOGGER.error("Message routed to DLT [{}]. Payload: {}. Reason: {}", topic, payload, exceptionMessage);
        deadLetterService.record(originalTopic, topic, messageKey, payload, exceptionMessage);
    }
}
