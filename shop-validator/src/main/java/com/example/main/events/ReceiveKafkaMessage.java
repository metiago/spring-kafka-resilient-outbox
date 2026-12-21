package com.example.main.events;

import com.example.main.dto.ShopDTO;
import com.example.main.dto.ShopItemDTO;
import com.example.main.repository.ProcessedEventRepository;
import com.example.main.repository.ProductRepository;
import com.example.main.service.DeadLetterService;
import java.util.ArrayList;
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
public class ReceiveKafkaMessage {

    private static final Logger LOGGER = LoggerFactory.getLogger(ReceiveKafkaMessage.class);

    public static final String SHOP_TOPIC = "SHOP_TOPIC";
    public static final String STOCK_RESERVED_TOPIC = "SHOP_STOCK_RESERVED_TOPIC";
    public static final String PAYMENT_FAILED_TOPIC = "SHOP_PAYMENT_FAILED_TOPIC";
    public static final String EVENT_TOPIC = "SHOP_TOPIC_EVENT";
    public static final String STOCK_RESERVED = "STOCK_RESERVED";
    public static final String SUCCESS = "SUCCESS";
    public static final String ERROR = "ERROR";
    public static final String COMPENSATION_PREFIX = "COMPENSATE:";

    private final ProductRepository products;
    private final ProcessedEventRepository processed;
    private final KafkaTemplate<String, ShopDTO> kafka;
    private final DeadLetterService deadLetterService;

    public ReceiveKafkaMessage(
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
     * Idempotent, all-or-nothing stock reservation. One DB transaction covers the processed-event record and every
     * stock change, and it commits only after the broker acknowledged the downstream event. On success, forwards a
     * fresh event to {@code SHOP_STOCK_RESERVED_TOPIC} for payment settlement; on failure, publishes {@code ERROR} to
     * {@code SHOP_TOPIC_EVENT}.
     */
    @RetryableTopic(
            attempts = "${shop.retry.attempts:4}",
            backOff =
                    @BackOff(
                            delayString = "${shop.retry.delay:1000}",
                            multiplier = 2.0,
                            maxDelayString = "${shop.retry.max-delay:10000}"))
    @KafkaListener(topics = SHOP_TOPIC, groupId = "shop-validator")
    @Transactional
    public void listenShopTopic(ShopDTO shop) {
        if (shop.eventId() == null || processed.existsById(shop.eventId()) || processed.claim(shop.eventId()) == 0) {
            LOGGER.info("Skipping duplicate or missing eventId: {}", shop.eventId());
            return;
        }

        boolean allReserved = reserveAllItems(shop);
        String targetTopic = allReserved ? STOCK_RESERVED_TOPIC : EVENT_TOPIC;
        String status = allReserved ? STOCK_RESERVED : ERROR;
        String outboundEventId = allReserved ? UUID.randomUUID().toString() : shop.eventId();

        LOGGER.info(
                "Order [{}] (event {}) validated: {} -> topic [{}]",
                shop.identifier(),
                shop.eventId(),
                status,
                targetTopic);

        var result = new ShopDTO(
                outboundEventId, shop.identifier(), shop.dateShop(), status, shop.buyerIdentifier(), shop.items());

        try {
            kafka.send(targetTopic, shop.identifier(), result).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while publishing result of event " + shop.eventId(), e);
        } catch (ExecutionException e) {
            throw new IllegalStateException(
                    "Broker did not acknowledge result of event " + shop.eventId(), e.getCause());
        }
    }

    private boolean reserveAllItems(ShopDTO shop) {
        if (shop.items() == null || shop.items().isEmpty()) {
            return false;
        }

        var sortedItems = shop.items().stream()
                .sorted(Comparator.comparing(ShopItemDTO::productIdentifier))
                .toList();

        var reserved = new ArrayList<ShopItemDTO>();
        for (var item : sortedItems) {
            if (item.amount() == null
                    || item.amount() <= 0
                    || products.decrementIfAvailable(item.productIdentifier(), item.amount()) != 1) {
                reserved.forEach(r -> products.incrementStock(r.productIdentifier(), r.amount()));
                return false;
            }
            reserved.add(item);
        }
        return true;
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
