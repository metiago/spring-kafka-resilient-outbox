package com.example.main.events;

import com.example.main.dto.ShopDTO;
import com.example.main.dto.ShopItemDTO;
import com.example.main.repository.ProcessedEventRepository;
import com.example.main.repository.ProductRepository;
import java.util.ArrayList;
import java.util.Comparator;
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
    public static final String EVENT_TOPIC = "SHOP_TOPIC_EVENT";
    public static final String SUCCESS = "SUCCESS";
    public static final String ERROR = "ERROR";

    private final ProductRepository products;
    private final ProcessedEventRepository processed;
    private final KafkaTemplate<String, ShopDTO> kafka;

    public ReceiveKafkaMessage(
            ProductRepository products, ProcessedEventRepository processed, KafkaTemplate<String, ShopDTO> kafka) {
        this.products = products;
        this.processed = processed;
        this.kafka = kafka;
    }

    /**
     * Idempotent, all-or-nothing stock reservation. One DB transaction covers the processed-event record and every
     * stock change, and it commits only after the broker acknowledged the result event. If anything fails, nothing is
     * committed and the record is retried.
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
        String status = allReserved ? SUCCESS : ERROR;

        LOGGER.info("Order [{}] (event {}) validated: {}", shop.identifier(), shop.eventId(), status);

        var result = new ShopDTO(
                shop.eventId(), shop.identifier(), shop.dateShop(), status, shop.buyerIdentifier(), shop.items());

        try {
            kafka.send(EVENT_TOPIC, shop.identifier(), result).get();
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
            @Header(value = KafkaHeaders.EXCEPTION_MESSAGE, required = false) String exceptionMessage) {
        LOGGER.error("Message routed to DLT [{}]. Payload: {}. Reason: {}", topic, payload, exceptionMessage);
    }
}
