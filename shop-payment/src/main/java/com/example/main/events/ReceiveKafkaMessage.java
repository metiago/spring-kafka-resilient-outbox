package com.example.main.events;

import com.example.main.dto.ShopDTO;
import com.example.main.repository.ProcessedEventRepository;
import com.example.main.service.LedgerPaymentService;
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

    public static final String STOCK_RESERVED_TOPIC = "SHOP_STOCK_RESERVED_TOPIC";
    public static final String EVENT_TOPIC = "SHOP_TOPIC_EVENT";
    public static final String PAYMENT_FAILED_TOPIC = "SHOP_PAYMENT_FAILED_TOPIC";
    public static final String SUCCESS = "SUCCESS";
    public static final String PAYMENT_FAILED = "PAYMENT_FAILED";

    private final ProcessedEventRepository processed;
    private final LedgerPaymentService ledgerPaymentService;
    private final KafkaTemplate<String, ShopDTO> kafka;

    public ReceiveKafkaMessage(
            ProcessedEventRepository processed,
            LedgerPaymentService ledgerPaymentService,
            KafkaTemplate<String, ShopDTO> kafka) {
        this.processed = processed;
        this.ledgerPaymentService = ledgerPaymentService;
        this.kafka = kafka;
    }

    /**
     * Idempotent payment settlement. One DB transaction covers the processed-event record, sorted row locks, balance
     * updates, and double-entry ledger entries, and commits only after the broker acknowledged the downstream event.
     */
    @RetryableTopic(
            attempts = "${shop.retry.attempts:4}",
            backOff =
                    @BackOff(
                            delayString = "${shop.retry.delay:1000}",
                            multiplier = 2.0,
                            maxDelayString = "${shop.retry.max-delay:10000}"))
    @KafkaListener(topics = STOCK_RESERVED_TOPIC, groupId = "shop-payment")
    @Transactional
    public void listenStockReserved(ShopDTO shop) {
        if (shop.eventId() == null || processed.existsById(shop.eventId()) || processed.claim(shop.eventId()) == 0) {
            LOGGER.info("Skipping duplicate or missing eventId: {}", shop.eventId());
            return;
        }

        boolean settled = ledgerPaymentService.settlePayment(shop);
        String targetTopic = settled ? EVENT_TOPIC : PAYMENT_FAILED_TOPIC;
        String status = settled ? SUCCESS : PAYMENT_FAILED;

        LOGGER.info(
                "Payment for order [{}] (event {}) outcome: {} -> topic [{}]",
                shop.identifier(),
                shop.eventId(),
                status,
                targetTopic);

        var result = new ShopDTO(
                UUID.randomUUID().toString(),
                shop.identifier(),
                shop.dateShop(),
                status,
                shop.buyerIdentifier(),
                shop.items());

        try {
            kafka.send(targetTopic, shop.identifier(), result).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(
                    "Interrupted while publishing payment result of event " + shop.eventId(), e);
        } catch (ExecutionException e) {
            throw new IllegalStateException(
                    "Broker did not acknowledge payment result of event " + shop.eventId(), e.getCause());
        }
    }

    @DltHandler
    public void handleDlt(
            @Payload(required = false) ShopDTO payload,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(value = KafkaHeaders.EXCEPTION_MESSAGE, required = false) String exceptionMessage) {
        LOGGER.error("Message routed to DLT [{}]. Payload: {}. Reason: {}", topic, payload, exceptionMessage);
    }
}
