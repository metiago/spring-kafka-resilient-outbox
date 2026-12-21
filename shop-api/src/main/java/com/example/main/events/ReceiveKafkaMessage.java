package com.example.main.events;

import com.example.main.dto.ShopDTO;
import com.example.main.model.Shop;
import com.example.main.model.ShopStatus;
import com.example.main.repository.ShopRepository;
import com.example.main.service.DeadLetterService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class ReceiveKafkaMessage {

    private static final Logger LOGGER = LoggerFactory.getLogger(ReceiveKafkaMessage.class);

    public static final String SHOP_TOPIC_EVENT_NAME = "SHOP_TOPIC_EVENT";

    private final ShopRepository shopRepository;
    private final DeadLetterService deadLetterService;

    public ReceiveKafkaMessage(ShopRepository shopRepository, DeadLetterService deadLetterService) {
        this.shopRepository = shopRepository;
        this.deadLetterService = deadLetterService;
    }

    @RetryableTopic(
            attempts = "${shop.retry.attempts:4}",
            backOff =
                    @BackOff(
                            delayString = "${shop.retry.delay:1000}",
                            multiplier = 2.0,
                            maxDelayString = "${shop.retry.max-delay:10000}"))
    @KafkaListener(topics = SHOP_TOPIC_EVENT_NAME, groupId = "shop-api")
    @Transactional
    public void listenShopEvents(ShopDTO event) {
        LOGGER.info("Status [{}] received for shop [{}].", event.status(), event.identifier());

        Shop shop = shopRepository.findByIdentifier(event.identifier());
        if (shop == null) {
            throw new IllegalStateException("Unknown shop " + event.identifier());
        }
        if (!ShopStatus.isTerminal(event.status())) {
            LOGGER.warn(
                    "Ignoring non-terminal status [{}] for shop [{}] (event {})",
                    event.status(),
                    event.identifier(),
                    event.eventId());
            return;
        }
        if (!ShopStatus.PENDING.equals(shop.getStatus())) {
            LOGGER.info(
                    "Shop [{}] already {}; ignoring replayed status [{}] (event {})",
                    event.identifier(),
                    shop.getStatus(),
                    event.status(),
                    event.eventId());
            return;
        }
        shop.setStatus(event.status());
        shopRepository.save(shop);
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
