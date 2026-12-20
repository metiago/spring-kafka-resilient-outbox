package com.example.main;

import static com.example.main.KafkaTestSupport.keyed;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.main.controller.ShopController;
import com.example.main.dto.ShopDTO;
import com.example.main.dto.ShopItemDTO;
import com.example.main.events.OutboxPoller;
import com.example.main.events.ReceiveKafkaMessage;
import com.example.main.model.OutboxEvent;
import com.example.main.model.Shop;
import com.example.main.model.ShopItem;
import com.example.main.repository.OutboxEventRepository;
import com.example.main.repository.ShopRepository;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@SpringBootTest(
        properties = {
            "outbox.poll-interval=3600000", // the scheduler fires once at startup; tests drive the relay explicitly
            "shop.retry.delay=100",
            "shop.retry.max-delay=200"
        })
@EmbeddedKafka(
        partitions = 1,
        topics = {ShopController.SHOP_TOPIC, ReceiveKafkaMessage.SHOP_TOPIC_EVENT_NAME},
        bootstrapServersProperty = "spring.kafka.bootstrap-servers")
@Import(TestcontainersConfig.class)
@ExtendWith(OutputCaptureExtension.class)
class ShopApiIntegrationTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final String DLT = ReceiveKafkaMessage.SHOP_TOPIC_EVENT_NAME + "-dlt";

    @Autowired
    EmbeddedKafkaBroker broker;

    @Autowired
    ShopController controller;

    @Autowired
    OutboxPoller poller;

    @Autowired
    ShopRepository shops;

    @Autowired
    OutboxEventRepository outbox;

    @Autowired
    TransactionTemplate tx;

    @Autowired
    ObjectMapper json;

    @Test
    void savesPendingShopWithOutboxEventAndRelaysRawJsonExactlyOnce() {
        ShopDTO created = controller.saveShop(
                new ShopDTO(null, null, null, null, "buyer-1", List.of(new ShopItemDTO("p-1", 2, 9.9f))));

        assertThat(shops.findByIdentifier(created.identifier()).getStatus()).isEqualTo("PENDING");

        poller.publishPending();
        poller.publishPending(); // a second pass must not re-send an acknowledged row

        assertThat(outbox.findAll())
                .filteredOn(e -> e.getEventId().equals(created.eventId()))
                .singleElement()
                .satisfies(e -> assertThat(e.isPublished()).isTrue());

        List<org.apache.kafka.clients.consumer.ConsumerRecord<String, byte[]>> records = KafkaTestSupport.await(
                brokers(), ShopController.SHOP_TOPIC, keyed(created.identifier()), 2, Duration.ofSeconds(3));
        assertThat(records).hasSize(1);

        // Serialized once: the record value is a JSON object, not a JSON string containing escaped JSON.
        JsonNode value = json.readTree(records.getFirst().value());
        assertThat(value.isObject()).isTrue();
        assertThat(value.get("eventId").asString()).isEqualTo(created.eventId());
        assertThat(value.get("status").asString()).isEqualTo("PENDING");
    }

    @Test
    void terminalStatusIsNeverOverwrittenByReplayedOrOutOfOrderEvents() {
        String shopId = persistPendingShop();

        sendStatus(shopId, "SUCCESS");
        await().atMost(TIMEOUT).until(() -> "SUCCESS".equals(statusOf(shopId)));

        // Replay / late duplicate carrying a different outcome, followed by a marker on the same (single) partition.
        sendStatus(shopId, "ERROR");
        String marker = persistPendingShop();
        sendStatus(marker, "ERROR");
        await().atMost(TIMEOUT).until(() -> "ERROR".equals(statusOf(marker)));

        assertThat(statusOf(shopId)).isEqualTo("SUCCESS");
    }

    @Test
    void listenerFailureIsRetriedThenDeadLetteredAsJson(CapturedOutput output) {
        String unknownShop = "missing-" + UUID.randomUUID();
        sendStatus(unknownShop, "SUCCESS");

        var dead = KafkaTestSupport.await(brokers(), DLT, keyed(unknownShop), 1, TIMEOUT);
        assertThat(dead).hasSize(1);
        JsonNode value = json.readTree(dead.getFirst().value());
        assertThat(value.get("identifier").asString()).isEqualTo(unknownShop);

        await().atMost(TIMEOUT)
                .until(() -> output.getOut().contains("Message routed to DLT [" + DLT + "]")
                        && output.getOut().contains(unknownShop));
    }

    @Test
    void poisonPillIsQuarantinedInDltWithoutBlockingConsumer(CapturedOutput output) {
        String key = "poison-" + UUID.randomUUID();
        byte[] garbage = ("{not json " + key).getBytes(StandardCharsets.UTF_8);
        KafkaTestSupport.send(brokers(), ReceiveKafkaMessage.SHOP_TOPIC_EVENT_NAME, key, garbage);

        var dead = KafkaTestSupport.await(brokers(), DLT, keyed(key), 1, TIMEOUT);
        assertThat(dead).hasSize(1);
        assertThat(dead.getFirst().value()).isNotEmpty();

        await().atMost(TIMEOUT)
                .until(() -> output.getOut().contains("threw an error at topic " + DLT)
                        && output.getOut().contains("No further action will be taken with this record"));

        // Consumer must keep processing valid records on the same partition after the poison pill.
        String shopId = persistPendingShop();
        sendStatus(shopId, "SUCCESS");
        await().atMost(TIMEOUT).until(() -> "SUCCESS".equals(statusOf(shopId)));
    }

    @Test
    void concurrentPollersNeverClaimTheSameOutboxRows() throws Exception {
        List<Long> inserted = tx.execute(s -> {
            List<Long> ids = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                String id = UUID.randomUUID().toString();
                ids.add(outbox.save(new OutboxEvent(id, "LOCK_TEST", id, "{}")).getId());
            }
            return ids;
        });

        CountDownLatch firstLocked = new CountDownLatch(1);
        CountDownLatch secondDone = new CountDownLatch(1);
        CompletableFuture<Set<Long>> first = CompletableFuture.supplyAsync(() -> tx.execute(s -> {
            Set<Long> ids = ids(outbox.lockNextUnpublished(2));
            firstLocked.countDown();
            try {
                secondDone.await(10, TimeUnit.SECONDS); // keep the row locks while the second poller runs
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return ids;
        }));

        assertThat(firstLocked.await(10, TimeUnit.SECONDS)).isTrue();
        Set<Long> second = tx.execute(s -> ids(outbox.lockNextUnpublished(100)));
        secondDone.countDown();
        Set<Long> firstIds = first.get(10, TimeUnit.SECONDS);

        assertThat(firstIds).hasSize(2).isSubsetOf(inserted);
        assertThat(second).doesNotContainAnyElementsOf(firstIds);
        assertThat(second)
                .containsAll(
                        inserted.stream().filter(id -> !firstIds.contains(id)).toList());

        outbox.deleteAllById(inserted); // keep these out of the relay used by other tests
    }

    private String brokers() {
        return broker.getBrokersAsString();
    }

    private static Set<Long> ids(List<OutboxEvent> events) {
        return events.stream().map(OutboxEvent::getId).collect(Collectors.toSet());
    }

    private String persistPendingShop() {
        Shop shop = new Shop();
        shop.setIdentifier(UUID.randomUUID().toString());
        shop.setStatus("PENDING");
        shop.setDateShop(LocalDate.now());
        shop.setBuyerIdentifier("buyer");
        ShopItem item = new ShopItem();
        item.setProductIdentifier("p-1");
        item.setAmount(1);
        item.setPrice(1f);
        item.setShop(shop);
        shop.setItems(List.of(item));
        return shops.save(shop).getIdentifier();
    }

    private String statusOf(String identifier) {
        return shops.findByIdentifier(identifier).getStatus();
    }

    private void sendStatus(String identifier, String status) {
        var event = new ShopDTO(UUID.randomUUID().toString(), identifier, LocalDate.now(), status, "buyer", List.of());
        KafkaTestSupport.send(
                brokers(),
                ReceiveKafkaMessage.SHOP_TOPIC_EVENT_NAME,
                identifier,
                json.writeValueAsString(event).getBytes(StandardCharsets.UTF_8));
    }
}
