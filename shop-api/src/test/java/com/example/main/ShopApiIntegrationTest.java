package com.example.main;

import static com.example.main.KafkaTestSupport.keyed;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.main.controller.ShopController;
import com.example.main.dto.DeadLetterEventDTO;
import com.example.main.dto.ShopDTO;
import com.example.main.dto.ShopItemDTO;
import com.example.main.events.OutboxPoller;
import com.example.main.events.ReceiveKafkaMessage;
import com.example.main.model.DeadLetterStatus;
import com.example.main.model.OutboxEvent;
import com.example.main.model.Shop;
import com.example.main.model.ShopItem;
import com.example.main.repository.DeadLetterEventRepository;
import com.example.main.repository.OutboxEventRepository;
import com.example.main.repository.ShopRepository;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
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

    private final HttpClient httpClient = HttpClient.newHttpClient();

    @LocalServerPort
    int port;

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
    DeadLetterEventRepository deadLetters;

    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    TransactionTemplate tx;

    @Autowired
    ObjectMapper json;

    @Test
    void savesPendingShopWithOutboxEventAndRelaysRawJsonExactlyOnce() {
        ResponseEntity<String> response = controller.saveShop(
                null, new ShopDTO(null, null, null, null, "buyer-1", List.of(new ShopItemDTO("p-1", 2, 9.9f))));
        assertThat(response.getStatusCode().value()).isEqualTo(200);
        ShopDTO created = json.readValue(response.getBody(), ShopDTO.class);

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
    void concurrentRequestsWithSameIdempotencyKeyPersistOnlyOneOrderAndMismatchReturns422() throws Exception {
        String idempotencyKey = "idem-concurrent-" + UUID.randomUUID();
        String buyer = "buyer-idem-" + UUID.randomUUID();
        ShopDTO payload = new ShopDTO(null, null, null, null, buyer, List.of(new ShopItemDTO("p-idem", 2, 19.5f)));
        String payloadJson = json.writeValueAsString(payload);

        int concurrency = 10;
        CountDownLatch ready = new CountDownLatch(concurrency);
        CountDownLatch start = new CountDownLatch(1);

        List<CompletableFuture<HttpResponse<String>>> futures = new ArrayList<>();
        try (var executor = Executors.newFixedThreadPool(concurrency)) {
            for (int i = 0; i < concurrency; i++) {
                futures.add(CompletableFuture.supplyAsync(
                        () -> {
                            ready.countDown();
                            try {
                                start.await(10, TimeUnit.SECONDS);
                                return postShop(idempotencyKey, payloadJson);
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        },
                        executor));
            }
            assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
            start.countDown();

            List<HttpResponse<String>> responses = futures.stream()
                    .map(f -> f.orTimeout(15, TimeUnit.SECONDS).join())
                    .toList();

            assertThat(responses).allSatisfy(r -> assertThat(r.statusCode()).isEqualTo(200));

            Set<String> identifiers = responses.stream()
                    .map(r -> json.readValue(r.body(), ShopDTO.class).identifier())
                    .collect(Collectors.toSet());
            assertThat(identifiers).hasSize(1);

            String onlyOrderId = identifiers.iterator().next();
            Integer persistedShops =
                    jdbc.queryForObject("select count(*) from shop where buyer_identifier = ?", Integer.class, buyer);
            Integer persistedOutbox = jdbc.queryForObject(
                    "select count(*) from outbox_events where message_key = ?", Integer.class, onlyOrderId);
            assertThat(persistedShops).isEqualTo(1);
            assertThat(persistedOutbox).isEqualTo(1);

            // Reusing the same key with a different payload must fail with 422 Unprocessable Entity.
            ShopDTO differentPayload =
                    new ShopDTO(null, null, null, null, buyer, List.of(new ShopItemDTO("p-idem", 99, 19.5f)));
            HttpResponse<String> mismatchResponse = postShop(idempotencyKey, json.writeValueAsString(differentPayload));
            assertThat(mismatchResponse.statusCode()).isEqualTo(422);

            Integer shopsAfterMismatch =
                    jdbc.queryForObject("select count(*) from shop where buyer_identifier = ?", Integer.class, buyer);
            assertThat(shopsAfterMismatch).isEqualTo(1);

            poller.publishPending(); // leave no unpublished outbox rows for subsequent poller-locking tests
        }
    }

    @Test
    void inProgressIdempotencyKeyReturns409Conflict() throws Exception {
        String idempotencyKey = "idem-in-progress-" + UUID.randomUUID();
        jdbc.update(
                "insert into idempotency_keys (idempotency_key, request_hash, status, created_at, expires_at)"
                        + " values (?, ?, 'IN_PROGRESS', now(), ?)",
                idempotencyKey,
                "a".repeat(64),
                java.sql.Timestamp.from(Instant.now().plus(Duration.ofHours(1))));

        ShopDTO payload =
                new ShopDTO(null, null, null, null, "buyer-conflict", List.of(new ShopItemDTO("p-1", 1, 10f)));
        HttpResponse<String> response = postShop(idempotencyKey, json.writeValueAsString(payload));
        assertThat(response.statusCode()).isEqualTo(409);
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

    @Test
    void dltEventIsPersistedAndRedrivenOnceAfterFixingMissingOrder() throws Exception {
        String missingShopId = "redrive-" + UUID.randomUUID();
        sendStatus(missingShopId, "SUCCESS");

        DeadLetterEventDTO unresolved = awaitUnresolvedDltForKey(missingShopId);
        assertThat(unresolved.originalTopic()).isEqualTo(ReceiveKafkaMessage.SHOP_TOPIC_EVENT_NAME);
        assertThat(unresolved.dltTopic()).isEqualTo(DLT);
        assertThat(unresolved.status()).isEqualTo(DeadLetterStatus.UNRESOLVED);
        assertThat(unresolved.exceptionMessage()).contains("Unknown shop " + missingShopId);
        assertThat(unresolved.resolvedAt()).isNull();
        assertThat(json.readTree(unresolved.payload()).isObject()).isTrue();

        // Fix the root cause by seeding the missing PENDING shop before redriving.
        persistPendingShopWithIdentifier(missingShopId);

        HttpResponse<String> redriveResponse = postAdminDlt(unresolved.id(), "redrive");
        assertThat(redriveResponse.statusCode()).isEqualTo(200);
        DeadLetterEventDTO retried = json.readValue(redriveResponse.body(), DeadLetterEventDTO.class);
        assertThat(retried.status()).isEqualTo(DeadLetterStatus.RETRIED);
        assertThat(retried.resolvedAt()).isNotNull();

        await().atMost(TIMEOUT).until(() -> "SUCCESS".equals(statusOf(missingShopId)));

        assertThat(fetchUnresolvedDlt()).noneMatch(e -> e.id().equals(unresolved.id()));

        // A second redrive of an already-resolved DLT event must fail with 409 Conflict.
        HttpResponse<String> secondRedrive = postAdminDlt(unresolved.id(), "redrive");
        assertThat(secondRedrive.statusCode()).isEqualTo(409);
    }

    @Test
    void dltDiscardMarksEventDiscardedAndTransitionsPendingOrderToError() throws Exception {
        String stuckShopId = "discard-" + UUID.randomUUID();
        sendStatus(stuckShopId, "SUCCESS");

        DeadLetterEventDTO unresolved = awaitUnresolvedDltForKey(stuckShopId);

        // Seed the stuck PENDING order so discarding the DLT event transitions it to ERROR.
        persistPendingShopWithIdentifier(stuckShopId);

        HttpResponse<String> discardResponse = postAdminDlt(unresolved.id(), "discard");
        assertThat(discardResponse.statusCode()).isEqualTo(200);
        DeadLetterEventDTO discarded = json.readValue(discardResponse.body(), DeadLetterEventDTO.class);
        assertThat(discarded.status()).isEqualTo(DeadLetterStatus.DISCARDED);
        assertThat(discarded.resolvedAt()).isNotNull();
        assertThat(statusOf(stuckShopId)).isEqualTo("ERROR");

        // Re-discarding or redriving a discarded DLT event must fail with 409 Conflict.
        assertThat(postAdminDlt(unresolved.id(), "discard").statusCode()).isEqualTo(409);
        assertThat(postAdminDlt(unresolved.id(), "redrive").statusCode()).isEqualTo(409);
    }

    private DeadLetterEventDTO awaitUnresolvedDltForKey(String messageKey) {
        await().atMost(TIMEOUT)
                .until(() -> deadLetters.findByStatusOrderByCreatedAtAsc(DeadLetterStatus.UNRESOLVED).stream()
                        .anyMatch(e -> messageKey.equals(e.getMessageKey())));
        try {
            return fetchUnresolvedDlt().stream()
                    .filter(e -> messageKey.equals(e.messageKey()))
                    .findFirst()
                    .orElseThrow();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private List<DeadLetterEventDTO> fetchUnresolvedDlt() throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + "/admin/dlt"))
                .GET()
                .build();
        HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(200);
        return List.of(json.readValue(response.body(), DeadLetterEventDTO[].class));
    }

    private HttpResponse<String> postAdminDlt(UUID id, String action) throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + "/admin/dlt/" + id + "/" + action))
                .POST(HttpRequest.BodyPublishers.noBody())
                .build();
        return httpClient.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private String persistPendingShopWithIdentifier(String identifier) {
        Shop shop = new Shop();
        shop.setIdentifier(identifier);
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

    private HttpResponse<String> postShop(String idempotencyKey, String body) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + "/shop"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body));
        if (idempotencyKey != null) {
            builder.header(ShopController.IDEMPOTENCY_KEY_HEADER, idempotencyKey);
        }
        return httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofString());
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
