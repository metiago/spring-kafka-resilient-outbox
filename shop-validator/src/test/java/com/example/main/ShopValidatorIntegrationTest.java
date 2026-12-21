package com.example.main;

import static com.example.main.KafkaTestSupport.keyed;
import static com.example.main.events.ReceiveKafkaMessage.COMPENSATION_PREFIX;
import static com.example.main.events.ReceiveKafkaMessage.ERROR;
import static com.example.main.events.ReceiveKafkaMessage.EVENT_TOPIC;
import static com.example.main.events.ReceiveKafkaMessage.PAYMENT_FAILED_TOPIC;
import static com.example.main.events.ReceiveKafkaMessage.SHOP_TOPIC;
import static com.example.main.events.ReceiveKafkaMessage.STOCK_RESERVED;
import static com.example.main.events.ReceiveKafkaMessage.STOCK_RESERVED_TOPIC;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.main.dto.DeadLetterEventDTO;
import com.example.main.dto.ShopDTO;
import com.example.main.dto.ShopItemDTO;
import com.example.main.model.DeadLetterEvent;
import com.example.main.model.DeadLetterStatus;
import com.example.main.repository.DeadLetterEventRepository;
import com.example.main.repository.ProcessedEventRepository;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import tools.jackson.databind.ObjectMapper;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"shop.retry.delay=100", "shop.retry.max-delay=200"})
@EmbeddedKafka(
        partitions = 1,
        topics = {SHOP_TOPIC, STOCK_RESERVED_TOPIC, PAYMENT_FAILED_TOPIC, EVENT_TOPIC},
        bootstrapServersProperty = "spring.kafka.bootstrap-servers")
@Import(TestcontainersConfig.class)
@ExtendWith(OutputCaptureExtension.class)
class ShopValidatorIntegrationTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final String DLT = SHOP_TOPIC + "-dlt";

    private final HttpClient httpClient = HttpClient.newHttpClient();

    @LocalServerPort
    int port;

    @Autowired
    EmbeddedKafkaBroker broker;

    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    ProcessedEventRepository processed;

    @Autowired
    DeadLetterEventRepository deadLetters;

    @Autowired
    ObjectMapper json;

    @Test
    void duplicateEventIdReservesStockAndPublishesStockReservedOnlyOnce() {
        String product = newProduct("dup", 10);
        ShopDTO order = order(new ShopItemDTO(product, 3, 1f));

        send(SHOP_TOPIC, order);
        send(SHOP_TOPIC, order); // duplicate delivery of the same eventId
        drainWithMarker();

        assertThat(stockOf(product)).isEqualTo(7);
        List<ShopDTO> reservedEvents = records(STOCK_RESERVED_TOPIC, order.identifier(), 1);
        assertThat(reservedEvents).singleElement().satisfies(r -> {
            assertThat(r.status()).isEqualTo(STOCK_RESERVED);
            assertThat(r.eventId()).isNotBlank().isNotEqualTo(order.eventId());
        });
        assertThat(records(EVENT_TOPIC, order.identifier(), 1)).isEmpty();
    }

    @Test
    void failingSecondItemRestoresEarlierReservationsAndRejectionSurvivesReplay() {
        String first = newProduct("a-partial", 10); // sorts first: reserved, then must be restored
        String second = newProduct("b-partial", 1); // insufficient stock
        ShopDTO order = order(new ShopItemDTO(second, 5, 1f), new ShopItemDTO(first, 3, 1f));

        send(SHOP_TOPIC, order);
        assertThat(records(EVENT_TOPIC, order.identifier(), 1))
                .singleElement()
                .satisfies(r -> assertThat(r.status()).isEqualTo(ERROR));

        assertThat(stockOf(first)).isEqualTo(10); // no leaked reservation
        assertThat(stockOf(second)).isEqualTo(1);
        assertThat(processed.existsById(order.eventId())).isTrue(); // rejection recorded

        // Restock, then replay the same event: it must not be re-evaluated (and approved).
        jdbc.update("update product set amount = 100 where identifier = ?", second);
        send(SHOP_TOPIC, order);
        drainWithMarker();

        assertThat(stockOf(first)).isEqualTo(10);
        assertThat(stockOf(second)).isEqualTo(100);
        assertThat(records(EVENT_TOPIC, order.identifier(), 2)).hasSize(1);
    }

    @Test
    void paymentFailedCompensatesInventoryAndPublishesErrorIdempotently() {
        String first = newProduct("a-comp", 10);
        String second = newProduct("b-comp", 20);
        ShopDTO order = order(new ShopItemDTO(second, 5, 10f), new ShopItemDTO(first, 3, 20f));

        send(SHOP_TOPIC, order);
        List<ShopDTO> reserved = records(STOCK_RESERVED_TOPIC, order.identifier(), 1);
        assertThat(reserved).hasSize(1);
        assertThat(stockOf(first)).isEqualTo(7);
        assertThat(stockOf(second)).isEqualTo(15);

        // Even if the payment failure event carries the exact same eventId as the original reservation,
        // the COMPENSATE: prefix prevents collisions in processed_events.
        ShopDTO paymentFailed = new ShopDTO(
                order.eventId(),
                order.identifier(),
                order.dateShop(),
                "PAYMENT_FAILED",
                order.buyerIdentifier(),
                order.items());

        send(PAYMENT_FAILED_TOPIC, paymentFailed);
        send(PAYMENT_FAILED_TOPIC, paymentFailed); // duplicate compensation event must be ignored

        List<ShopDTO> errorEvents = records(EVENT_TOPIC, order.identifier(), 1);
        assertThat(errorEvents)
                .singleElement()
                .satisfies(r -> assertThat(r.status()).isEqualTo(ERROR));

        // Send a marker compensation event on the same single partition to guarantee the duplicate was processed.
        String markerProduct = newProduct("marker-comp", 5);
        ShopDTO markerFailure = new ShopDTO(
                UUID.randomUUID().toString(),
                UUID.randomUUID().toString(),
                LocalDate.now(),
                "PAYMENT_FAILED",
                "buyer",
                List.of(new ShopItemDTO(markerProduct, 1, 1f)));
        send(PAYMENT_FAILED_TOPIC, markerFailure);
        assertThat(records(EVENT_TOPIC, markerFailure.identifier(), 1)).hasSize(1);

        assertThat(stockOf(first)).isEqualTo(10);
        assertThat(stockOf(second)).isEqualTo(20);
        assertThat(processed.existsById(COMPENSATION_PREFIX + paymentFailed.eventId()))
                .isTrue();
        assertThat(records(EVENT_TOPIC, order.identifier(), 2)).hasSize(1);
    }

    @Test
    void poisonPillIsQuarantinedInDltWithoutBlockingConsumer(CapturedOutput output) {
        String key = "poison-" + UUID.randomUUID();
        byte[] garbage = ("{not json " + key).getBytes(StandardCharsets.UTF_8);
        KafkaTestSupport.send(brokers(), SHOP_TOPIC, key, garbage);

        var dead = KafkaTestSupport.await(brokers(), DLT, keyed(key), 1, TIMEOUT);
        assertThat(dead).singleElement().satisfies(r -> assertThat(r.value()).isNotEmpty());

        await().atMost(TIMEOUT)
                .until(() -> output.getOut().contains("threw an error at topic " + DLT)
                        && output.getOut().contains("No further action will be taken with this record"));

        // Consumer must keep processing valid orders on the same partition after the poison pill.
        drainWithMarker();
    }

    @Test
    void processingFailureIsRetriedThenDeadLetteredAsJsonWithoutSideEffects(CapturedOutput output) {
        String product = newProduct("fail", 10);
        // processed_events.event_id is varchar(100): the claim fails on every attempt, after the existsById check.
        String tooLongEventId = "x".repeat(150);
        var order = new ShopDTO(
                tooLongEventId,
                UUID.randomUUID().toString(),
                LocalDate.now(),
                "PENDING",
                "buyer",
                List.of(new ShopItemDTO(product, 1, 1f)));
        send(SHOP_TOPIC, order);

        var dead = KafkaTestSupport.await(brokers(), DLT, keyed(order.identifier()), 1, TIMEOUT);
        assertThat(dead)
                .singleElement()
                .satisfies(
                        r -> assertThat(json.readValue(r.value(), ShopDTO.class).identifier())
                                .isEqualTo(order.identifier()));
        await().atMost(TIMEOUT)
                .until(() -> output.getOut().contains("Message routed to DLT [" + DLT + "]")
                        && output.getOut().contains(order.identifier()));

        assertThat(stockOf(product)).isEqualTo(10);
        assertThat(records(EVENT_TOPIC, order.identifier(), 1)).isEmpty();
        assertThat(records(STOCK_RESERVED_TOPIC, order.identifier(), 1)).isEmpty();

        await().atMost(TIMEOUT)
                .until(() -> deadLetters.findByStatusOrderByCreatedAtAsc(DeadLetterStatus.UNRESOLVED).stream()
                        .anyMatch(e -> order.identifier().equals(e.getMessageKey())));
    }

    @Test
    void validatorDltAdminRedriveRepublishesRawJsonCleanlyAndRejectsRepeatRedrive() throws Exception {
        String product = newProduct("redrive-val", 10);
        ShopDTO order = order(new ShopItemDTO(product, 4, 5f));
        String rawJson = json.writeValueAsString(order);

        DeadLetterEvent saved = deadLetters.save(
                new DeadLetterEvent(SHOP_TOPIC, DLT, order.identifier(), rawJson, "Simulated transient failure"));

        HttpRequest listReq = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + "/admin/dlt"))
                .GET()
                .build();
        HttpResponse<String> listResp = httpClient.send(listReq, HttpResponse.BodyHandlers.ofString());
        assertThat(listResp.statusCode()).isEqualTo(200);
        List<DeadLetterEventDTO> unresolved = List.of(json.readValue(listResp.body(), DeadLetterEventDTO[].class));
        assertThat(unresolved).anyMatch(e -> e.id().equals(saved.getId()));

        HttpRequest redriveReq = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + "/admin/dlt/" + saved.getId() + "/redrive"))
                .POST(HttpRequest.BodyPublishers.noBody())
                .build();
        HttpResponse<String> redriveResp = httpClient.send(redriveReq, HttpResponse.BodyHandlers.ofString());
        assertThat(redriveResp.statusCode()).isEqualTo(200);
        DeadLetterEventDTO retried = json.readValue(redriveResp.body(), DeadLetterEventDTO.class);
        assertThat(retried.status()).isEqualTo(DeadLetterStatus.RETRIED);
        assertThat(retried.resolvedAt()).isNotNull();

        List<ShopDTO> reservedEvents = records(STOCK_RESERVED_TOPIC, order.identifier(), 1);
        assertThat(reservedEvents)
                .singleElement()
                .satisfies(r -> assertThat(r.status()).isEqualTo(STOCK_RESERVED));
        assertThat(stockOf(product)).isEqualTo(6);

        // Calling redrive a second time must return 409 Conflict.
        HttpResponse<String> duplicateRedrive = httpClient.send(redriveReq, HttpResponse.BodyHandlers.ofString());
        assertThat(duplicateRedrive.statusCode()).isEqualTo(409);
    }

    // ---------------------------------------------------------------------------------------------------------------

    private String brokers() {
        return broker.getBrokersAsString();
    }

    private String newProduct(String prefix, int amount) {
        String identifier = prefix + "-" + UUID.randomUUID();
        jdbc.update("insert into product (identifier, amount) values (?, ?)", identifier, amount);
        return identifier;
    }

    private int stockOf(String identifier) {
        return jdbc.queryForObject("select amount from product where identifier = ?", Integer.class, identifier);
    }

    private static ShopDTO order(ShopItemDTO... items) {
        return new ShopDTO(
                UUID.randomUUID().toString(),
                UUID.randomUUID().toString(),
                LocalDate.now(),
                "PENDING",
                "buyer",
                List.of(items));
    }

    private void send(String topic, ShopDTO order) {
        KafkaTestSupport.send(
                brokers(),
                topic,
                order.identifier(),
                json.writeValueAsString(order).getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Sends a fresh order on the same single-partition topic and waits for its stock-reserved event: every record sent
     * before it has then been fully processed.
     */
    private void drainWithMarker() {
        String product = newProduct("marker", 1);
        ShopDTO marker = order(new ShopItemDTO(product, 1, 1f));
        send(SHOP_TOPIC, marker);
        assertThat(records(STOCK_RESERVED_TOPIC, marker.identifier(), 1)).hasSize(1);
    }

    private List<ShopDTO> records(String topic, String identifier, int expected) {
        return KafkaTestSupport.await(brokers(), topic, keyed(identifier), expected, Duration.ofSeconds(5)).stream()
                .map(ConsumerRecord::value)
                .map(v -> json.readValue(v, ShopDTO.class))
                .toList();
    }
}
