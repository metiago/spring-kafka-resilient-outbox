package com.example.main;

import static com.example.main.KafkaTestSupport.keyed;
import static com.example.main.events.ReceiveKafkaMessage.EVENT_TOPIC;
import static com.example.main.events.ReceiveKafkaMessage.SHOP_TOPIC;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.main.dto.ShopDTO;
import com.example.main.dto.ShopItemDTO;
import com.example.main.repository.ProcessedEventRepository;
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
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import tools.jackson.databind.ObjectMapper;

@SpringBootTest(properties = {"shop.retry.delay=100", "shop.retry.max-delay=200"})
@EmbeddedKafka(
        partitions = 1,
        topics = {SHOP_TOPIC, EVENT_TOPIC},
        bootstrapServersProperty = "spring.kafka.bootstrap-servers")
@Import(TestcontainersConfig.class)
@ExtendWith(OutputCaptureExtension.class)
class ShopValidatorIntegrationTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final String DLT = SHOP_TOPIC + "-dlt";

    @Autowired
    EmbeddedKafkaBroker broker;

    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    ProcessedEventRepository processed;

    @Autowired
    ObjectMapper json;

    @Test
    void duplicateEventIdReservesStockAndPublishesResultOnlyOnce() {
        String product = newProduct("dup", 10);
        ShopDTO order = order(new ShopItemDTO(product, 3, 1f));

        send(order);
        send(order); // duplicate delivery of the same eventId
        drainWithMarker();

        assertThat(stockOf(product)).isEqualTo(7);
        List<ShopDTO> results = results(order.identifier(), 1);
        assertThat(results)
                .singleElement()
                .satisfies(r -> assertThat(r.status()).isEqualTo("SUCCESS"));
    }

    @Test
    void failingSecondItemRestoresEarlierReservationsAndRejectionSurvivesReplay() {
        String first = newProduct("a-partial", 10); // sorts first: reserved, then must be restored
        String second = newProduct("b-partial", 1); // insufficient stock
        ShopDTO order = order(new ShopItemDTO(second, 5, 1f), new ShopItemDTO(first, 3, 1f));

        send(order);
        assertThat(results(order.identifier(), 1))
                .singleElement()
                .satisfies(r -> assertThat(r.status()).isEqualTo("ERROR"));

        assertThat(stockOf(first)).isEqualTo(10); // no leaked reservation
        assertThat(stockOf(second)).isEqualTo(1);
        assertThat(processed.existsById(order.eventId())).isTrue(); // rejection recorded

        // Restock, then replay the same event: it must not be re-evaluated (and approved).
        jdbc.update("update product set amount = 100 where identifier = ?", second);
        send(order);
        drainWithMarker();

        assertThat(stockOf(first)).isEqualTo(10);
        assertThat(stockOf(second)).isEqualTo(100);
        assertThat(results(order.identifier(), 2)).hasSize(1);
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
        send(order);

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
        assertThat(results(order.identifier(), 1)).isEmpty();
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

    private void send(ShopDTO order) {
        KafkaTestSupport.send(
                brokers(),
                SHOP_TOPIC,
                order.identifier(),
                json.writeValueAsString(order).getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Sends a fresh order on the same single-partition topic and waits for its result: every record sent before it
     * has then been fully processed.
     */
    private void drainWithMarker() {
        String product = newProduct("marker", 1);
        ShopDTO marker = order(new ShopItemDTO(product, 1, 1f));
        send(marker);
        assertThat(results(marker.identifier(), 1)).hasSize(1);
    }

    /** Results for {@code identifier}, waiting up to a few seconds for at least {@code expected} of them. */
    private List<ShopDTO> results(String identifier, int expected) {
        return KafkaTestSupport.await(brokers(), EVENT_TOPIC, keyed(identifier), expected, Duration.ofSeconds(5))
                .stream()
                .map(ConsumerRecord::value)
                .map(v -> json.readValue(v, ShopDTO.class))
                .toList();
    }
}
