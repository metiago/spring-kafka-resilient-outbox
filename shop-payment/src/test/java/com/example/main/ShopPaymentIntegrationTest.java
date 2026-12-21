package com.example.main;

import static com.example.main.KafkaTestSupport.keyed;
import static com.example.main.events.ReceiveKafkaMessage.EVENT_TOPIC;
import static com.example.main.events.ReceiveKafkaMessage.PAYMENT_FAILED;
import static com.example.main.events.ReceiveKafkaMessage.PAYMENT_FAILED_TOPIC;
import static com.example.main.events.ReceiveKafkaMessage.STOCK_RESERVED_TOPIC;
import static com.example.main.events.ReceiveKafkaMessage.SUCCESS;
import static com.example.main.service.LedgerPaymentService.MERCHANT_ESCROW_ACCOUNT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.main.dto.ShopDTO;
import com.example.main.dto.ShopItemDTO;
import com.example.main.repository.ProcessedEventRepository;
import java.math.BigDecimal;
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
        topics = {STOCK_RESERVED_TOPIC, EVENT_TOPIC, PAYMENT_FAILED_TOPIC},
        bootstrapServersProperty = "spring.kafka.bootstrap-servers")
@Import(TestcontainersConfig.class)
@ExtendWith(OutputCaptureExtension.class)
class ShopPaymentIntegrationTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final String DLT = STOCK_RESERVED_TOPIC + "-dlt";

    @Autowired
    EmbeddedKafkaBroker broker;

    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    ProcessedEventRepository processed;

    @Autowired
    ObjectMapper json;

    @Test
    void sufficientFundsDebitsBuyerCreditsEscrowPostsZeroSumLedgerAndPublishesSuccess() {
        String buyer = newAccount("buyer-happy", new BigDecimal("500.0000"));
        BigDecimal escrowBefore = balanceOf(MERCHANT_ESCROW_ACCOUNT);

        ShopDTO event = stockReservedEvent(buyer, new ShopItemDTO("123456789", 2, 49.90f));
        send(event);

        List<ShopDTO> results = records(EVENT_TOPIC, event.identifier(), 1);
        assertThat(results)
                .singleElement()
                .satisfies(r -> assertThat(r.status()).isEqualTo(SUCCESS));
        assertThat(records(PAYMENT_FAILED_TOPIC, event.identifier(), 1)).isEmpty();

        assertThat(balanceOf(buyer)).isEqualByComparingTo("400.2000");
        assertThat(balanceOf(MERCHANT_ESCROW_ACCOUNT))
                .isEqualByComparingTo(escrowBefore.add(new BigDecimal("99.8000")));

        Integer txCount = jdbc.queryForObject(
                "select count(*) from ledger_transactions where event_id = ?", Integer.class, event.eventId());
        assertThat(txCount).isEqualTo(1);

        Integer entryCount = jdbc.queryForObject(
                "select count(*) from ledger_entries e join ledger_transactions t on e.transaction_id = t.transaction_id"
                        + " where t.event_id = ?",
                Integer.class,
                event.eventId());
        assertThat(entryCount).isEqualTo(2);

        BigDecimal netSum = jdbc.queryForObject(
                "select sum(case when e.direction = 'CREDIT' then e.amount else -e.amount end)"
                        + " from ledger_entries e join ledger_transactions t on e.transaction_id = t.transaction_id"
                        + " where t.event_id = ?",
                BigDecimal.class,
                event.eventId());
        assertThat(netSum).isEqualByComparingTo(BigDecimal.ZERO);
    }

    @Test
    void insufficientFundsLeavesBalancesUntouchedAndPublishesPaymentFailed() {
        BigDecimal brokeBefore = balanceOf("buyer-broke");
        BigDecimal escrowBefore = balanceOf(MERCHANT_ESCROW_ACCOUNT);
        assertThat(brokeBefore).isEqualByComparingTo("10.0000");

        ShopDTO event = stockReservedEvent("buyer-broke", new ShopItemDTO("123456789", 2, 25.00f));
        send(event);

        List<ShopDTO> failed = records(PAYMENT_FAILED_TOPIC, event.identifier(), 1);
        assertThat(failed).singleElement().satisfies(r -> {
            assertThat(r.status()).isEqualTo(PAYMENT_FAILED);
            assertThat(r.items()).hasSize(1);
        });
        assertThat(records(EVENT_TOPIC, event.identifier(), 1)).isEmpty();

        assertThat(balanceOf("buyer-broke")).isEqualByComparingTo(brokeBefore);
        assertThat(balanceOf(MERCHANT_ESCROW_ACCOUNT)).isEqualByComparingTo(escrowBefore);
        assertThat(processed.existsById(event.eventId())).isTrue();

        Integer txCount = jdbc.queryForObject(
                "select count(*) from ledger_transactions where event_id = ?", Integer.class, event.eventId());
        assertThat(txCount).isEqualTo(0);
    }

    @Test
    void replayIdempotencyDoesNotDuplicateLedgerEntriesOrDoubleCharge() {
        String buyer = newAccount("buyer-replay", new BigDecimal("200.0000"));
        BigDecimal escrowBefore = balanceOf(MERCHANT_ESCROW_ACCOUNT);

        ShopDTO event = stockReservedEvent(buyer, new ShopItemDTO("123456789", 1, 50.00f));
        send(event);
        send(event); // exact same eventId re-delivered
        drainWithMarker();

        assertThat(balanceOf(buyer)).isEqualByComparingTo("150.0000");
        assertThat(balanceOf(MERCHANT_ESCROW_ACCOUNT))
                .isEqualByComparingTo(escrowBefore.add(new BigDecimal("50.0000")));

        Integer txCount = jdbc.queryForObject(
                "select count(*) from ledger_transactions where event_id = ?", Integer.class, event.eventId());
        Integer entryCount = jdbc.queryForObject(
                "select count(*) from ledger_entries e join ledger_transactions t on e.transaction_id = t.transaction_id"
                        + " where t.event_id = ?",
                Integer.class,
                event.eventId());
        assertThat(txCount).isEqualTo(1);
        assertThat(entryCount).isEqualTo(2);
        assertThat(records(EVENT_TOPIC, event.identifier(), 2)).hasSize(1);
    }

    @Test
    void poisonPillIsQuarantinedInDltWithoutBlockingConsumer(CapturedOutput output) {
        String key = "poison-" + UUID.randomUUID();
        byte[] garbage = ("{not json " + key).getBytes(StandardCharsets.UTF_8);
        KafkaTestSupport.send(brokers(), STOCK_RESERVED_TOPIC, key, garbage);

        var dead = KafkaTestSupport.await(brokers(), DLT, keyed(key), 1, TIMEOUT);
        assertThat(dead).singleElement().satisfies(r -> assertThat(r.value()).isNotEmpty());

        await().atMost(TIMEOUT)
                .until(() -> output.getOut().contains("threw an error at topic " + DLT)
                        && output.getOut().contains("No further action will be taken with this record"));

        drainWithMarker();
    }

    // ---------------------------------------------------------------------------------------------------------------

    private String brokers() {
        return broker.getBrokersAsString();
    }

    private String newAccount(String prefix, BigDecimal balance) {
        String accountId = prefix + "-" + UUID.randomUUID().toString().substring(0, 8);
        jdbc.update("insert into accounts (account_id, currency, balance) values (?, 'BRL', ?)", accountId, balance);
        return accountId;
    }

    private BigDecimal balanceOf(String accountId) {
        return jdbc.queryForObject("select balance from accounts where account_id = ?", BigDecimal.class, accountId);
    }

    private static ShopDTO stockReservedEvent(String buyer, ShopItemDTO... items) {
        return new ShopDTO(
                UUID.randomUUID().toString(),
                UUID.randomUUID().toString(),
                LocalDate.now(),
                "STOCK_RESERVED",
                buyer,
                List.of(items));
    }

    private void send(ShopDTO event) {
        KafkaTestSupport.send(
                brokers(),
                STOCK_RESERVED_TOPIC,
                event.identifier(),
                json.writeValueAsString(event).getBytes(StandardCharsets.UTF_8));
    }

    private void drainWithMarker() {
        String buyer = newAccount("marker", BigDecimal.ZERO);
        ShopDTO marker = stockReservedEvent(buyer, new ShopItemDTO("marker-item", 1, 1.00f));
        send(marker);
        assertThat(records(PAYMENT_FAILED_TOPIC, marker.identifier(), 1)).hasSize(1);
    }

    private List<ShopDTO> records(String topic, String identifier, int expected) {
        return KafkaTestSupport.await(brokers(), topic, keyed(identifier), expected, Duration.ofSeconds(5)).stream()
                .map(ConsumerRecord::value)
                .map(v -> json.readValue(v, ShopDTO.class))
                .toList();
    }
}
