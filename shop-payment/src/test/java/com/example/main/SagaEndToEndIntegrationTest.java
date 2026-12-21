package com.example.main;

import static com.example.main.events.ReceiveKafkaMessage.EVENT_TOPIC;
import static com.example.main.events.ReceiveKafkaMessage.PAYMENT_FAILED_TOPIC;
import static com.example.main.events.ReceiveKafkaMessage.STOCK_RESERVED_TOPIC;
import static com.example.main.service.LedgerPaymentService.MERCHANT_ESCROW_ACCOUNT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.main.dto.ShopDTO;
import com.example.main.dto.ShopItemDTO;
import java.io.BufferedReader;
import java.io.File;
import java.io.InputStreamReader;
import java.math.BigDecimal;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.jar.JarFile;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.ObjectMapper;

/**
 * Full 3-service choreographed Saga integration test ({@code shop-api} + {@code shop-validator} + {@code shop-payment})
 * running against a shared PostgreSQL 17 Testcontainer (with three isolated databases) and Embedded Kafka.
 */
@SpringBootTest(properties = {"shop.retry.delay=100", "shop.retry.max-delay=200"})
@EmbeddedKafka(
        partitions = 1,
        topics = {"SHOP_TOPIC", STOCK_RESERVED_TOPIC, PAYMENT_FAILED_TOPIC, EVENT_TOPIC},
        bootstrapServersProperty = "spring.kafka.bootstrap-servers")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class SagaEndToEndIntegrationTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(45);

    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer(
                    DockerImageName.parse("postgres:17-alpine"))
            .withDatabaseName("shop_payment")
            .withUsername("shop")
            .withPassword("shop");

    static {
        POSTGRES.start();
        try (Connection conn = DriverManager.getConnection(
                        POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
                Statement stmt = conn.createStatement()) {
            stmt.execute("create database shop_api");
            stmt.execute("create database shop_validator");
        } catch (Exception e) {
            throw new IllegalStateException("Failed to initialize isolated Saga databases", e);
        }
    }

    @DynamicPropertySource
    static void registerPaymentDatasource(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
    }

    @Autowired
    EmbeddedKafkaBroker broker;

    @Autowired
    JdbcTemplate paymentJdbc;

    @Autowired
    ObjectMapper json;

    private final HttpClient httpClient = HttpClient.newHttpClient();
    private JdbcTemplate apiJdbc;
    private JdbcTemplate validatorJdbc;
    private int shopApiPort;
    private Process shopApiProcess;
    private Process shopValidatorProcess;
    private final StringBuffer shopApiLogs = new StringBuffer();
    private final StringBuffer shopValidatorLogs = new StringBuffer();

    @BeforeAll
    void startPeerServices() throws Exception {
        apiJdbc = new JdbcTemplate(
                new DriverManagerDataSource(jdbcUrlFor("shop_api"), POSTGRES.getUsername(), POSTGRES.getPassword()));
        validatorJdbc = new JdbcTemplate(new DriverManagerDataSource(
                jdbcUrlFor("shop_validator"), POSTGRES.getUsername(), POSTGRES.getPassword()));

        shopApiPort = findFreePort();
        int validatorPort = findFreePort();

        Path repoRoot = resolveRepoRoot();
        String brokers = broker.getBrokersAsString();

        shopValidatorProcess = startService(
                repoRoot,
                "shop-validator",
                "com.example.main.AppValidator",
                List.of(
                        "--server.port=" + validatorPort,
                        "--spring.datasource.url=" + jdbcUrlFor("shop_validator"),
                        "--spring.datasource.username=" + POSTGRES.getUsername(),
                        "--spring.datasource.password=" + POSTGRES.getPassword(),
                        "--spring.kafka.bootstrap-servers=" + brokers,
                        "--shop.retry.delay=100",
                        "--shop.retry.max-delay=200"),
                shopValidatorLogs);

        shopApiProcess = startService(
                repoRoot,
                "shop-api",
                "com.example.main.AppShop",
                List.of(
                        "--server.port=" + shopApiPort,
                        "--spring.datasource.url=" + jdbcUrlFor("shop_api"),
                        "--spring.datasource.username=" + POSTGRES.getUsername(),
                        "--spring.datasource.password=" + POSTGRES.getPassword(),
                        "--spring.kafka.bootstrap-servers=" + brokers,
                        "--outbox.poll-interval=100",
                        "--shop.retry.delay=100",
                        "--shop.retry.max-delay=200"),
                shopApiLogs);

        await().atMost(TIMEOUT).pollInterval(Duration.ofMillis(250)).untilAsserted(() -> {
            assertThat(shopValidatorProcess.isAlive())
                    .as("shop-validator exited prematurely:\n%s", shopValidatorLogs)
                    .isTrue();
            String logs = shopValidatorLogs.toString();
            assertThat(logs).contains("Started AppValidator");
            assertThat(logs).contains("SHOP_TOPIC-0");
            assertThat(logs).contains("SHOP_PAYMENT_FAILED_TOPIC-0");
        });

        await().atMost(TIMEOUT).pollInterval(Duration.ofMillis(250)).untilAsserted(() -> {
            assertThat(shopApiProcess.isAlive())
                    .as("shop-api exited prematurely:\n%s", shopApiLogs)
                    .isTrue();
            assertThat(shopApiLogs.toString()).contains("SHOP_TOPIC_EVENT-0");
            HttpResponse<String> ping = httpClient.send(
                    HttpRequest.newBuilder()
                            .uri(URI.create("http://localhost:" + shopApiPort + "/shop"))
                            .GET()
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(ping.statusCode()).isEqualTo(200);
        });
    }

    @AfterAll
    void stopPeerServices() {
        stopProcess(shopApiProcess);
        stopProcess(shopValidatorProcess);
    }

    @Test
    void endToEndHappyPathOrderDebitsBuyerCreditsEscrowPostsZeroSumLedgerAndReachesSuccess() throws Exception {
        int stockBefore = stockOf("123456789");
        BigDecimal buyerBefore = balanceOf("buyer-123");
        BigDecimal escrowBefore = balanceOf(MERCHANT_ESCROW_ACCOUNT);

        ShopDTO request =
                new ShopDTO(null, null, null, null, "buyer-123", List.of(new ShopItemDTO("123456789", 2, 49.90f)));
        HttpResponse<String> response = postOrder("e2e-happy-" + UUID.randomUUID(), request);
        assertThat(response.statusCode()).isEqualTo(200);

        ShopDTO created = json.readValue(response.body(), ShopDTO.class);
        assertThat(created.status()).isEqualTo("PENDING");

        await().atMost(TIMEOUT).until(() -> "SUCCESS".equals(orderStatusOf(created.identifier())));

        assertThat(stockOf("123456789")).isEqualTo(stockBefore - 2);
        assertThat(balanceOf("buyer-123")).isEqualByComparingTo(buyerBefore.subtract(new BigDecimal("99.8000")));
        assertThat(balanceOf(MERCHANT_ESCROW_ACCOUNT))
                .isEqualByComparingTo(escrowBefore.add(new BigDecimal("99.8000")));

        Integer txCount = paymentJdbc.queryForObject(
                "select count(*) from ledger_transactions where reference_id = ?", Integer.class, created.identifier());
        assertThat(txCount).isEqualTo(1);

        Integer entryCount = paymentJdbc.queryForObject(
                "select count(*) from ledger_entries e join ledger_transactions t on e.transaction_id = t.transaction_id"
                        + " where t.reference_id = ?",
                Integer.class,
                created.identifier());
        assertThat(entryCount).isEqualTo(2);

        BigDecimal ledgerNetSum = paymentJdbc.queryForObject(
                "select sum(case when e.direction = 'CREDIT' then e.amount else -e.amount end)"
                        + " from ledger_entries e join ledger_transactions t on e.transaction_id = t.transaction_id"
                        + " where t.reference_id = ?",
                BigDecimal.class,
                created.identifier());
        assertThat(ledgerNetSum).isEqualByComparingTo(BigDecimal.ZERO);
    }

    @Test
    void compensatingSagaOnInsufficientFundsRestoresStockAndTransitionsOrderToError() throws Exception {
        int stockBefore = stockOf("987654321");
        BigDecimal buyerBrokeBefore = balanceOf("buyer-broke");
        BigDecimal escrowBefore = balanceOf(MERCHANT_ESCROW_ACCOUNT);
        Integer compensationsBefore = validatorJdbc.queryForObject(
                "select count(*) from processed_events where event_id like 'COMPENSATE:%'", Integer.class);

        // buyer-broke has 10.0000; ordering 3 x 25.00 = 75.0000 passes inventory check then fails payment.
        ShopDTO request =
                new ShopDTO(null, null, null, null, "buyer-broke", List.of(new ShopItemDTO("987654321", 3, 25.00f)));
        HttpResponse<String> response = postOrder("e2e-broke-" + UUID.randomUUID(), request);
        assertThat(response.statusCode()).isEqualTo(200);

        ShopDTO created = json.readValue(response.body(), ShopDTO.class);
        assertThat(created.status()).isEqualTo("PENDING");

        await().atMost(TIMEOUT).until(() -> "ERROR".equals(orderStatusOf(created.identifier())));

        // Inventory was reserved by shop-validator and then restored by its compensating listener.
        assertThat(stockOf("987654321")).isEqualTo(stockBefore);
        Integer compensationsAfter = validatorJdbc.queryForObject(
                "select count(*) from processed_events where event_id like 'COMPENSATE:%'", Integer.class);
        assertThat(compensationsAfter).isEqualTo(compensationsBefore + 1);

        // Balances and ledger remain completely untouched.
        assertThat(balanceOf("buyer-broke")).isEqualByComparingTo(buyerBrokeBefore);
        assertThat(balanceOf(MERCHANT_ESCROW_ACCOUNT)).isEqualByComparingTo(escrowBefore);
        Integer txCount = paymentJdbc.queryForObject(
                "select count(*) from ledger_transactions where reference_id = ?", Integer.class, created.identifier());
        assertThat(txCount).isEqualTo(0);
    }

    // ---------------------------------------------------------------------------------------------------------------

    private HttpResponse<String> postOrder(String idempotencyKey, ShopDTO payload) throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + shopApiPort + "/shop"))
                .header("Content-Type", "application/json")
                .header("Idempotency-Key", idempotencyKey)
                .POST(HttpRequest.BodyPublishers.ofString(json.writeValueAsString(payload)))
                .build();
        return httpClient.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private String orderStatusOf(String identifier) {
        return apiJdbc.queryForObject("select status from shop where identifier = ?", String.class, identifier);
    }

    private int stockOf(String productIdentifier) {
        return validatorJdbc.queryForObject(
                "select amount from product where identifier = ?", Integer.class, productIdentifier);
    }

    private BigDecimal balanceOf(String accountId) {
        return paymentJdbc.queryForObject(
                "select balance from accounts where account_id = ?", BigDecimal.class, accountId);
    }

    private static String jdbcUrlFor(String databaseName) {
        return "jdbc:postgresql://" + POSTGRES.getHost() + ":" + POSTGRES.getFirstMappedPort() + "/" + databaseName;
    }

    private static int findFreePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static Path resolveRepoRoot() {
        Path cwd = Path.of("").toAbsolutePath().normalize();
        if (Files.isDirectory(cwd.resolve("shop-api")) && Files.isDirectory(cwd.resolve("shop-validator"))) {
            return cwd;
        }
        Path parent = cwd.getParent();
        if (parent != null && Files.isDirectory(parent.resolve("shop-api"))) {
            return parent;
        }
        throw new IllegalStateException("Cannot locate repository root from " + cwd);
    }

    private static Process startService(
            Path repoRoot, String module, String mainClass, List<String> args, StringBuffer logBuffer)
            throws Exception {
        String javaBin = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String classpath = buildModuleClasspath(repoRoot, module);

        List<String> command = new ArrayList<>();
        command.add(javaBin);
        command.add("-Xmx256m");
        command.add("-cp");
        command.add(classpath);
        command.add(mainClass);
        command.addAll(args);

        Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
        Thread logReader = new Thread(
                () -> {
                    try (BufferedReader reader = new BufferedReader(
                            new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                        String line;
                        while ((line = reader.readLine()) != null) {
                            logBuffer.append(line).append('\n');
                        }
                    } catch (Exception ignored) {
                        // Process stopped.
                    }
                },
                module + "-log-reader");
        logReader.setDaemon(true);
        logReader.start();
        return process;
    }

    private static String buildModuleClasspath(Path repoRoot, String targetModule) throws Exception {
        List<String> entries = new ArrayList<>();
        Path targetClasses = repoRoot.resolve(targetModule)
                .resolve("target/classes")
                .toAbsolutePath()
                .normalize();
        if (!Files.isDirectory(targetClasses)) {
            throw new IllegalStateException(
                    "Compiled classes missing at " + targetClasses + "; run 'mvn test' from the repository root.");
        }
        entries.add(targetClasses.toString());

        Path paymentClasses =
                repoRoot.resolve("shop-payment/target/classes").toAbsolutePath().normalize();
        Path paymentTestClasses = repoRoot.resolve("shop-payment/target/test-classes")
                .toAbsolutePath()
                .normalize();

        for (String rawEntry : System.getProperty("java.class.path").split(File.pathSeparator)) {
            if (rawEntry.isBlank()) {
                continue;
            }
            Path entryPath = Path.of(rawEntry).toAbsolutePath().normalize();
            if (entryPath.equals(paymentClasses) || entryPath.equals(paymentTestClasses)) {
                continue;
            }
            if (entryPath.getFileName().toString().startsWith("surefirebooter") && rawEntry.endsWith(".jar")) {
                try (JarFile jarFile = new JarFile(entryPath.toFile())) {
                    String manifestCp =
                            jarFile.getManifest().getMainAttributes().getValue("Class-Path");
                    if (manifestCp != null) {
                        for (String cpItem : manifestCp.trim().split("\\s+")) {
                            Path resolved = cpItem.startsWith("file:")
                                    ? Path.of(URI.create(cpItem))
                                            .toAbsolutePath()
                                            .normalize()
                                    : entryPath
                                            .getParent()
                                            .resolve(cpItem)
                                            .toAbsolutePath()
                                            .normalize();
                            if (!resolved.equals(paymentClasses) && !resolved.equals(paymentTestClasses)) {
                                entries.add(resolved.toString());
                            }
                        }
                    }
                }
            } else {
                entries.add(entryPath.toString());
            }
        }
        return String.join(File.pathSeparator, entries);
    }

    private static void stopProcess(Process process) {
        if (process == null) {
            return;
        }
        process.destroy();
        try {
            if (!process.waitFor(5, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                process.waitFor(5, TimeUnit.SECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            process.destroyForcibly();
        }
    }
}
