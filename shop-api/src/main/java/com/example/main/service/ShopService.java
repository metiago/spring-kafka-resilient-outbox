package com.example.main.service;

import com.example.main.controller.ShopController;
import com.example.main.dto.ShopDTO;
import com.example.main.model.IdempotencyKey;
import com.example.main.model.IdempotencyStatus;
import com.example.main.model.OutboxEvent;
import com.example.main.model.Shop;
import com.example.main.model.ShopStatus;
import com.example.main.repository.IdempotencyKeyRepository;
import com.example.main.repository.OutboxEventRepository;
import com.example.main.repository.ShopRepository;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.ObjectMapper;

@Service
public class ShopService {

    private static final int MAX_KEY_LENGTH = 128;

    private final ShopRepository shopRepository;
    private final OutboxEventRepository outboxRepository;
    private final IdempotencyKeyRepository idempotencyKeyRepository;
    private final ObjectMapper objectMapper;
    private final Duration idempotencyTtl;

    public ShopService(
            ShopRepository shopRepository,
            OutboxEventRepository outboxRepository,
            IdempotencyKeyRepository idempotencyKeyRepository,
            ObjectMapper objectMapper,
            @Value("${shop.idempotency.ttl-hours:24}") long ttlHours) {
        this.shopRepository = shopRepository;
        this.outboxRepository = outboxRepository;
        this.idempotencyKeyRepository = idempotencyKeyRepository;
        this.objectMapper = objectMapper;
        this.idempotencyTtl = Duration.ofHours(ttlHours);
    }

    public record OrderResponse(int status, String body) {}

    @Transactional(readOnly = true)
    public List<ShopDTO> findAll() {
        return shopRepository.findAll().stream().map(ShopDTO::convert).toList();
    }

    /**
     * Transactional outbox + HTTP edge idempotency: claiming the idempotency key, persisting the PENDING shop and
     * outbox event, and marking the key COMPLETED all happen within a single transaction. If anything rolls back, the
     * IN_PROGRESS claim rolls back with it, allowing safe retries.
     */
    @Transactional
    public OrderResponse saveShop(String idempotencyKey, ShopDTO request) {
        if (request == null || request.items() == null || request.items().isEmpty()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "An order needs at least one item");
        }

        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            String payload = persistShopAndOutbox(request);
            return new OrderResponse(HttpStatus.OK.value(), payload);
        }

        if (idempotencyKey.length() > MAX_KEY_LENGTH) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST, "Idempotency-Key exceeds maximum length of " + MAX_KEY_LENGTH);
        }

        String requestHash = hashCanonicalRequest(request);
        Instant expiresAt = Instant.now().plus(idempotencyTtl);

        int claimed = idempotencyKeyRepository.claim(idempotencyKey, requestHash, expiresAt);
        if (claimed == 0) {
            IdempotencyKey existing = idempotencyKeyRepository
                    .findById(idempotencyKey)
                    .orElseThrow(() -> new ResponseStatusException(
                            HttpStatus.CONFLICT, "Idempotency-Key is currently being processed"));

            if (IdempotencyStatus.IN_PROGRESS.equals(existing.getStatus())) {
                throw new ResponseStatusException(
                        HttpStatus.CONFLICT, "A request with this Idempotency-Key is already in progress");
            }

            if (!existing.getRequestHash().equals(requestHash)) {
                throw new ResponseStatusException(
                        HttpStatus.valueOf(422), "Idempotency-Key was already used with a different request payload");
            }

            int responseStatus =
                    existing.getResponseStatus() != null ? existing.getResponseStatus() : HttpStatus.OK.value();
            return new OrderResponse(responseStatus, existing.getResponseBody());
        }

        String payload = persistShopAndOutbox(request);
        idempotencyKeyRepository.markCompleted(idempotencyKey, HttpStatus.OK.value(), payload);
        return new OrderResponse(HttpStatus.OK.value(), payload);
    }

    private String persistShopAndOutbox(ShopDTO request) {
        var pending = new ShopDTO(
                null,
                UUID.randomUUID().toString(),
                LocalDate.now(),
                ShopStatus.PENDING,
                request.buyerIdentifier(),
                request.items());

        var shop = Shop.convert(pending);
        shop.getItems().forEach(item -> item.setShop(shop));

        var event = ShopDTO.convert(shopRepository.save(shop), UUID.randomUUID().toString());
        var payload = objectMapper.writeValueAsString(event);

        outboxRepository.save(new OutboxEvent(event.eventId(), ShopController.SHOP_TOPIC, event.identifier(), payload));
        return payload;
    }

    private String hashCanonicalRequest(ShopDTO request) {
        String canonicalJson = objectMapper.writeValueAsString(request);
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(canonicalJson.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 algorithm unavailable", e);
        }
    }
}
