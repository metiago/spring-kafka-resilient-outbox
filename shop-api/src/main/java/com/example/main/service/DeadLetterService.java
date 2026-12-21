package com.example.main.service;

import com.example.main.dto.DeadLetterEventDTO;
import com.example.main.dto.ShopDTO;
import com.example.main.model.DeadLetterEvent;
import com.example.main.model.DeadLetterStatus;
import com.example.main.model.Shop;
import com.example.main.model.ShopStatus;
import com.example.main.repository.DeadLetterEventRepository;
import com.example.main.repository.ShopRepository;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.ObjectMapper;

@Service
public class DeadLetterService {

    private final DeadLetterEventRepository repository;
    private final ShopRepository shopRepository;
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper objectMapper;

    public DeadLetterService(
            DeadLetterEventRepository repository,
            ShopRepository shopRepository,
            KafkaTemplate<String, String> kafka,
            ObjectMapper objectMapper) {
        this.repository = repository;
        this.shopRepository = shopRepository;
        this.kafka = kafka;
        this.objectMapper = objectMapper;
    }

    @Transactional
    public DeadLetterEvent record(
            String originalTopic, String dltTopic, String messageKey, ShopDTO payload, String exceptionMessage) {
        String resolvedOriginalTopic = resolveOriginalTopic(originalTopic, dltTopic);
        String resolvedKey = (messageKey != null && !messageKey.isBlank())
                ? messageKey
                : (payload != null ? payload.identifier() : null);
        String rawPayload = payload != null ? objectMapper.writeValueAsString(payload) : "{}";
        return repository.save(
                new DeadLetterEvent(resolvedOriginalTopic, dltTopic, resolvedKey, rawPayload, exceptionMessage));
    }

    @Transactional(readOnly = true)
    public List<DeadLetterEventDTO> listUnresolved() {
        return repository.findByStatusOrderByCreatedAtAsc(DeadLetterStatus.UNRESOLVED).stream()
                .map(DeadLetterEventDTO::from)
                .toList();
    }

    /**
     * Atomically transitions an {@code UNRESOLVED} dead-letter event to {@code RETRIED} after synchronously
     * republishing its raw JSON payload back to {@code original_topic}. Uses a row-level {@code FOR UPDATE} lock so
     * concurrent or repeated redrive requests fail cleanly with {@code 409 Conflict}.
     */
    @Transactional
    public DeadLetterEventDTO redrive(UUID id) {
        DeadLetterEvent event = repository
                .findByIdForUpdate(id)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "DLT event not found: " + id));

        if (!DeadLetterStatus.UNRESOLVED.equals(event.getStatus())) {
            throw new ResponseStatusException(
                    HttpStatus.CONFLICT, "DLT event " + id + " is already " + event.getStatus());
        }

        try {
            kafka.send(event.getOriginalTopic(), event.getMessageKey(), event.getPayload())
                    .get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ResponseStatusException(
                    HttpStatus.SERVICE_UNAVAILABLE, "Interrupted while redriving DLT event " + id, e);
        } catch (ExecutionException e) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_GATEWAY, "Broker rejected redrive for DLT event " + id, e.getCause());
        }

        event.markRetried(Instant.now());
        return DeadLetterEventDTO.from(repository.save(event));
    }

    /**
     * Marks an {@code UNRESOLVED} dead-letter event {@code DISCARDED} and transitions any corresponding stuck
     * {@code PENDING} order to {@code ERROR}. Already-terminal orders are never overwritten.
     */
    @Transactional
    public DeadLetterEventDTO discard(UUID id) {
        DeadLetterEvent event = repository
                .findByIdForUpdate(id)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "DLT event not found: " + id));

        if (!DeadLetterStatus.UNRESOLVED.equals(event.getStatus())) {
            throw new ResponseStatusException(
                    HttpStatus.CONFLICT, "DLT event " + id + " is already " + event.getStatus());
        }

        String orderIdentifier = extractOrderIdentifier(event);
        if (orderIdentifier != null) {
            Shop shop = shopRepository.findByIdentifier(orderIdentifier);
            if (shop != null && ShopStatus.PENDING.equals(shop.getStatus())) {
                shop.setStatus(ShopStatus.ERROR);
                shopRepository.save(shop);
            }
        }

        event.markDiscarded(Instant.now());
        return DeadLetterEventDTO.from(repository.save(event));
    }

    private String extractOrderIdentifier(DeadLetterEvent event) {
        if (event.getMessageKey() != null && !event.getMessageKey().isBlank()) {
            return event.getMessageKey();
        }
        try {
            ShopDTO dto = objectMapper.readValue(event.getPayload(), ShopDTO.class);
            return dto != null ? dto.identifier() : null;
        } catch (RuntimeException e) {
            return null;
        }
    }

    static String resolveOriginalTopic(String originalTopic, String dltTopic) {
        String candidate = (originalTopic != null && !originalTopic.isBlank()) ? originalTopic : dltTopic;
        return candidate.replaceFirst("(-retry-\\d+|-dlt)$", "");
    }
}
