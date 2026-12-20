package com.example.main.controller;

import com.example.main.dto.ShopDTO;
import com.example.main.model.OutboxEvent;
import com.example.main.model.Shop;
import com.example.main.model.ShopStatus;
import com.example.main.repository.OutboxEventRepository;
import com.example.main.repository.ShopRepository;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.ObjectMapper;

@RestController
@RequestMapping("/shop")
public class ShopController {

    public static final String SHOP_TOPIC = "SHOP_TOPIC";

    private final ShopRepository shopRepository;
    private final OutboxEventRepository outboxRepository;
    private final ObjectMapper objectMapper;

    public ShopController(
            ShopRepository shopRepository, OutboxEventRepository outboxRepository, ObjectMapper objectMapper) {
        this.shopRepository = shopRepository;
        this.outboxRepository = outboxRepository;
        this.objectMapper = objectMapper;
    }

    @GetMapping
    @Transactional(readOnly = true)
    public List<ShopDTO> getShop() {
        return shopRepository.findAll().stream().map(ShopDTO::convert).toList();
    }

    /**
     * Transactional outbox: the PENDING shop and its outbox row commit (or roll back) together. The payload is
     * serialized to JSON exactly once here; the relay forwards that string verbatim.
     */
    @PostMapping
    @Transactional
    public ShopDTO saveShop(@RequestBody ShopDTO request) {
        if (request.items() == null || request.items().isEmpty()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "An order needs at least one item");
        }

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

        outboxRepository.save(new OutboxEvent(event.eventId(), SHOP_TOPIC, event.identifier(), payload));
        return event;
    }
}
