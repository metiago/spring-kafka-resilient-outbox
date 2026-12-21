package com.example.main.controller;

import com.example.main.dto.ShopDTO;
import com.example.main.service.ShopService;
import java.util.List;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/shop")
public class ShopController {

    public static final String SHOP_TOPIC = "SHOP_TOPIC";
    public static final String IDEMPOTENCY_KEY_HEADER = "Idempotency-Key";

    private final ShopService shopService;

    public ShopController(ShopService shopService) {
        this.shopService = shopService;
    }

    @GetMapping
    public List<ShopDTO> getShop() {
        return shopService.findAll();
    }

    /**
     * Transactional outbox with optional {@code Idempotency-Key} protection at the HTTP edge.
     */
    @PostMapping(produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> saveShop(
            @RequestHeader(value = IDEMPOTENCY_KEY_HEADER, required = false) String idempotencyKey,
            @RequestBody ShopDTO request) {
        ShopService.OrderResponse response = shopService.saveShop(idempotencyKey, request);
        return ResponseEntity.status(response.status())
                .contentType(MediaType.APPLICATION_JSON)
                .body(response.body());
    }
}
