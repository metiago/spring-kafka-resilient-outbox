package com.example.main.dto;

import com.example.main.model.Shop;
import java.time.LocalDate;
import java.util.List;

public record ShopDTO(
        String eventId,
        String identifier,
        LocalDate dateShop,
        String status,
        String buyerIdentifier,
        List<ShopItemDTO> items) {

    /** Read-model view of a persisted shop. Carries no eventId: event ids belong to outbox events only. */
    public static ShopDTO convert(Shop shop) {
        return convert(shop, null);
    }

    public static ShopDTO convert(Shop shop, String eventId) {
        return new ShopDTO(
                eventId,
                shop.getIdentifier(),
                shop.getDateShop(),
                shop.getStatus(),
                shop.getBuyerIdentifier(),
                shop.getItems().stream().map(ShopItemDTO::convert).toList());
    }
}
