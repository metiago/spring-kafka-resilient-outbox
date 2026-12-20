package com.example.main.dto;

import com.example.main.model.ShopItem;

public record ShopItemDTO(String productIdentifier, Integer amount, Float price) {
    public static ShopItemDTO convert(ShopItem item) {
        return new ShopItemDTO(item.getProductIdentifier(), item.getAmount(), item.getPrice());
    }
}
