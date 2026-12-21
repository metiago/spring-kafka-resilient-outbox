package com.example.main.dto;

import java.time.LocalDate;
import java.util.List;

public record ShopDTO(
        String eventId,
        String identifier,
        LocalDate dateShop,
        String status,
        String buyerIdentifier,
        List<ShopItemDTO> items) {}
