package com.example.rabbitmq.dto;

public record ShopOrderEvent(String eventId, String identifier, String buyerIdentifier, String status) {}
