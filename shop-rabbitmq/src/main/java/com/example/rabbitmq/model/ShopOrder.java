package com.example.rabbitmq.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;

@Entity
@Table(name = "shop_orders")
public class ShopOrder {

    public static final String PENDING = "PENDING";
    public static final String SUCCESS = "SUCCESS";

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, unique = true, length = 100)
    private String identifier;

    @Column(name = "buyer_identifier", nullable = false, length = 100)
    private String buyerIdentifier;

    @Column(nullable = false, length = 30)
    private String status;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt = Instant.now();

    protected ShopOrder() {}

    public ShopOrder(String identifier, String buyerIdentifier, String status) {
        this.identifier = identifier;
        this.buyerIdentifier = buyerIdentifier;
        this.status = status;
    }

    public Long getId() {
        return id;
    }

    public String getIdentifier() {
        return identifier;
    }

    public String getBuyerIdentifier() {
        return buyerIdentifier;
    }

    public String getStatus() {
        return status;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public void markSuccess() {
        this.status = SUCCESS;
    }
}
